"""Optional semantic memory using the async Aerospike SDK's ranked queries."""

from __future__ import annotations

import hashlib
import json
import math
from typing import TYPE_CHECKING

from strands.memory.types import MemoryEntry, MemoryStore
from strands.types.exceptions import StorageError

try:
    from aerospike_sdk import AerospikeError, BinDataType, DataSet, Exp, Vector, VectorDistanceMetric, VectorElementType
except ImportError as error:
    raise ImportError(
        "AerospikeVectorMemoryStore requires Python 3.11+ and aerospike-sdk~=1.1.0. "
        'From a checkout, run `python -m pip install ".[vector]"` '
        "or `uv sync --locked --python 3.11 --extra vector`. "
        "Use `strands-aerospike[vector]` only with a published release that provides the extra."
    ) from error

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from aerospike_sdk import Behavior, Cluster
    from strands.memory.extraction.types import ExtractionConfig
    from strands.memory.types import Metadata, SearchOptions

__all__ = ["AerospikeVectorMemoryStore"]

_DEFAULT_K = 10
_MAX_K = 1000
_TEXT_BIN = "txt"
_SCOPE_BIN = "store"
_METADATA_BIN = "md"
_VECTOR_BIN = "embedding"
_SCORE_BIN = "similarity"
_METRIC = VectorDistanceMetric.COSINE_SIMILARITY


def _validate_limit(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= _MAX_K:
        raise ValueError(f"max_search_results must be an integer from 1 to {_MAX_K}")
    return value


class AerospikeVectorMemoryStore(MemoryStore):
    """A Strands memory store that ranks distinct text entries by cosine similarity."""

    if TYPE_CHECKING:
        # Satisfy mypy while inheriting Strands' optional stubs at runtime.
        add_messages = MemoryStore.add_messages
        get_tools = MemoryStore.get_tools

    def __init__(
        self,
        *,
        name: str,
        namespace: str,
        cluster: Cluster,
        embedder: Callable[[str], Awaitable[Sequence[float]]],
        embedding_dimensions: int | None = None,
        set: str = "strands_vector_memory",
        behavior: Behavior | None = None,
        writable: bool = True,
        description: str | None = None,
        max_search_results: int | None = None,
        extraction: ExtractionConfig | bool | None = None,
    ) -> None:
        """Bind the store to an existing, connected async SDK cluster.

        Args:
            name: Store name used by Strands and to isolate entries within the set.
            namespace: Existing Aerospike namespace.
            cluster: Caller-owned cluster to reuse across operations and stores.
            embedder: Async callable returning a nonempty, finite sequence of
                real numbers for a string. Use the same model and dimensions
                for entries and queries. Vectors are stored as nonzero FLOAT32;
                callable and vector-validation errors propagate to the caller.
            embedding_dimensions: Expected positive dimension count for entries
                and queries. If omitted, the first valid embedding fixes the count
                for this instance. Set it explicitly when reopening or sharing a store.
            set: Dedicated vector memory set, distinct from the lexical store.
            behavior: Optional session policies (e.g. query timeouts).
            writable: Whether the store accepts writes.
            description: Human-readable description for Strands tools.
            max_search_results: Default top-k, from 1 to 1000 (default 10).
            extraction: Strands extraction configuration. ``True`` enables
                Strands' default model extractor.
        """
        if not name or not namespace or not set:
            raise ValueError("name, namespace, and set must be nonempty")
        if embedding_dimensions is not None and (
            isinstance(embedding_dimensions, bool)
            or not isinstance(embedding_dimensions, int)
            or embedding_dimensions < 1
        ):
            raise ValueError("embedding_dimensions must be a positive integer")
        self.name = name
        self.description = description
        self.max_search_results = None if max_search_results is None else _validate_limit(max_search_results)
        self.writable = writable
        self.extraction = extraction
        self._dataset = DataSet.of(namespace, set)
        self._cluster = cluster
        self._session = cluster.create_session(behavior)
        self._embedder = embedder
        self._embedding_dimensions = embedding_dimensions

    async def initialize(self) -> None:
        """Verify cluster capabilities before use; no index is needed.

        Raises:
            StorageError: If any node lacks vector bins or ranked queries.
        """
        if not (self._cluster.supports_vector() and self._cluster.supports_query_top_k()):
            raise StorageError(
                "Aerospike vector memory requires vector bins and ranked queries on every node "
                "(Aerospike Server 8.2.1 or later)"
            )

    async def _embed(self, text: str) -> Vector:
        # Passing a sequence rather than a native buffer lets the SDK convert
        # all numeric inputs to FLOAT32, regardless of their source precision.
        vector = Vector(list(await self._embedder(text)), VectorElementType.FLOAT32)
        # Check after converting: tiny nonzero inputs can round to zero.
        if not any(vector):
            raise ValueError("Cosine similarity requires a nonzero FLOAT32 embedding")
        dimensions = len(vector)
        expected = self._embedding_dimensions
        if expected is None:
            self._embedding_dimensions = dimensions
        elif dimensions != expected:
            raise ValueError(f"Expected {expected} embedding dimensions, got {dimensions}")
        return vector

    async def add(self, content: str, metadata: Metadata | None = None) -> str:
        """Atomically upsert one entry, replacing metadata on repeated writes.

        Args:
            content: Exact text to embed and store, without normalization.
            metadata: JSON-compatible dictionary, or ``None`` to clear metadata.

        Returns:
            The stable record ID for this store name and exact text.

        Raises:
            StorageError: If the store is read-only or Aerospike fails the write.
            TypeError: If metadata is not a dictionary or contains non-JSON types.
            ValueError: If metadata cannot be serialized as valid JSON, or the
                embedding is not a valid nonzero FLOAT32 vector of the expected size.

        Exceptions from the supplied embedder propagate unchanged.
        """
        if not self.writable:
            raise StorageError(f"Aerospike vector memory store {self.name!r} is not writable")
        if metadata is not None and not isinstance(metadata, dict):
            raise TypeError("Metadata must be a JSON-compatible dictionary or None")
        name = self.name
        scope = name.encode("utf-8")
        # Length-prefix the store, leaving the exact text in the remaining bytes.
        digest = hashlib.sha256(len(scope).to_bytes(8, "big"))
        digest.update(scope)
        digest.update(content.encode("utf-8"))
        record_id = digest.hexdigest()
        encoded_metadata = json.dumps(metadata, ensure_ascii=False, allow_nan=False)
        embedding = await self._embed(content)
        bins = {_TEXT_BIN: content, _SCOPE_BIN: name, _METADATA_BIN: encoded_metadata, _VECTOR_BIN: embedding}
        try:
            await self._session.upsert(self._dataset.id(record_id)).put(bins).first_or_raise()
        except AerospikeError as error:
            raise StorageError(f"Failed to write Aerospike vector memory entry {record_id!r}") from error
        return record_id

    async def search(self, query: str, options: SearchOptions | None = None) -> list[MemoryEntry]:
        """Search this store by server-ranked cosine similarity.

        Args:
            query: Text to embed. Blank queries return no results without embedding.
            options: Optional ``max_search_results`` override (integer 1–1000).
                Otherwise the store's configured limit, or 10, is used.

        Returns:
            Up to the requested number of entries, most similar first. Records
            without a finite similarity score are omitted.

        Raises:
            StorageError: If Aerospike fails the search or a scored record has
                invalid text or metadata.
            ValueError: If the result limit is invalid or the embedding is not a
                valid nonzero FLOAT32 vector of the expected size.

        Exceptions from the supplied embedder propagate unchanged.
        """
        limit = options.get("max_search_results") if options is not None else None
        if limit is None:
            limit = self.max_search_results if self.max_search_results is not None else _DEFAULT_K
        limit = _validate_limit(limit)
        if not query.strip():
            return []
        probe = await self._embed(query)
        entries: list[MemoryEntry] = []
        try:
            similarity = Exp.vector_distance(_METRIC, probe, Exp.vector_bin(_VECTOR_BIN))
            scope_filter = Exp.eq(Exp.string_bin(_SCOPE_BIN), Exp.string_val(self.name))
            ranked = (
                self._session.query(self._dataset)
                .where(scope_filter)
                .bin(_TEXT_BIN)
                .get()
                .bin(_METADATA_BIN)
                .get()
                .bin(_SCORE_BIN)
                .select_from(similarity, ignore_eval_failure=True)
                .order_by(_SCORE_BIN, BinDataType.DOUBLE, _METRIC.nearest_order)
                .top_k(limit)
            )
            async with ranked.stream() as stream:
                async for row in stream:
                    bins = row.record_or_raise().bins
                    score = bins.get(_SCORE_BIN)
                    if not isinstance(score, float) or not math.isfinite(score):
                        continue
                    content = bins.get(_TEXT_BIN)
                    raw_metadata = bins.get(_METADATA_BIN, "null")
                    if not isinstance(content, str) or not isinstance(raw_metadata, str):
                        raise StorageError(f"Malformed Aerospike vector memory entry in store {self.name!r}")
                    metadata_error = f"Invalid metadata in Aerospike vector memory store {self.name!r}"
                    try:
                        metadata = json.loads(raw_metadata)
                    except ValueError as error:
                        raise StorageError(metadata_error) from error
                    if metadata is not None and not isinstance(metadata, dict):
                        raise StorageError(metadata_error)
                    entries.append(MemoryEntry(content=content, metadata=metadata))
        except AerospikeError as error:
            raise StorageError(f"Aerospike vector memory search failed for store {self.name!r}") from error
        return entries
