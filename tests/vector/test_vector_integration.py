from __future__ import annotations

import os
from collections.abc import AsyncIterator, Awaitable, Callable
from uuid import uuid4

import pytest

pytest.importorskip("aerospike_sdk")

from aerospike_sdk import Cluster, ClusterDefinition, ConnectionError, DataSet, Vector  # noqa: E402

from strands_aerospike.vector_memory_store import AerospikeVectorMemoryStore  # noqa: E402

pytestmark = pytest.mark.integration

_SET = "strands_vector_test"
_FIRST = "# Preferences\nPrefers concise answers."
_SECOND = "# Preferences\nPrefers a written summary."
_THIRD = "Is averse to short meeting slots."
_QUERY = "How should I present this?"


@pytest.fixture
async def cluster() -> AsyncIterator[Cluster]:
    port = os.environ.get("AEROSPIKE_VECTOR_TEST_PORT")
    if port is None:
        pytest.skip("Set AEROSPIKE_VECTOR_TEST_PORT to opt in to the live vector test")
    host = os.environ.get("AEROSPIKE_VECTOR_TEST_HOST", "127.0.0.1")
    try:
        connected = await ClusterDefinition(host, int(port)).connect()
    except ConnectionError as error:
        pytest.fail(f"Could not connect to the vector test cluster at {host}:{port}: {error}")
    async with connected:
        if not (connected.supports_vector() and connected.supports_query_top_k()):
            pytest.skip("Live cluster does not support vector bins and ranked queries on every node (requires 8.2.1+)")
        yield connected


async def _embed(text: str) -> list[float]:
    return {
        _FIRST: [1.0, 0.0],
        _SECOND: [1.0, 1.0],
        _THIRD: [-1.0, 0.0],
        _QUERY: [1.0, 0.0],
    }[text]


async def _different_dimensions(text: str) -> list[float]:
    return [1.0, 0.0, 1.0]


async def test_rank_limit_metadata_isolation_and_dedup(cluster: Cluster) -> None:
    namespace = os.environ.get("AEROSPIKE_VECTOR_TEST_NAMESPACE", "test")
    name = f"vector:{uuid4().hex}'"

    def scoped(scope: str, embedder: Callable[[str], Awaitable[list[float]]] = _embed) -> AerospikeVectorMemoryStore:
        return AerospikeVectorMemoryStore(
            name=scope,
            namespace=namespace,
            set=_SET,
            cluster=cluster,
            embedder=embedder,
            embedding_dimensions=2,
            max_search_results=2,
        )

    store = scoped(name)
    same_store = scoped(name)
    foreign = scoped(f"{name}:other")
    bad_dimension_store = scoped(name, _different_dimensions)
    dataset = DataSet.of(namespace, _SET)
    session = cluster.create_session()
    written_ids: set[str] = set()

    async def add(target: AerospikeVectorMemoryStore, content: str) -> str:
        record_id = await target.add(content)
        written_ids.add(record_id)
        return record_id

    try:
        await store.initialize()
        # Write in reverse relevance order; the query shares no lexical words
        # with the best match.
        await add(store, _THIRD)
        await add(store, _SECOND)
        best_id = await add(store, _FIRST)
        foreign_id = await add(foreign, _FIRST)
        assert foreign_id != best_id
        retry_id = await same_store.add(_FIRST, {"source": ["café", 2]})
        written_ids.add(retry_id)
        assert retry_id == best_id
        with pytest.raises(ValueError, match="Expected 2 embedding dimensions, got 3"):
            await add(bad_dimension_store, _FIRST)

        # Simulate a legacy record written without dimension validation.
        legacy_id = uuid4().hex
        written_ids.add(legacy_id)
        await (
            session.upsert(dataset.id(legacy_id))
            .put({"store": name, "txt": "Incompatible vector", "embedding": Vector([1.0, 0.0, 1.0])})
            .first_or_raise()
        )

        entries = await store.search(_QUERY)
        assert [(entry.content, entry.metadata) for entry in entries] == [
            (_FIRST, {"source": ["café", 2]}),
            (_SECOND, None),
        ]
        assert [entry.content for entry in await store.search(_QUERY, {"max_search_results": 1})] == [_FIRST]
        # At k=3 the unknown score must not displace the negative cosine score.
        assert [entry.content for entry in await store.search(_QUERY, {"max_search_results": 3})] == [
            _FIRST,
            _SECOND,
            _THIRD,
        ]
        assert [entry.content for entry in await store.search(_QUERY, {"max_search_results": 10})] == [
            _FIRST,
            _SECOND,
            _THIRD,
        ]
        assert [(entry.content, entry.metadata) for entry in await foreign.search(_QUERY)] == [(_FIRST, None)]
        assert await add(same_store, _FIRST) == best_id
        assert (await store.search(_QUERY))[0].metadata is None
    finally:
        if written_ids:
            async with await session.delete(dataset.ids(*written_ids)).execute() as stream:
                async for row in stream:
                    row.or_raise()
