from __future__ import annotations

from array import array
from collections.abc import AsyncIterator
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from strands import Agent
from strands.hooks import MessageAddedEvent
from strands.memory import ExtractionResult, MemoryManager, ModelExtractor
from strands.models import Model
from strands.types.content import Message
from strands.types.exceptions import StorageError

pytest.importorskip("aerospike_sdk")

from aerospike_sdk import AerospikeError, Behavior, BinDataType, DataSet, Exp, Key, Order  # noqa: E402
from aerospike_sdk.aio.operations.query import QueryBuilder  # noqa: E402

from strands_aerospike.vector_memory_store import AerospikeVectorMemoryStore  # noqa: E402


@pytest.fixture
def transport() -> Mock:
    return Mock(query=AsyncMock())


@pytest.fixture
def session(transport: Mock) -> Mock:
    # Keep the real builder below the public query entry point so the ranking
    # test can inspect the SDK's compiled statement and policy at the transport.
    def builder(dataset: DataSet) -> QueryBuilder:
        return QueryBuilder(
            client=transport,
            namespace=dataset.namespace,
            set_name=dataset.set_name,
            behavior=Behavior.DEFAULT,
        )

    fake = Mock(query=builder)
    fake.upsert.return_value.put.return_value.first_or_raise = AsyncMock()
    return fake


@pytest.fixture
def cluster(session: Mock) -> Mock:
    return Mock(
        create_session=Mock(return_value=session),
        supports_vector=Mock(return_value=True),
        supports_query_top_k=Mock(return_value=True),
    )


@pytest.fixture
def stream_context(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    # Keep stream-consumer tests on the SDK's public context/iterator contract,
    # without mocking how the SDK fetches batches from the native recordset.
    context = MagicMock()
    monkeypatch.setattr(QueryBuilder, "stream", Mock(return_value=context))
    return context


def _result(bins: dict[str, object]) -> Mock:
    return Mock(record_or_raise=Mock(return_value=SimpleNamespace(bins=bins)))


async def _embed(text: str) -> list[float]:
    return [1.0, 0.5]


@pytest.fixture
def store(cluster: Mock) -> AerospikeVectorMemoryStore:
    return AerospikeVectorMemoryStore(name="a': b", namespace="test", cluster=cluster, embedder=_embed)


@pytest.mark.parametrize("capability", ["supports_vector", "supports_query_top_k"])
async def test_initialize_requires_both_capabilities(
    store: AerospikeVectorMemoryStore, cluster: Mock, capability: str
) -> None:
    await store.initialize()
    getattr(cluster, capability).return_value = False
    with pytest.raises(StorageError, match="every node"):
        await store.initialize()


@pytest.mark.parametrize(
    ("name", "namespace", "set_name"),
    [("", "test", "memories"), ("memory", "", "memories"), ("memory", "test", "")],
)
def test_reject_empty_store_location(cluster: Mock, name: str, namespace: str, set_name: str) -> None:
    with pytest.raises(ValueError, match="name, namespace, and set must be nonempty"):
        AerospikeVectorMemoryStore(name=name, namespace=namespace, set=set_name, cluster=cluster, embedder=_embed)
    cluster.create_session.assert_not_called()


@pytest.mark.parametrize("limit", [0, 1001, True])
async def test_reject_invalid_top_k(cluster: Mock, store: AerospikeVectorMemoryStore, limit: int) -> None:
    with pytest.raises(ValueError, match="1 to 1000"):
        AerospikeVectorMemoryStore(
            name="memory", namespace="test", cluster=cluster, embedder=_embed, max_search_results=limit
        )
    with pytest.raises(ValueError, match="1 to 1000"):
        await store.search("query", {"max_search_results": limit})


@pytest.mark.parametrize("embedding", [[], [0.0, -0.0], [1e-60], [float("nan")], [float("inf")], [1e100]])
async def test_invalid_embeddings_fail_before_access(
    cluster: Mock, session: Mock, transport: Mock, embedding: list[float]
) -> None:
    store = AerospikeVectorMemoryStore(
        name="memory", namespace="test", cluster=cluster, embedder=AsyncMock(return_value=embedding)
    )
    with pytest.raises(ValueError):
        await store.add("invalid")
    with pytest.raises(ValueError):
        await store.search("invalid")
    session.upsert.assert_not_called()
    transport.query.assert_not_awaited()


@pytest.mark.parametrize("dimensions", [0, -1, True])
def test_reject_invalid_embedding_dimensions(cluster: Mock, dimensions: int) -> None:
    with pytest.raises(ValueError, match="embedding_dimensions must be a positive integer"):
        AerospikeVectorMemoryStore(
            name="memory", namespace="test", cluster=cluster, embedder=_embed, embedding_dimensions=dimensions
        )
    cluster.create_session.assert_not_called()


async def test_configured_dimensions_reject_mismatches_before_access(
    cluster: Mock, session: Mock, transport: Mock
) -> None:
    store = AerospikeVectorMemoryStore(
        name="memory", namespace="test", cluster=cluster, embedder=_embed, embedding_dimensions=3
    )
    with pytest.raises(ValueError, match="Expected 3 embedding dimensions, got 2"):
        await store.add("entry")
    with pytest.raises(ValueError, match="Expected 3 embedding dimensions, got 2"):
        await store.search("query")
    session.upsert.assert_not_called()
    transport.query.assert_not_awaited()


@pytest.mark.parametrize("first_operation", ["add", "search"])
async def test_inferred_dimensions_apply_to_both_operations(
    cluster: Mock, session: Mock, stream_context: MagicMock, first_operation: str
) -> None:
    embedder = AsyncMock(side_effect=[[1.0, 0.5], [1.0], [1.0, 0.5, 1.0]])
    store = AerospikeVectorMemoryStore(name="memory", namespace="test", cluster=cluster, embedder=embedder)
    await getattr(store, first_operation)("first")

    with pytest.raises(ValueError, match="Expected 2 embedding dimensions, got 1"):
        await store.add("other entry")
    with pytest.raises(ValueError, match="Expected 2 embedding dimensions, got 3"):
        await store.search("query")
    assert session.upsert.call_count == int(first_operation == "add")
    assert stream_context.__aenter__.await_count == int(first_operation == "search")


async def test_client_supplied_embedder_failure_propagates(cluster: Mock, transport: Mock) -> None:
    failure = AerospikeError("embedder unavailable")
    store = AerospikeVectorMemoryStore(
        name="memory", namespace="test", cluster=cluster, embedder=AsyncMock(side_effect=failure)
    )
    assert await store.search("   ") == []
    with pytest.raises(AerospikeError, match="embedder unavailable") as error:
        await store.search("query")
    assert error.value is failure
    transport.query.assert_not_awaited()


async def test_accepts_sequence_with_double_buffer(cluster: Mock, session: Mock) -> None:
    store = AerospikeVectorMemoryStore(
        name="memory", namespace="test", cluster=cluster, embedder=AsyncMock(return_value=array("d", [1.0, 0.5]))
    )
    await store.add("entry")
    assert list(session.upsert.return_value.put.call_args.args[0]["embedding"]) == [1.0, 0.5]
    session.upsert.return_value.put.return_value.first_or_raise.assert_awaited_once()


async def test_add_uses_single_record_write_and_unambiguous_ids(cluster: Mock, session: Mock) -> None:
    def scoped(name: str) -> AerospikeVectorMemoryStore:
        return AerospikeVectorMemoryStore(name=name, namespace="test", cluster=cluster, embedder=_embed)

    first = scoped("a:b")
    second = scoped("a")
    record_id = await first.add("c", {"updated": True})
    assert await first.add("c") == record_id
    assert await second.add("b:c") != record_id
    assert await first.add("c ") != record_id
    assert session.upsert.call_count == 4
    assert session.upsert.call_args_list[0].args == (Key("test", "strands_vector_memory", record_id),)
    assert session.upsert.return_value.put.return_value.first_or_raise.await_count == 4


async def test_add_rejects_read_only_store_before_embedding_or_writing(cluster: Mock, session: Mock) -> None:
    embedder = AsyncMock()
    store = AerospikeVectorMemoryStore(
        name="memory", namespace="test", cluster=cluster, embedder=embedder, writable=False
    )
    with pytest.raises(StorageError, match="not writable"):
        await store.add("entry")
    embedder.assert_not_awaited()
    session.upsert.assert_not_called()


async def test_memory_manager_extracts_and_writes_discrete_entries(
    cluster: Mock, session: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = ExtractionResult("Likes short answers", {"source": "test"})
    extract = AsyncMock(return_value=[entry])
    monkeypatch.setattr(ModelExtractor, "extract", extract)
    embedder = AsyncMock(side_effect=_embed)
    store = AerospikeVectorMemoryStore(
        name="memory", namespace="test", cluster=cluster, embedder=embedder, extraction=True
    )
    manager = MemoryManager(stores=[store], add_tool_config=True, injection=False)
    agent = Agent(model=Mock(spec=Model, stateful=False), memory_manager=manager)
    assert {"search_memory", "add_memory"} <= set(agent.tool_registry.registry)
    cluster.supports_vector.assert_called_once()
    cluster.supports_query_top_k.assert_called_once()

    message: Message = {"role": "user", "content": [{"text": "Please keep answers short."}]}
    await agent.hooks.invoke_callbacks_async(MessageAddedEvent(agent=agent, message=message))
    await manager.flush()

    extract.assert_awaited_once()
    await_args = extract.await_args
    assert await_args is not None
    assert await_args.args[0] == [message]
    embedder.assert_awaited_once_with(entry.content)
    session.upsert.return_value.put.return_value.first_or_raise.assert_awaited_once()
    assert session.upsert.return_value.put.call_args.args[0]["md"] == '{"source": "test"}'


async def test_add_wraps_sdk_error(store: AerospikeVectorMemoryStore, session: Mock) -> None:
    failure = AerospikeError("write failed")
    session.upsert.return_value.put.return_value.first_or_raise.side_effect = failure
    with pytest.raises(StorageError, match="Failed to write") as error:
        await store.add("entry")
    assert error.value.__cause__ is failure


@pytest.mark.parametrize("method", ["vector_distance", "eq"])
async def test_query_wraps_sdk_expression_error(
    store: AerospikeVectorMemoryStore, transport: Mock, monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    failure = AerospikeError("expression construction failed")
    expressions = Mock(wraps=Exp)
    getattr(expressions, method).side_effect = failure
    monkeypatch.setattr("strands_aerospike.vector_memory_store.Exp", expressions)
    with pytest.raises(StorageError, match="vector memory search failed") as error:
        await store.search("query")
    assert error.value.__cause__ is failure
    transport.query.assert_not_awaited()


async def test_query_uses_ranked_statement(store: AerospikeVectorMemoryStore, transport: Mock) -> None:
    # Stop after capturing the compiled request, before the SDK opens a recordset.
    failure = AerospikeError("query transport unavailable")
    transport.query.side_effect = failure
    with pytest.raises(StorageError, match="vector memory search failed") as error:
        await store.search("query", {"max_search_results": 4})
    assert error.value.__cause__ is failure

    transport.query.assert_awaited_once()
    statement = transport.query.await_args.args[0]
    policy = transport.query.await_args.kwargs["policy"]
    assert statement.set_name == "strands_vector_memory"
    assert statement.top_k == 4
    assert [(order.bin_name, order.data_type, order.order) for order in statement.order_by] == [
        ("similarity", BinDataType.DOUBLE, Order.DESC)
    ]
    assert policy.filter_expression.base64() == Exp.eq(Exp.string_bin("store"), Exp.string_val(store.name)).base64()


async def test_query_omits_bad_scores(store: AerospikeVectorMemoryStore, stream_context: MagicMock) -> None:
    stream_context.__aenter__.return_value.__aiter__.return_value = [
        _result({"txt": "nearest", "similarity": 0.9, "md": '{"nested": [1, true]}'}),
        _result({"txt": "next", "similarity": 0.5}),
        _result({"txt": "unknown"}),
        _result({"txt": "not finite", "similarity": float("nan")}),
    ]
    entries = await store.search("query")
    assert [(entry.content, entry.metadata) for entry in entries] == [
        ("nearest", {"nested": [1, True]}),
        ("next", None),
    ]


@pytest.mark.parametrize(
    ("content", "metadata", "error"),
    [("entry", "broken", "Invalid metadata"), (False, "null", "Malformed Aerospike vector memory entry")],
)
async def test_query_exits_stream_if_decoding_fails(
    store: AerospikeVectorMemoryStore, stream_context: MagicMock, content: object, metadata: str, error: str
) -> None:
    stream_context.__aenter__.return_value.__aiter__.return_value = [
        _result({"txt": content, "similarity": 1.0, "md": metadata})
    ]
    with pytest.raises(StorageError, match=error):
        await store.search("query")
    stream_context.__aexit__.assert_awaited_once()


async def test_query_surfaces_stream_failure(store: AerospikeVectorMemoryStore, stream_context: MagicMock) -> None:
    failure = AerospikeError("ranked query failed mid-stream")

    async def rows() -> AsyncIterator[Mock]:
        yield _result({"txt": "entry", "similarity": 1.0})
        raise failure

    stream_context.__aenter__.return_value.__aiter__.side_effect = rows
    with pytest.raises(StorageError, match="vector memory search failed") as error:
        await store.search("query")
    assert error.value.__cause__ is failure
    stream_context.__aexit__.assert_awaited_once()
