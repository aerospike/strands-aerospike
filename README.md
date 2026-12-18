# strands-aerospike

Aerospike-backed persistence for the [Strands Agents](https://github.com/strands-agents/harness-sdk) Python SDK.

The package implements three Strands persistence interfaces:

- **`AerospikeStorage`** implements `strands.storage.Storage` for byte values, with prefix listing and large-value chunking.
- **`AerospikeSessionManager`** implements session persistence for sessions, agents, messages, and multi-agent state.
- **`AerospikeMemoryStore`** implements `strands.memory.MemoryStore` for named memory stores, with lexical search.
- The optional **`AerospikeVectorMemoryStore`** implements the same memory interface with semantic search.

## Install

```bash
pip install strands-aerospike
```

The base install requires Python 3.10 or later and an Aerospike namespace. The three legacy-client backends use
`127.0.0.1:3000` by default; pass `hosts=[("host", 3000)]` to connect to another
cluster, or pass an existing Aerospike client with `client=`.

## Use `AerospikeStorage`

```python
import asyncio

from strands_aerospike import AerospikeStorage


async def main() -> None:
    storage = AerospikeStorage(namespace="test")
    await storage.write("agent/state", b"ready")
    state = await storage.read("agent/state")
    print(state)


asyncio.run(main())
```

## Use semantic memory (optional)

`AerospikeVectorMemoryStore` requires Python 3.11+ and an Aerospike cluster where
**every node** supports vector bins and ranked queries (Aerospike Server 8.2.1+).
The `vector` extra installs the published async
[Aerospike Python SDK 1.1.x](https://pypi.org/project/aerospike-sdk/) (1.1.0 in the lockfile)
rather than using the legacy `aerospike` client for vector operations. The base
install and lexical search are unchanged.

Python 3.10 supports only the base install. Select Python 3.11 or newer before
installing the `vector` extra. From a repository checkout, run:

```bash
python -m pip install ".[vector]"
```

Alternatively, use the locked uv environment, which selects Python 3.11:

```bash
uv sync --locked --python 3.11 --extra vector
```

Pass an async embedder and a connected cluster. The embedder must return one
nonempty sequence of finite numbers per string, with the same model and
dimensions for stored entries and queries. The store validates the result as
a nonzero `FLOAT32` vector; invalid outputs and embedder exceptions propagate.
Set `embedding_dimensions` to enforce the model's output size across store
instances and restarts. If omitted, each instance uses the dimension count of
its first valid embedding.
The toy embedder below needs no model or network service:

```python
import asyncio

from aerospike_sdk import ClusterDefinition

from strands_aerospike.vector_memory_store import AerospikeVectorMemoryStore


async def embed(text: str) -> list[float]:
    # Demo only: replace with your application's async embedding provider.
    return [float("concise" in text.lower()), 1.0]


async def main() -> None:
    async with ClusterDefinition("127.0.0.1", 3000).connect() as cluster:
        memory = AerospikeVectorMemoryStore(
            name="preferences-v1",
            namespace="test",
            cluster=cluster,
            embedder=embed,
            embedding_dimensions=2,
        )
        await memory.initialize()
        await memory.add("The user prefers concise answers.", metadata={"source": "demo"})
        print(await memory.search("concise replies", {"max_search_results": 5}))


asyncio.run(main())
```

Reuse the caller-owned cluster for multiple stores and keep it open for their
lifetimes. Pass `memory` to `MemoryManager(stores=[memory])` to use it in a
Strands agent. Automatic extraction is off by default; `extraction=True` uses
Strands' default model extractor. Each distinct text is a separate entry, unlike
the heading-merging lexical store. [Design notes](docs/DESIGN.md#aerospikevectormemorystore)
cover sizing and the cost of scan-and-rank search.

## Use with a Strands agent

```python
import asyncio

from strands import Agent
from strands.memory import MemoryManager
from strands_aerospike import AerospikeMemoryStore, AerospikeSessionManager


async def main() -> None:
    session_manager = AerospikeSessionManager(session_id="my-session", namespace="test")
    memory_store = AerospikeMemoryStore(name="agent-memory", namespace="test")
    await memory_store.initialize()

    agent = Agent(
        session_manager=session_manager,
        memory_manager=MemoryManager(stores=[memory_store]),
    )
    await agent.invoke_async("Remember that I prefer concise answers.")


asyncio.run(main())
```

## Benchmarks

The benchmark harness, run instructions, and generated reports are maintained
in the sibling `aerospike-benchmarks` checkout, under `strands-aerospike/`.
