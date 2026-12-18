# Design

`strands-aerospike` implements Aerospike-backed versions of the three pluggable
persistence interfaces the [Strands Agents Python SDK](https://github.com/strands-agents/harness-sdk)
already defines, rather than inventing a new extension point:

| Strands interface                                                                            | This package                                                                       |
| -------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| `strands.storage.storage.Storage`                                                            | `AerospikeStorage`                                                                 |
| `strands.session.session_repository.SessionRepository` (used via `RepositorySessionManager`) | `AerospikeSessionManager`                                                          |
| `strands.memory.types.MemoryStore`                                                           | `AerospikeMemoryStore` (lexical), `AerospikeVectorMemoryStore` (optional semantic) |

Each is a companion, installable package (`strands-aerospike`) that depends on
`strands-agents`, not a fork or patch of it.

## Client lifecycle

The legacy Aerospike client is thread-safe and holds its own connection pool and cluster
state, so it should be constructed once per process rather than once per component
or per call. `strands_aerospike._client.get_client(hosts)` lazily creates and memoizes one
client per unique `hosts` config; all three legacy components default to it, so an app that
constructs an `AerospikeStorage`, an `AerospikeMemoryStore`, and an
`AerospikeSessionManager` against the same cluster shares one connection pool without
any extra wiring. An app that wants explicit control (its own lifecycle, TLS config,
custom policies) can construct an `aerospike.Client` itself and pass it to every
component's `client=` argument instead.

The vector store uses the separate async Aerospike Python SDK. The `vector`
extra allows 1.1.x releases, and the lockfile selects 1.1.0. Callers own the
connected `Cluster` and can share it across stores; each store creates one
logical session for all its reads and writes, with optional `Behavior` settings.

## AerospikeStorage

`Storage` is a minimal four-operation protocol over opaque string keys and raw
bytes (`write` / `read` / `delete` / `list` / `search`). Every SDK subsystem that
needs generic persistence (snapshots, the file-backed memory store, plugin storage)
goes through it, so its record shape has to serve arbitrary, unstructured byte
values under arbitrary keys.

- **One record per key**, in a configurable set (default `strands_storage`). The key
  is stored explicitly in a `k` bin (bin name kept to a single character; Aerospike
  bin names cap at 15) because `list()` needs to filter and return the _user_ key,
  and a digest-based primary key cannot be reversed back to it.
- **`list(prefix)` filters server-side.** A scan of the set applies a compiled
  `CmpRegex` filter expression on the `k` bin (`^` + the escaped prefix), so
  non-matching records are never shipped to the client. This is the closest
  Aerospike-native analog to S3's sorted-keyspace prefix listing; Aerospike has no
  ordered keyspace to exploit here, so a filtered scan is the correct trade-off for
  an operation that is fundamentally an enumeration, not a targeted lookup.
- **`search()` uses the same token-overlap scoring as the `Storage` protocol's own
  default strategy** (rather than importing it, since it lives outside the
  `strands.storage` package's declared `__all__`). This means `search` on `AerospikeStorage`
  fetches every key's content, like the default strategy does for any
  `Storage`-backed store — see `AerospikeMemoryStore` below for the case where a
  richer, server-side-narrowed alternative was worth building specifically because
  its access pattern (a named store's own entries) supports it.
- **Chunking.** A record's total size is capped by the cluster's configured
  write-block-size (often 1 MiB), and a `Storage` value can be arbitrarily large
  (a big snapshot, a big plugin blob). Values at or under `max_value_size` (default
  900,000 bytes, comfortably under the common 1 MiB default) are stored inline in a
  `v` bin. Larger values are split into fixed-size chunks written to companion
  records in a separate `<set>_chunks` set (never key-suffixed into the same set —
  a distinct set means chunk records can never collide with, or be returned by, a
  primary-set prefix scan, with no escaping scheme needed), and the primary record
  instead carries an `n` bin (chunk count). Chunks are written before the primary
  record's `n` pointer, so a partial failure leaves at worst an orphaned-but-harmless
  chunk, never a pointer to missing data. `write()` always clears any stale chunk
  records left by a previous chunked value under the same key before writing, so an
  overwrite from large to small never leaves orphans.

## AerospikeSessionManager

Sessions are modeled like `FileSessionManager` / `S3SessionManager` (one record per
message, via the `SessionRepository` CRUD contract), not like `SnapshotSessionManager`
(one blob per agent) — the message-log shape is what covers multi-agent
orchestrators, which `SnapshotSessionManager` explicitly does not.

- **Composite string keys** in one configurable set (default `strands_sessions`):
  `<session_id>`, `<session_id>:agent:<agent_id>`,
  `<session_id>:agent:<agent_id>:msg:<message_id>`, and
  `<session_id>:multiagent:<multi_agent_id>`. Session/agent ids may not contain `:`
  (validated at construction and on every write) since a colon in a segment would
  let it bleed into the next.
- **All four of `read_message` and `update_message`'s callers, and `create_message`,
  are pure key lookups** — the fastest path in Aerospike, and the first thing this
  skill's guidance checks for. `list_messages` is the one access pattern that looks
  like it needs a range scan; it doesn't, because each agent record carries an `n`
  bin (message count), atomically set to `message_id + 1` on every `create_message`.
  `list_messages` reads that one bin, then does a **single batch read** across the
  exact key range `[offset, end)` — no scan, no secondary index, ever.
- **The session record carries `aids` / `maids` list bins** (agent ids, multi-agent
  ids), appended atomically via a CDT `list_append` operation whenever
  `create_agent` / `create_multi_agent` runs. `delete_session` reads these two lists
  plus each agent's message count to build the _exact_ set of keys to remove, then
  issues one `batch_remove` — again, no scan.
- Each record stores its payload as a single JSON-serialized `d` bin (matching
  `FileSessionManager` / `S3SessionManager`'s JSON-blob approach) rather than
  decomposing `Session` / `SessionAgent` / `SessionMessage` into typed bins per
  field — those dataclasses are internal to Strands and can grow fields over time;
  a JSON blob absorbs that without a schema migration on this side.

## AerospikeMemoryStore

`MemoryStore.search` has no required implementation strategy; the SDK's own
`FileMemoryStore` falls back to fetch-everything-and-score client-side (fine for a
local file tree, not for a cluster). This store instead does lexical search
server-side:

- Each entry's content is tokenized into a `tok` list bin, with an Aerospike **list
  secondary index** on it (created idempotently in `initialize()`, swallowing
  `IndexFoundError`). A query token is looked up via
  `predicates.contains(..., INDEX_TYPE_LIST, token)`, which uses the index rather than scanning.
- All of a store's entries live in one shared, configurable set (default
  `strands_memory`) alongside every other named store on the same cluster, keyed
  `<name>:<slug>`. A query additionally applies a compiled filter expression
  (`store == name`) on top of the index-narrowed candidates — confirmed, in this
  package's own development, to combine correctly in one query rather than requiring
  a second round trip — so cross-store leakage is impossible without a per-store set
  per name (which would need dynamic, user-string-derived Aerospike set names).
- **Lexical only.** This backend does not use embeddings. Semantic search uses
  the separate `AerospikeVectorMemoryStore` backend below.
- `add()` mirrors `FileMemoryStore`'s slugify-and-merge behavior (a fact sharing a
  heading with an existing entry is appended to it, not duplicated), including the
  same key-aware extractor that lists existing headings so automatic extraction
  reuses topic names instead of fragmenting them.

## AerospikeVectorMemoryStore

- **One record per exact text per store.** The default set is
  `strands_vector_memory`, separate from the lexical set. The key is SHA-256 over
  the length-prefixed UTF-8 store name followed by the exact UTF-8 content;
  separators in the text or name cannot alias a different key. `add()` embeds
  the content, then atomically upserts its `txt`, `store`, `md` (JSON metadata
  or JSON `null`), and `embedding` (`FLOAT32` vector) bins in one record write.
  The SDK's default behavior allows up to two retries of this idempotent put
  against the same key; callers can override the retry policy via `behavior=`.
  Repeated writes do not create a second record. The last write applied by
  Aerospike wins for the embedding and metadata; omitted metadata clears the
  previous value. Distinct texts, even if they share a heading, do not merge.
- **Server-side scan and rank, not indexed nearest-neighbor search.** A typed
  expression filters `store == name` on the server before ranking by cosine
  similarity. The query projects only text, metadata and the computed score.
  It does not return stored embeddings. Unknown scores rank last, and entries
  with unknown or nonfinite scores are omitted. Each node scans its portion of
  the set and scores matching records before returning at most `k` to the SDK
  for its ranked merge.
  `max_search_results` (1–1000, default 10, overridable per query) bounds result
  count, not scan work. Large sets may need a longer query socket timeout via
  `behavior=`. There is no secondary index or client-side ranking fallback.
- **Plan for record size and growth.** Text, JSON metadata, the vector
  (`6 + 4 × dimensions` bytes), and record overhead must fit the namespace's
  record size limit; the store does not chunk entries. Distinct texts accumulate
  unless the application manages retention (for example, namespace TTL where
  enabled). Use a dedicated set if its size or retention needs independent
  management. `initialize()` requires vector bins and ranked queries on every
  node (Aerospike Server 8.2.1+).
- **Keep one embedding space per store.** The application supplies the embedder
  and must use the same model, preprocessing, and dimensions for add and
  search. Set `embedding_dimensions` consistently across instances of the
  same store to reject mismatches before a write or query. If omitted, the first
  valid embedding sets the dimension count for that instance only; the store
  does not persist or look up the count. Existing incompatible records cannot
  be scored, and models with the same dimensions may silently produce
  incomparable scores. When switching models or dimensions, re-embed and
  reingest the text into a fresh store name, then switch retrieval to that
  store. There is no automatic migration or backfill.

## Testing

The top-level tests use real Aerospike CE in Docker
(`scripts/start_aerospike_ce.sh`). `tests/conftest.py` skips these tests if the
server is unreachable. They truncate test sets between cases; run them only
against a dedicated test database.

`tests/test_agent_integration.py` goes one level up from testing each class in
isolation: it wires all three into a real `strands.Agent` (with a minimal
in-repo mock `Model`, since a live agent invocation is otherwise not exercised by
the per-class tests) to confirm the hook wiring and call signatures Strands actually
uses, not just the shapes this package assumed they'd be.

Run the vector unit tests without a server using Python 3.11+ and the locked `vector` extra:
`uv run --locked --python 3.11 --extra vector --extra dev pytest tests/vector -m "not integration"`.
For a live run, set `AEROSPIKE_VECTOR_TEST_PORT` to opt in, optionally set
`AEROSPIKE_VECTOR_TEST_HOST` (default `127.0.0.1`) and
`AEROSPIKE_VECTOR_TEST_NAMESPACE` (default `test`), and run
`uv run --locked --python 3.11 --extra vector --extra dev pytest tests/vector -m integration -rs`.
The vector test uses random store names in a test set, deletes only its own
records, and skips without an explicit port or if the connected cluster lacks
the required capabilities. A connection failure on an explicitly selected port
fails the test. A compatible test image is
`aerospike/aerospike-server-enterprise:8.2.1.0`; the legacy CE setup is not
sufficient unless it exposes both vector bins and ranked queries.
