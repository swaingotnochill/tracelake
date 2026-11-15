# Alpha readiness

This is the alpha checklist for TraceLake as a trace database. It states what a
user can do today, what is required before calling the release an alpha, and what
is explicitly out of scope.

## What works

| Capability | How to use it | Evidence |
|------------|---------------|----------|
| Ingest spans | `POST /v1/spans`, `put_spans` | `db.rs` tests, server e2e |
| Fetch a full trace | `POST /v1/traces/...`, `get_trace` | `trace_fetch.rs` tests, bloom-skip proof, range-read fetch |
| Structural search | `TraceSearch` with status, model, time | `search.rs` tests, stats-prune proof |
| Full-text search | `TraceSearch.text_query` | `text_indexer.rs`, `search.rs` tests |
| Aggregate spans | `POST /v1/spans/aggregate` | `aggregate.rs`, server e2e |
| Define a table | `PUT /v1/tables/{t}/{ns}/{table}/schema` | schema registry tests |
| Evolve a table | register a compatible shape | `evolve` property tests, server e2e |
| Inspect inferred span paths | `GET /v1/namespaces/{t}/{ns}/schema` | `path_schema` property tests, catalog and server tests |
| Declare a custom path | `PUT /v1/namespaces/{t}/{ns}/schema` | declaration tests, server e2e |
| Path bounds for pruning | compaction writes `.paths`; `SegmentStats::path_may_match` | `path_index` property tests, compactor test |
| Filter by custom path | `TraceSearch.filter` | `path_filter` tests, hot/cold search test |
| Filter span aggregation | `AggregateRequest.filter` | aggregate hot/cold test |
| Path text predicate | `PathOperator::Text` | `path_filter` text test |
| Background compaction | `TRACELAKE_COMPACT_INTERVAL_MS` | server background task, shared gate |
| Write and query records | `POST .../records`, `GET .../records/{id}`, `POST .../query` | `record_query` tests |
| Aggregate records | `POST .../aggregate` | `aggregate.rs`, server e2e |
| Filter span aggregation | `AggregateRequest.filter` | aggregate hot/cold test |
| Project custom paths | `TraceSearch.include_paths` | search projection test |
| Ingest inspect-ai evals | `POST /v1/evals` | `inspect_ai.rs`, example log |
| Delete a trace or record | `DELETE /v1/traces/...`, `DELETE .../records/{id}` | delete e2e test |
| Retention | `POST /v1/retention` with a cutoff | retention test |
| Read limits | timeout and per-tenant cap | limiter unit tests, 429 e2e test |
| Dependency advisories | `audit` CI workflow | `.github/workflows/audit.yml` |
| Select an object store | `TRACELAKE_STORE=local`, `s3`, or `gcs` | `store.rs` tests |
| Change a field's type | register the new type | migration e2e test |
| Cache hot text index | automatic | index-reuse test |
| S3-compatible storage | `TRACELAKE_STORE=s3` with an endpoint | Smoke run against Moto: ingest, compact, restart fetch |
| Durable storage | `TRACELAKE_DATA_DIR`, or an S3 or GCS bucket | restart test, store selection tests |
| Compaction | `POST /v1/compact` | segment tests, server e2e |

## Alpha exit criteria

| Criterion | State | Note |
|-----------|-------|------|
| Every write is durable before the client sees 200 | Yes | SlateDB WAL; restart test |
| A trace fetch reads one pack and skips absent traces with bloom filters | Yes | Bloom-negative test. Segments are read as three ranges, so cost follows trace size, measured at 0.14 to 0.17 ms per trace |
| A search can skip a segment without reading it | Yes | Deleted-pack proofs |
| Repeated text searches over hot data reuse one index | Yes | The reader caches one index per namespace until a write; `repeated_text_searches_reuse_the_hot_index` |
| Analytics do not deserialize rows | Yes | Parquet columns and DataFusion |
| Schemas can change without rewriting history | Yes | Pack field descriptors and defaults |
| Tenant isolation at the key and path level | Yes | Isolation tests |
| A single process can restart without data loss | Yes | Restart test |
| Dependency advisories are checked in CI | Yes | `audit` workflow on changes and weekly |
| Object storage is selectable at runtime | Yes | Local round trip and store selection tests. S3 was exercised end to end against an S3-compatible emulator: ingest, compact, six segment objects, and a trace fetch after a server restart. GCS remains configuration-tested only |
| Request size is bounded | Yes | 32 MiB body limit |
| A read cannot run forever | Yes | 30 s query timeout, 504 on expiry |
| One tenant cannot starve others | Yes | 16 concurrent reads per tenant, 429 above it |
| Compaction does not duplicate records | Yes | Watermark plus hot-key deletion; repeat-compaction test |
| Deletes and retention exist | Yes | Tombstones mask compacted copies; delete and retention tests |
| Deleted bytes are reclaimed | Yes | Compaction rewrites affected segments, drops deleted rows, removes empty segments, and deletes old files; the test asserts smaller files and an absent trace in the new pack |
| Authentication exists | Optional admin token plus tenant-scoped read/write tokens | `TRACELAKE_API_TOKEN`, `TRACELAKE_TENANT_TOKENS`, auth tests |
| Request-rate limiting exists | Read cap per tenant | `TRACELAKE_TENANT_RATE`, limiter test; ingest is not rate-capped |

## Required before the alpha tag

1. A live GCS run. S3 was smoke-tested against an S3-compatible emulator with
   path-style addressing. GCS needs a bucket and `GOOGLE_*` credentials, which
   are not available here.

## Operational notes

- Read limits are set by `TRACELAKE_QUERY_TIMEOUT_MS` (default 30000),
  `TRACELAKE_TENANT_CONCURRENCY` (default 16), and `TRACELAKE_TENANT_RATE`
  (default 0, disabled). The cap and rate are per process and per tenant name.
  A request over the cap or rate gets 429. A request past the timeout gets 504.
  The timeout wraps the database call; the permit is released when the call
  returns, times out, or is cancelled. Reads and ingest share the same
  per-tenant rate bucket.
- S3 requests use path-style addressing when `TRACELAKE_ENDPOINT` is set, which
  is what MinIO, Moto, and similar servers expect.
- `TRACELAKE_STORE` selects `local` (default), `s3`, or `gcs`.
  `TRACELAKE_BUCKET` names the bucket. `TRACELAKE_REGION` and
  `TRACELAKE_ENDPOINT` configure S3 or an S3-compatible server such as MinIO.
  `TRACELAKE_PREFIX` scopes remote paths and defaults to `tracelake`.
  Credentials come from the provider chain (`AWS_*` or `GOOGLE_*`); the server
  never reads keys from its own settings.
- For a local store, the server writes the hot store and segments under
  `TRACELAKE_DATA_DIR`. Back up that directory, or the bucket prefix on object
  storage.
- One server process owns a data directory. Two processes against one directory
  are untested.
- Compaction runs on a background interval (`TRACELAKE_COMPACT_INTERVAL_MS`,
  default 30000; `0` disables it) and on `POST /v1/compact`. Both paths share a
  process-local gate, so they cannot compact the same hot store concurrently.
  It compacts keys above each namespace watermark, publishes the segment, then
  deletes those hot keys. A crash between publish and delete leaves duplicates
  that the watermark skips on the next run.
- A manifest carries a generation and owner. Publication checks the generation
  the caller read and uses a conditional PUT on stores that support it (S3 and
  the in-memory test store); a stale writer is rejected. Local filesystems do not
  implement conditional update, so they fall back to a plain PUT. One writer per
  local directory remains the supported topology.
- A pass is bounded by `TRACELAKE_COMPACT_MAX_SEGMENTS` (default 8) and each
  segment by `TRACELAKE_COMPACT_MAX_SPANS` (default 100000). Splits happen at
  trace boundaries; one oversized trace stays in one segment. `0` disables a
  bound.
- A span or record that arrives with a key below the watermark stays in the hot
  store and is served from there. It is not copied into a segment. This keeps
  late data readable while hot data is retained, and is a limitation once hot
  retention exists.
- Text search over the hot store keeps a base index and small delta indexes per
  tenant and namespace. New spans build a delta; an updated or removed span
  rebuilds the base. At most 8 deltas or 10,000 delta spans are kept before the
  next write forces a full rebuild. The cache holds at most 32 namespaces; past
  that it is cleared.
- Deletes write a tombstone under `v1/d/`, remove the hot copy, and mask
  compacted copies. Compaction folds tombstones into the manifest, rewrites any
  segment whose bloom names a tombstoned id, drops the deleted rows, removes a
  segment that becomes empty, and deletes the old files. Once no retained
  segment and no hot copy can hold the id, the tombstone is collected from the
  manifest. Deleted trace or record ids must not be reused after that point.
  Retention deletes traces whose latest span starts before the cutoff.
- Ingest observes `Span.attributes` and infers a per-namespace path schema.
  Paths are typed, and a changed type is kept as an epoch; an incompatible change
  becomes `json` and records a conflict. The schema is persisted only when its
  shape changes and is exposed at `GET /v1/namespaces/{tenant}/{namespace}/schema`.
- Compaction writes `{segment}.paths` with path presence and typed scalar values,
  plus `{segment}.pathdir` recording the byte range of every path entry and of
  the trace mapping. The segment manifest carries per-path min/max bounds and a
  `paths_indexed` flag. A single span-scoped path predicate range-reads its own
  entry, the trace dictionary, and the document map instead of decoding the
  whole `.paths` object; composite and trace-scoped predicates still fall back.
  Old segments and truncated path indexes fall back to the pack.
- `TraceSearch.filter` evaluates a predicate tree with `span`, `root`, `any`,
  `all`, and `trace` scopes. The path index supplies candidate trace ids; only
  those traces are read from the pack, and hot spans are merged before the exact
  check. `trace` scope exposes root attributes plus status, span count, models,
  token and cost totals, duration, score bounds, and error counts.
- `PathOperator::Text` matches query tokens case-insensitively. A single-token
  predicate on an `attributes.*` path uses the segment JSON text index when that
  path was indexed, so only candidate traces are read. Multi-token predicates
  and other roots scan the exact span set. A namespace with a path schema
  indexes only paths declared with `full_text_search: true`; a namespace
  without a schema keeps indexing every attribute. Predicates on paths that
  were not indexed fall back to the exact scan.
- Span aggregation accepts the same predicate tree and includes hot spans.
  Record aggregation includes hot records and still rejects a path filter. Both
  deduplicate a hot/compacted pair by primary key, with the hot row winning.
  A declared `attributes.*` path with `materialize: true` is written as a
  Parquet column and can be used in span aggregation `group_by` and metrics.
  `TraceSearch.include_paths` projects selected span or trace paths into each
  summary. A declared `trace.*` path with a `root`, `max`, `min`, `sum`, or
  `count` rollup is computed from its span source and is queryable and
  projectable like a built-in trace field.
- Trace packs are version 3: each trace block is framed with a codec byte and
  stored as Zstd when that is smaller, with the block CRC covering the framed
  bytes. Version 2 packs still decode. Segments record a `hot`, `warm`, or
  `cold` tier; with `TRACELAKE_PACK_CACHE` a server caches hot and warm pack
  blocks on local disk and reads cold packs from object storage only.
- The server compacts on an interval by default, in addition to
  `POST /v1/compact`. Manifest publication is generation-fenced on stores with
  conditional PUT; local filesystems fall back to an unconditional PUT.
- `TRACELAKE_READ_ONLY=1` opens SlateDB with a reader handle. A read-only
  server serves fetch, search, record query, and aggregation but rejects ingest,
  delete, and compaction with 503. It sees data flushed by the writer and
  published segments; its hot text index is rebuilt per query. One writer still
  owns the hot store.
- Authentication is optional. `TRACELAKE_API_TOKEN` is a global admin bearer
  token. `TRACELAKE_TENANT_TOKENS` adds `tenant:token[:read]` grants: the
  middleware requires the token's tenant to match the tenant in the path or
  JSON body, refuses `read` tokens on write routes, and reserves cross-tenant
  operations such as compaction for the admin token. Without either variable,
  bind to loopback or a private network.

## Out of scope for alpha

- Vector search and embedding indexes.
- Multi-region replication.
- A SQL surface. Queries are typed structs and JSON.
- User accounts, attribute-based RBAC, and audit logs.
