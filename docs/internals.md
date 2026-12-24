# Internals

This is the working guide to the code: where each behavior lives, which
invariants hold, and how the pieces are verified. It is not a file-by-file
summary. It follows the decisions a maintainer has to make.

## Module map

| File | Owns |
|---|---|
| `tracelake-core/src/span.rs` | `Span`, `Trace`, `SpanType`, `SpanStatus`, `TokenUsage`, `EvalScore` |
| `tracelake-core/src/key.rs` | Span, record, and tombstone keys; identifier validation; timestamp codec |
| `tracelake-core/src/trace_pack.rs` | Trace pack encode, decode, block framing, directory lookup |
| `tracelake-core/src/record_pack.rs` | Record pack encode, decode, field descriptors, projection |
| `tracelake-core/src/segment.rs` | Manifest, segment entry, file kinds, stats, tombstones |
| `tracelake-core/src/bloom.rs` | Bloom filter and its decode bounds |
| `tracelake-core/src/schema.rs` | `TableSchema`, `FieldType`, record validation, defaults, evolution, coercion |
| `tracelake-core/src/path_schema.rs` | Path grammar, type inference, namespace schema, declarations, rollups |
| `tracelake-core/src/path_index.rs` | Per-segment path presence and typed values, path directory |
| `tracelake-ingest/src/db.rs` | SlateDB handle, span and record writes, deletes, tombstones, scans |
| `tracelake-ingest/src/ingest.rs` | Ingest errors and validation boundary |
| `tracelake-ingest/src/inspect_ai.rs` | inspect-ai log to `inspect_ai_samples` rows |
| `tracelake-compact/src/compactor.rs` | Trace compaction, grouping, splitting, segment writes, rewrite |
| `tracelake-compact/src/lifecycle.rs` | Compaction lifecycle state machine, phases, events, invariants |
| `tracelake-compact/src/record_compactor.rs` | Record compaction, migration, rewrite |
| `tracelake-compact/src/manifest_writer.rs` | Manifest read, generation fence, conditional publish |
| `tracelake-compact/src/column_writer.rs` | Span and record Arrow batches and Parquet |
| `tracelake-compact/src/text_indexer.rs` | Tantivy index build, container, search |
| `tracelake-compact/src/path_schema_store.rs` | Per-namespace path schema objects |
| `tracelake-compact/src/path_schema_catalog.rs` | Observe, merge, cache, and declare path schemas |
| `tracelake-compact/src/schema_store.rs` | Table schema registry and evolution |
| `tracelake-compact/src/trace_pack_writer.rs` | Range-read fetch and tiered pack cache |
| `tracelake-query/src/trace_fetch.rs` | `get_trace`, bloom checks, hot/cold merge |
| `tracelake-query/src/search.rs` | `search_traces`, segment pruning, hot text index |
| `tracelake-query/src/path_filter.rs` | Predicate tree, scopes, trace view, projection |
| `tracelake-query/src/aggregate.rs` | Span and record aggregation through DataFusion |
| `tracelake-query/src/record_query.rs` | Record filters, pruning, projection, point lookup |
| `tracelake-query/src/merge.rs` | Span merge and precedence |
| `tracelake-server/src/lib.rs` | Router, auth middleware, app state, compaction gate |
| `tracelake-server/src/limits.rs` | Per-tenant timeout, concurrency, rate |
| `tracelake-server/src/store.rs` | Local, S3, and GCS store selection |
| `tracelake-server/src/*_handler.rs` | Request parsing and status mapping |

## Invariants

These are the rules the code relies on. A change that breaks one is a bug even
if every test still passes.

1. A span key sorts by tenant, namespace, trace id, start time, then span id.
2. Every span in a trace block belongs to that block's trace. The pack
   directory is sorted by trace id.
3. A segment is immutable after its manifest entry is published.
4. On a store with conditional PUT, a manifest generation only moves forward
   and a stale publisher is rejected. A local filesystem has no fence.
5. A query never returns a span from a deleted trace. Tombstones from the
   manifest and the hot store are unioned before any read.
6. On a duplicate `span_id`, the hot copy wins, then the newer segment.
7. A pruned segment cannot contain a matching row. This holds for time bounds,
   record field bounds, and path bounds.
8. A bloom negative is definitive. A bloom positive is only a candidate.
9. A record is identified by its primary-key value. There is no second id.
10. A pack written under an older table schema stays readable after the schema
    evolves.
11. The hot store keeps the newest copy of every record until compaction
    deletes it. Record pruning assumes this.
12. The compactor deletes a hot key only after the manifest that names its
    segment is published.

## Algorithms

### Key encoding

`encode_span_key` writes the timestamp as exactly 20 ASCII digits. The largest
non-negative `i64` has 19 digits, so every value fits and byte order equals
numeric order. `decode_timestamp` refuses anything that is not 20 digits or
does not fit in `i64`. Kani proves the digit fold is total on arbitrary
width-20 bytes in the default tier, and carries harnesses for codec
round-trip and ordering in the opt-in `heavy-proofs` tier (symbolic decimal
conversion exceeds the CI solver budget, so those two are not PROVEN yet).

Identifiers are validated before they enter a key or an object path.
`validate_path_segment` rejects `/`, `\`, `.`, `..`, control characters, empty
values, and values over 1024 bytes.

### Grouping

`group_spans` walks spans in key order once. A change of tenant, namespace, or
trace id starts a new group or trace. It does not sort and it does not hash, so
its cost is linear and its output order is the key order. A property test pins
the partition law: every span appears exactly once and groups keep first-seen
order.

### Compaction watermark

Span compaction keeps no watermark. `collect_pending` takes every hot span not
hidden by a tombstone, the compactor publishes it and deletes its hot key, and
the published manifest sets `watermark` to null. A manifest written by an older
compactor may still carry a watermark; the span compactor ignores it and clears
it on the next publish, so a late span that sorts below the old watermark is
compacted (regression test
`a_span_that_sorts_below_the_old_watermark_is_compacted`). A crash between
publish and delete leaves duplicates; the next pass finishes the
`hot_deletes_pending` list and reads merge copies by span id.

Record compaction keeps no watermark either. It records each published
segment in the table manifest's `hot_deletes_pending` list, deletes a hot record
only while it still equals the published record, clears the pending mark, and
clears any legacy watermark. A late record key below an old watermark is
compacted on the next pass. Regression tests include
`a_late_record_below_the_old_watermark_is_compacted`,
`a_crash_after_publish_does_not_duplicate_a_record`, and
`a_crash_between_publish_and_delete_keeps_a_newer_record`.

### Manifest fence

`publish_manifest` reads the current object, compares the caller's generation
with the stored one, increments, and writes with `PutMode::Update` (or
`PutMode::Create` for the first publish). A precondition failure becomes
`ManifestConflict`. Local filesystems return `NotImplemented` for conditional
updates, so the function falls back to a plain PUT. That is why one writer per
local directory is the supported topology.

### Fetch

`get_trace` reads the manifest, unions tombstones, checks each segment's bloom,
and calls `read_trace_tiered`. That function reads the header, then the
directory, finds the entry by binary search, and reads only the block. The
block CRC is checked before decompression. The hot spans are read last and
merged by `span_id`.

### Bloom filters

The filter uses double hashing: two base hashes produce `k` positions. The bit
position function is shared by insert and contains, so a false negative is
structurally impossible. The decoder validates the bit count against the stored
word count before allocating. A property test bounds the observed false-positive
rate below 5% at the 1% target.

### Stats pruning

A trace segment prunes on time bounds and manifest status, model, tag, span
type, and score statistics. Structural, full-text, and supported custom-path
searches merge segment and hot summary tables without reading trace packs,
including traces split across segments or hot and compacted layers. A path
predicate prunes on per-path min and max before values or spans are read. A
record segment prunes on per-field bounds and on up to 64 distinct string
values.

The pruning law is one-directional: if a segment is pruned, no row in it can
match. A missing bound never prunes. A path bound is never compared across
types: if the segment's path type cannot hold the predicate value, the segment
prunes; a `json` or array path never prunes.

### Path filters

A predicate has a scope, a path, an operator, and a value. Scopes:

| Scope | Meaning |
|---|---|
| `span` | The span itself. In trace search it behaves like `any`. |
| `root` | The trace's root span |
| `any` | At least one span matches |
| `all` | Every span matches |
| `trace` | A field on the derived trace view |

The evaluation order is deliberate:

1. Validate the tree once, before any read.
2. Ask the manifest bounds whether the segment can match.
3. If the filter is one span-scoped predicate, range-read its `.pathdir` entry
   and answer from that entry.
4. Otherwise decode the whole `.paths` object and intersect or union document
   sets.
5. If the index cannot answer (`root`, `all`, `trace`, negation, `contains_*`,
   text, or a truncated index), read the pack and test exact spans.
6. Merge hot spans last, then test the full trace.

The trace view is computed from spans at query time. It exposes `trace_id`,
`span_count`, `status`, `error`, `error_count`, `has_error`, `models`,
`span_types`, `tool_calls`, `total_cost`, `total_tokens`, `duration_ms`,
`max_latency_ms`, `max_score`, `min_score`, and `attributes` from the root
span. A declared `trace.*` rollup adds a computed field.

### Text search

A segment `.text` file is a Tantivy index over `name`, `input`, `output`,
`error`, and attribute JSON. Search returns trace ids, not a ranked document
list, because one trace can match on several spans. The caller uses those ids to
keep only matching spans. A query with text but no path filter still decodes the
segment pack; only a path filter narrows the trace reads.

Hot text search keeps one base index per tenant and namespace. A write bumps a
version counter. A new span builds a small delta index; an updated or removed
span forces a full rebuild. The cache allows 8 deltas or 10,000 delta spans
before a rebuild, and holds at most 32 namespaces.

A single-token `attributes.*` text predicate can use the segment JSON index
when the path was declared `full_text_search: true`. Multi-token predicates and
other roots scan exact span values.

### Aggregation

`aggregate_spans` and `aggregate_records` build a set of Parquet files, register
them in a DataFusion `SessionContext`, and run one SQL statement.

- Unfiltered span aggregation reads the segment `.columns` files plus a
  temporary batch for hot spans.
- Filtered span aggregation uses segment `.columns` plus the hot Parquet batch
  for an indexed single-span `attributes.*` predicate across hot-only, cold,
  multi-segment, and hot+cold layered traces. It maps path-index span documents
  to summary span ids and keeps the newest live copy per span id before reading
  candidate columns. Predicates or scopes the path index cannot answer still
  collect matching traces from their spans and build a temporary batch; both
  paths return exact results.
- Structural search merges layered traces from segment summary parts and hot
  summary tables, so status, model, time, tag, type, score, and text filters do
  not read trace packs. Only custom path predicates whose index cannot answer
  (e.g. path `text`/set containment or truncated indexes) and declared rollups
  decode path values or spans from a pack.
- Record aggregation reads the table's `.columns` files plus a hot batch.
- A `NOT IN (SELECT id FROM tombstones)` clause removes deleted ids.
- A `ROW_NUMBER()` over `(trace_id, span_id)` or the record primary key keeps
  the hot copy and drops the compacted duplicate.

The metric aliases are `count`, `sum_<field>`, `avg_<field>`, `min_<field>`,
`max_<field>`, `p50_<field>`, `p95_<field>`, and `p99_<field>`. Percentiles use
DataFusion's `approx_percentile_cont`, so they are approximate.

### Record query

`query_records` validates the filter and projection against the schema before
reading. It prunes each segment with `record_stats_may_match`, decodes only the
fields the query needs plus the primary key, merges hot records last, sorts by
primary key, and truncates to the limit.

A filter or projection that names an undeclared field, or uses a value of the
wrong type, fails before the first segment read. A comparison matches only when
the field is present and not null.

## Concurrency and limits

One process owns the hot store for writing. Any number of processes may open it
read-only, but they see flushed data only.

Compaction is serialized per process by a `tokio::sync::Mutex`. Two processes
can still compact the same namespace; unique per-attempt segment paths prevent
shared file writes, and the manifest fence rejects the stale publisher on S3,
GCS, and in-memory stores. A local directory has no generation fence.

| Limit | Default | Configuration |
|---|---|---|
| Request body | 32 MiB | fixed |
| Query timeout | 30 s | `TRACELAKE_QUERY_TIMEOUT_MS` |
| Concurrent reads per tenant | 16 | `TRACELAKE_TENANT_CONCURRENCY` |
| Reads and ingest per tenant per second | disabled | `TRACELAKE_TENANT_RATE` |
| Compaction interval | 30 s | `TRACELAKE_COMPACT_INTERVAL_MS` |
| Spans per segment | 100,000 | `TRACELAKE_COMPACT_MAX_SPANS` |
| Segments per pass | 8 | `TRACELAKE_COMPACT_MAX_SEGMENTS` |
| Search results (HTTP) | 50 | request `limit`, maximum 1000 |
| Aggregate groups | 100 | request `limit`, maximum 1000 |
| Record results | 100 | request `limit`, maximum 1000 |

HTTP search defaults to 50 results; the legacy `TraceSearch` library request
defaults to 100. Every HTTP search, aggregate, and record limit has a hard
maximum of 1000, and a larger value returns 400.

The timeout wraps the database call. The concurrency permit is released when
the call returns, times out, or is cancelled. Reads and ingest share one
per-tenant rate bucket.

## Error mapping

| Source | Status |
|---|---|
| Invalid identifier, key, schema, filter, or aggregate | 400 |
| Trace, record, or schema not found | 404 |
| Incompatible schema change | 409 |
| Request over 32 MiB | 413 |
| Missing or wrong bearer token | 401 |
| Token for another tenant, or a read token on a write | 403 |
| Over the concurrency cap or the rate cap | 429 |
| Read-only process asked to write or compact | 503 |
| Query past its timeout | 504 |
| Storage, pack, or internal failure | 500; detail is redacted to stderr |

Trace fetch, search, ingest, table, span aggregate, and compaction paths return
`{"error":"internal error"}` on a 500 and log details to stderr. Record
aggregation with a `filter` returns 400 because filters are supported only for
span aggregation.

## Verification tiers

Every claim of "verified" names one tier:

| Tier | Meaning | Where |
|---|---|---|
| PROVEN | Holds for all inputs within documented bounds | `#[cfg(kani)] mod verify` |
| PROPERTY | Holds for randomized, shrunk cases; seeds committed | `tests/prop_*.rs`, `src/*/verification.rs` |
| INTEGRATION | Checked end to end on concrete scenarios | `#[tokio::test]` suites, HTTP tests |

Kani harnesses cover the timestamp digit fold, the bloom bit core and decoder,
the merge laws, `FieldType` tags, the record prune bounds, the path-index
mixed comparison, and the namespace-stats merge laws in the default tier. The
timestamp codec round-trip and ordering, the trace pack and record pack
decoders, and merge L3/L4 are opt-in `heavy-proofs` harnesses. A harness earns
PROVEN only when its run completes. SlateDB, tokio, axum, `object_store`,
serde, chrono, and crc32fast are trusted boundaries. No proof crosses into
them.

The full coverage manifest and the contributor protocol are in
[verification.md](verification.md). A new pure function in `tracelake-core` or
the pure helpers in `tracelake-query` needs a property test, and a Kani harness
when the solver can reach it.

## Debugging playbook

**A write fails with a key error.** Check the identifier first. The error names
the field: empty, `/`, `\`, `.` or `..`, a control character, or over 1024
bytes.

**A fetch returns 404 for a trace that was written.** Check the tombstone list
first. Then check whether compaction published the trace and deleted the hot
key. A read-only process sees only flushed hot data.

**A trace is out of order.** The timestamp segment is 20 digits. A hand-built
key with a different width sorts wrong.

**A search returns fewer rows than expected.** Check `limit` (HTTP default 50,
legacy library default 100), then the time bounds, then tombstones. A path
filter that cannot use the index falls back to exact stored values or a pack
scan; that is slower, not wrong.

**A text query misses a recent span.** Check whether the namespace declares a
path schema. With a schema, only paths declared `full_text_search: true` enter
the segment index. `text_query` still searches name, input, output, and error.

**An aggregate has no rows for a materialized path.** Check that the path is
declared `materialize: true`, starts with `attributes.`, has no `[]`, and has an
ordered scalar type. Then compact so the column exists.

**Compaction returns a manifest conflict.** Another publisher advanced the
generation. Read the manifest again and retry. On a local store, check that only
one writer is running.

**A query returns 429 or 504.** Read `TRACELAKE_TENANT_CONCURRENCY`,
`TRACELAKE_TENANT_RATE`, and `TRACELAKE_QUERY_TIMEOUT_MS`. The concurrency and
rate caps are per process and per tenant name; the timeout is per request.

## Where to change what

- **New HTTP route.** Add the handler, register it in `build_router`, add the
  route to `tenant_source` and `BODY_TENANT_ROUTES` if it names a tenant, and
  update the API reference.
- **New segment file.** Add a `SegmentFileKind`, write it in the compactor,
  list it in the manifest entry, and teach every reader to tolerate its
  absence.
- **New path operator.** Add it to `PathOperator`, validate its value, implement
  exact matching, implement `may_match_segment`, implement index matching or
  return `None` for fallback, and add a property test for the fallback path.
- **New field type.** Add the `FieldType` tag, the JSON coercion, the Arrow
  mapping, the record pack encoding, and the stats bounds. A tag is part of the
  pack format.
- **New index flag.** Add it to `PathDeclaration`, `PathSchema`, the declaration
  merge, the compactor, and the schema endpoint response.
- **New verified function.** Add the property test, the Kani harness when
  reachable, and the row in the coverage manifest.

Do not add a second manifest, a second key family, or a second span shape
without removing the first. The system is small because each concept has one
representation.
