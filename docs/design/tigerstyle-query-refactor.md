# TigerStyle query and server refactor

Scope: `tracelake-query/src/{record_query.rs,record_query/*,path_filter.rs,trace_fetch.rs,merge.rs}`
and `tracelake-server/src/{limits.rs,store.rs}`. Behavior, public APIs, response shapes,
and existing verification properties are unchanged. Project doc-comment rules and the
verification protocol override TigerStyle's no-comment rule where they conflict; public
items keep doc comments and existing tests/proofs stay intact.

## Module purposes

- `record_query`: validates typed filters and projections, prunes compacted record segments
  with per-field stats, and merges hot records over compacted records in primary-key order.
- `path_filter`: validates and evaluates span/trace path predicates, computes trace views
  and rollups, and answers segment/index pruning questions.
- `trace_fetch`: reads one or many traces beside compaction, retries bounded races, merges
  hot and compacted span layers, and bounds the hot text-index cache.
- `merge`: deduplicates span layers by `span_id` with last-layer precedence and sorts by
  `(start_time, span_id)` using a deterministic hasher.
- `limits`: per-tenant read timeout, concurrency, token-bucket rate limits, and OTLP span
  limits with bounded tenant maps.
- `store`: selects local/S3/GCS object storage from validated settings and builds paths.

## Limits

| Resource | Limit | Enforcement |
|---|---|---|
| Read attempts beside compaction | `MAX_READ_ATTEMPTS = 5` | bounded loop; last take stands; `Overtaken` after 5 |
| Cached hot text indexes | `MAX_CACHED_HOT_INDEXES = 32` namespaces | clear on store; postcondition asserts len <= 32 |
| Tenant maps in limiters | `MAX_TRACKED_TENANTS_PER_LIMITER = 4096` entries | clear before new tenant exceeds cap; postcondition asserts bound |
| Record query result rows | caller `limit` (default 100) | stops at limit when positive; existing zero-limit behavior preserved |
| Segment scan / index sets | manifest segment count / index doc count | one pass per segment; counters asserted against manifest |
| Function size / columns | 70 lines / 100 columns | oversized helpers split; long string literal wrapped |
| Assertions | at least two per non-trivial helper | invariants, pre/postconditions, positive and negative bounds |

## Fault model

- Object-store reads and decodes return `QueryError`; missing segment files during a
  rewrite are retried at most `MAX_READ_ATTEMPTS` times and a same missing path twice is
  returned immediately.
- Compaction racing a read moves the hot-store epoch; `take` reruns up to the same bound
  and the final pair is accepted so the hot-before-manifest read order stays consistent.
- Corrupt manifests, stats, schemas, and user queries are operating errors mapped to
  `QueryError`/`StoreError`, never assertions. Assertions guard programmer invariants on
  locally constructed values, counters, scopes, and postconditions.
- Limiter mutex poisoning is recovered via `into_inner`; clock reads use monotonic
  `Instant` and saturating elapsed time. Map caps drop old tenant buckets at the cap.

## Napkin math

- A record query touches one manifest plus one pack read per unpruned segment; projection
  and filter fields are collected once in a `BTreeSet`, bounding requested field reads by
  `|projection| + |filter fields| + 1`.
- A multi-trace fetch reads one manifest and one bloom per segment, then packs only for
  bloom-positive trace ids; output is bounded by the requested trace count.
- Limiters perform one map lookup/insert per request/tenant in memory; capping at 4096
  tenants keeps state at tens of kilobytes while serializing only at lock acquisition.
- Merge is `O(n)` deduplication plus `O(n log n)` sort over spans; assertions are `O(1)`
  or a single pass over produced rows.

## Refactors applied

- `record_query`: removed dead field set in `validate`; split `query_records_of` into
  `needed_query_fields`, `read_manifest_records`, `merge_hot_records`, and
  `filter_and_project_records`; added sorted-field, segment-counter, override, deletion,
  ordering, and limit assertions plus unit tests for each helper.
- `path_filter`: split predicate value matching into equality/inequality/ordering/in/set/
  contains/text helpers and kept validation bounded and asserted; split `trace_view` into
  status/duration/score/max-latency/base-view/rollup helpers; extracted projection
  dedupe/trace-path helpers; replaced the `unreachable!` ordering arm with an explicit
  branch; added assertions and unit tests for the pure helpers.
- `trace_fetch`: asserted read-attempt bounds, cache bound, trace-key subsets, tombstone
  bounds, merge postconditions, and deleted/hot id bounds; wrapped the long error line.
- `merge`: asserted distinct/input span bounds and post-sort invariants; added a test for
  duplicate ids inside one layer.
- `limits`: added bounded tenant-map helper and cap, monotonic elapsed assertions, token
  bounds, rate/burst relationships, zero-cap behavior assertions, and a cap-clearing test.
- `store`: extracted shared leaf-path helper, asserted parse round-trip, settings
  postconditions, path shape, scoped-prefix invariants, and description prefix.

## Remaining TigerStyle debt

- Filter trees (`RecordFilter`, `PathFilter`) and JSON path resolution still recurse with
  depth set by input shape; recursion elimination to an explicit bounded stack was not
  attempted to preserve error/behavior semantics in this pass.
- `record_query` zero-limit behavior (equality cap check) is preserved rather than changed.
- Limiter maps clear all tenants at `MAX_TRACKED_TENANTS_PER_LIMITER`; a hard single-batch
  tenant list larger than the cap is bounded only by input request size before the
  post-apply clear.
- Existing allocations per request/segment (packs, result vectors, JSON values) remain
  dynamic rather than startup-preallocated; this refactor keeps current allocations and
  bounds them by query/response semantics.
