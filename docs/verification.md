# TraceLake Verification Protocol

This document defines what "verified" means in TraceLake, what is covered,
how to run the verification suite, and the rules any contributor — human or
AI agent — must follow when changing verified code.

Companion research: [formal-verification-brief.md](research/formal-verification-brief.md)
(tool selection), [rocq-of-rust-assessment.md](research/rocq-of-rust-assessment.md)
(rejected alternative), [fv-implementation-report.md](research/fv-implementation-report.md)
(first results).

## 1. The three tiers

Every covered item names its verification tier and supporting evidence. A Kani
harness by itself is not a completed proof: PROVEN requires a completed Kani
run for that harness within the stated bounds; the CI workflow supplies that
evidence on core and query changes.

| Tier | Meaning | Tools | Trust level |
|------|---------|-------|-------------|
| **PROVEN** | Holds for **all** inputs within documented bounds (loop unwinds), established by a completed counterexample-free Kani run. | Kani (`#[cfg(kani)] mod verify` in the source file) | Highest — model-checked within stated bounds |
| **PROPERTY** | Holds for hundreds of randomized, shrunk cases; regressions are pinned via committed seed files. | proptest (`tests/prop_*.rs`, `src/search/verification.rs`) | High — bugs in practice |
| **INTEGRATION** | Behavior checked end-to-end on concrete scenarios. | `#[tokio::test]` suites + router-level HTTP tests | Normal test trust |

**Statistical properties** (e.g. bloom FPR ≤ 2× target) are PROPERTY tier
with explicitly generous margins; they cannot be proven, only bounded.

## 2. Trusted boundaries (NOT verified, by design)

SlateDB, tokio, axum, `object_store`, serde/serde_json internals, crc32fast,
and chrono internals are **assumptions**. No proof crosses into them. The
async orchestration (`get_trace`/`search_traces` flows, compactor I/O,
server handlers) is INTEGRATION tier: its pure decision logic is extracted
and verified (see manifest), its I/O choreography is tested.

If SlateDB returns a span `scan_prefix` did not store, no proof we write
catches that. That is the boundary, stated plainly.

## 3. Coverage manifest

| Function | Tier | Properties | Where |
|----------|------|------------|-------|
| `key::encode_span_key` / `decode_span_key` | PROPERTY (full keys) + PROVEN (digit fold) + KANI HARNESS (timestamp codec round-trip and ordering, opt-in heavy tier) | full-key round-trip, ordering, prefix laws on random keys; `parse_timestamp_digits` is proven total on arbitrary width-20 bytes in the default Kani tier; the round-trip and ordering harnesses over `encode_timestamp_bytes` are gated behind `--features heavy-proofs` because symbolic decimal conversion exceeds the CI solver budget — they are proof evidence only when a run completes, so encoder ordering and round-trip stay PROPERTY tier until then; `format!`/std-parse/String plumbing stays out of the solver by design | `key.rs::verify` (Kani), `tests/prop_key.rs` |
| `key::*_prefix` | PROPERTY | prefix isolation between traces; nested prefix structure | `tests/prop_key.rs` |
| `key::encode_span_storage_key` | PROPERTY | composes with decode to span identity | `tests/prop_key.rs` |
| `bloom::BloomFilter` insert/contains | PROVEN (bit core) + PROPERTY | `bit_position` (the one expression shared by insert/contains) proven in-bounds for all double hashes and probe counts — no-false-negative is structural (same function both sides) + statistical (proptest incl. round-trip) | `bloom.rs::verify`, `tests/prop_bloom.rs` |
| `bloom::BloomFilter::decode` | PROVEN + PROPERTY | totality on arbitrary bytes; accepted filters answer contains safely | same |
| bloom false-positive rate | statistical | absent-key hit rate < 0.05 at 0.01 target (deterministic hasher) | `tests/prop_bloom.rs` |
| `trace_pack::encode/decode_trace_pack` | KANI HARNESS (decoder totality, opt-in heavy tier) + PROPERTY (round-trip) | restamped single-byte corruptions never panic through checksum, header, and directory walk (serde-free hand-built pack); the harness is gated behind `--features heavy-proofs` and is proof evidence only when a run completes, so decoder totality stays PROPERTY tier until then; exact round-trip and read_trace robustness on random corpora are proptest-tier — serde_json span payloads stay out of the solver by design | `trace_pack.rs::verify`, `tests/prop_trace_pack.rs` |
| trace pack Zstd blocks | INTEGRATION | a repeated payload compresses below its raw span size and round-trips; a hand-built version 2 pack still decodes | `trace_pack.rs` tests |
| tiered pack cache | INTEGRATION | a hot read populates the local cache and still serves after the stored block is corrupted; a cold read bypasses the cache and rejects the corruption | `trace_pack_writer.rs` test |
| segment storage tier | INTEGRATION | a compactor configured for a tier records it on the published segment and the manifest rereads it | `compactor.rs` `published_segments_record_their_storage_tier` |
| `TracePack::read_trace` / `trace_ids` | PROPERTY (decoder totality harness is the opt-in heavy Kani tier above) | only requested block decoded; sorted ids | same |
| `segment::*` manifest types | PROPERTY | JSON round-trip equality; `next_segment_number` law; `segment_id` formatting (exhaustive 0..=999_999) | `tests/prop_segment.rs` |
| `namespace_stats::NamespaceStats` keys, codec and merge | KANI HARNESS (merge laws) + PROPERTY | encode/decode round-trip and total decoding; merge is associative, commutative and has the default identity; counts and ceilings fold exactly; Kani checks the three merge laws | `namespace_stats.rs::verify`, `tests/prop_namespace_stats.rs`, `tests/prop_key.rs` |
| `trace_summary::SummaryTable` build, merge and codec | PROPERTY + INTEGRATION | generated layered spans match an independent summary reference after build, merge and encode/decode; duplicate ids, roots, previews and derived values are covered; corruption tests reject invalid summaries without panics | `tests/prop_trace_summary.rs`, `trace_summary` unit tests |
| `query::merge_spans` | PROPERTY + KANI HARNESS (L3/L4, opt-in heavy tier) | L1 empty→empty; L2 sorted output; L3 last-layer-wins; L4 no-loss/no-spurious; L5 idempotence. The L3 and L4 harnesses are gated behind `--features heavy-proofs` and are proof evidence only when a run completes, so every law stays PROPERTY tier until then. Uses a deterministic hasher (`BuildHasherDefault<DefaultHasher>`) — OS-seeded `RandomState` is unprovable under Kani and made merges unreproducible | `merge.rs::verify`, `tests/prop_merge.rs` |
| `query::stats_may_overlap` | PROPERTY | prune soundness (never skips a possibly-matching segment) | `src/search/verification.rs` — Kani blocked: chrono `DateTime` has no symbolic construction; would need an i64-ns core extraction |
| `query::span_matches` | PROPERTY | per-filter exactness; unset filters always match; completeness | same |
| `query::summarize_trace` | INTEGRATION (+ helpers PROPERTY) | exercised via search suites | `search.rs` tests |
| `compact::group_spans` | PROPERTY | partition law: groups/traces ordered by first appearance, every span exactly once | `tests/prop_group.rs` |
| compact writers (bloom/stats/manifest/pack) | INTEGRATION | byte-exact segment round-trips | `compactor.rs` tests |
| ingest `TraceLakeDb` | INTEGRATION | write/read/isolation/100K | `db.rs` tests |
| `schema::TableSchema::validate` / `record_id` / `fingerprint` / `validate_shape` | PROPERTY | generated shapes: a record built from its schema validates, a dropped required field, an undeclared field, and a wrong-typed value are each reported; fingerprint is stable for one shape and changes with the shape; a loaded shape without its primary key is refused | `tests/prop_schema.rs` |
| `path_schema::Path::parse` / `Display` | PROPERTY | generated paths round-trip through canonical text; every emitted path reparses; malformed strings are refused | `tests/prop_path_schema.rs`, `path_schema.rs` tests |
| `path_schema::merge_types` | PROPERTY | merging is commutative, associative, and idempotent on generated types | `tests/prop_path_schema.rs` |
| `path_schema::extract_paths` | PROPERTY | deterministic extraction; every emitted path reparses and keeps its root prefix; depth and path-count bounds truncate instead of failing | `tests/prop_path_schema.rs`, `path_schema.rs` tests |
| `path_schema::NamespaceSchema::observe` / `validate_shape` | PROPERTY + INTEGRATION | observing generated extractions yields a valid shape; numeric widening bumps the epoch without a conflict, an incompatible change becomes `json` and records a conflict; an unchanged observation does not bump the version | `tests/prop_path_schema.rs`, `path_schema.rs` tests |
| `compact::path_schema_store` | INTEGRATION | absent schema reads as none, a schema round-trips, tenant/namespace/collection are isolated, and a stored shape with an invalid path is refused | `path_schema_store.rs` tests |
| `compact::path_schema_catalog` | INTEGRATION | observing spans persists their paths, a repeated observation does not bump the version, numeric widening and incompatible-type conflicts are distinct, and schemas are isolated by tenant and namespace | `path_schema_catalog.rs` tests |
| path schema HTTP endpoint | INTEGRATION | ingesting attributes and reading the namespace schema returns the inferred paths and types; an unknown namespace returns 404 | server `ingested_attributes_are_exposed_as_a_path_schema` |
| `path_index::PathIndex` encode/decode | PROPERTY | generated indexes round-trip exactly; arbitrary bytes never panic the decoder; document-to-trace mapping survives the round trip | `tests/prop_path_index.rs`, `path_index.rs` tests |
| `path_index::PathStats::may_match` / `SegmentStats::path_may_match` | PROPERTY + INTEGRATION | interval pruning is sound: a pruned value has no matching document; a missing path prunes only a complete index; truncation and old segments fall back to the pack | `tests/prop_path_index.rs`, `segment.rs` tests |
| compactor path index | INTEGRATION | compaction writes `.paths`, `.pathdir`, manifest bounds, and matching documents; the file decodes back to the same index; only declared `full_text_search` paths enter the segment text index | `compactor.rs` `ten_k_span_segment...`, `declared_text_paths_limit_the_segment_text_index` |
| query path-index read | INTEGRATION | a published segment's path index reads and maps a matching document to its trace; a single-path predicate is answered from a range read and absent/composite filters report the expected lookup state | `query::path_index` tests |
| `query::PathFilter` validation and scopes | PROPERTY + INTEGRATION | span/root/any/all/trace semantics, in and contains operators, invalid paths and values, segment-bound pruning, index candidates, and fallback for root/all/trace/negation | `path_filter.rs` tests |
| path-filtered search | INTEGRATION | the same filter returns the same trace from hot and compacted sources; invalid filters fail before reading | `search.rs` tests |
| path-filtered span aggregation | INTEGRATION | hot spans are included without a filter; a path filter returns only spans of matching traces from hot and compacted sources; indexed single-span predicates read matching rows from segment `.columns` without trace-pack payload reads or unrelated segment column reads, including multi-segment and hot+cold layered traces with newest-copy matching; scope/text filters keep the exact pack fallback and dedupe, deletion, and pruning stay exact | `aggregate.rs` tests, `tests/filtered_aggregate_columns.rs` |
| layered search without trace packs | INTEGRATION + DIFFERENTIAL | after deleting every segment's trace pack, layered corpus searches over status, model, tag, span type, root prefix, time, latency/cost, score, text index, and path-indexed filters match the reference oracle; fixed-seed full-read and needed-read engines also agree in hot, compacted, mixed and recompacted states | `tests/trace_search.rs::layered_searches_do_not_read_trace_packs`, `search/differential.rs` |
| path text predicate | INTEGRATION | token matching across a path matches the expected trace; a single-token attributes predicate uses the segment JSON index and other shapes fall back to the exact span set | `path_filter.rs` test, `text_indexer.rs` JSON path test, `search.rs` path-text test |
| path projection | INTEGRATION | `include_paths` returns deduplicated span values and derived trace values on the summary | `search.rs` projection test |
| path declaration | INTEGRATION | `PUT .../schema` stores a declaration, a declared type survives observation as a conflict, and an invalid root is rejected | `path_schema_catalog.rs` tests, server e2e |
| declared trace rollups | INTEGRATION | a `trace.*` rollup over a span source is computed in the trace view, filters by its value, and projects through `include_paths` | `path_filter.rs` rollup test |
| materialized path aggregation | INTEGRATION | a declared `attributes.*` path with `materialize` is written into the segment columns, can be grouped by, and can carry a dotted metric alias in span aggregation | `aggregate.rs` materialized test |
| background compaction | INTEGRATION | manual and background compaction share one process-local gate | `AppState::compact_once`, server compaction tests |
| manifest fencing | INTEGRATION | the first publish sets generation 1 and records the owner; a stale generation is rejected and the newer watermark remains | `manifest_writer.rs` tests |
| bearer authentication | INTEGRATION | with `TRACELAKE_API_TOKEN` set, a request without the bearer token gets 401 and the matching token reaches the handler | server `bearer_token_is_required_when_configured` |
| tenant authorization | INTEGRATION | tenant tokens reach only their own path and body tenant; read tokens cannot write; tenant tokens cannot compact across tenants; admin tokens reach every tenant | server `tenant_tokens_are_scoped_to_their_tenant_and_role`, `tenant_tokens_cannot_write_another_tenants_body`, `an_admin_token_reaches_every_tenant` |
| read-only hot handle | INTEGRATION | a reader opens the hot store, reads flushed spans, and rejects a write with `ReadOnly` | `db.rs` read-only test |
| bounded compaction | INTEGRATION | segments split at trace boundaries, one pass publishes at most the configured segment count, and later passes compact the remaining hot keys without a per-chunk watermark | `compactor.rs` bounded test |
| tombstone lifecycle | INTEGRATION | after the deleted segment is rewritten and no hot copy remains, the manifest tombstone is removed and the segment is dropped | `compactor.rs` tombstone test |
| compaction lifecycle state machine | INTEGRATION (DST) | every legal phase path, illegal transition, duplicate idempotence, crash resume, and bounds; deterministic simulator over 256 seeds with retry/backoff, stale manifest publish, and hot-delete-before-publish faults checks safety, liveness, and trace-hash determinism; run `cargo run -p tracelake-compact --example lifecycle_sim -- --seed 42 --ticks-max 160` | `lifecycle.rs` tests, `tests/lifecycle_dst.rs` |
| `record_pack::encode/decode_record_pack` | KANI HARNESS (decoder totality, opt-in heavy tier) + PROPERTY (round-trip, projection, evolution) | any single ASCII corruption with the checksum restamped either errors or walks the directory without panicking; exact round-trip and projection on random schemas and records; an older pack reads under a schema that adds a field; a type change converts when the value allows it and errors otherwise; arbitrary bytes never panic the reader. The Kani harness is gated behind `--features heavy-proofs` and is proof evidence only when its run completes successfully | `record_pack.rs::verify`, `tests/prop_record_pack.rs` |
| `query::record_matches` | PROPERTY | `and` and `or` follow their laws; `ge` equals `eq` or `gt`; `le` equals `eq` or `lt`; absent and null fields never match a comparison | `src/record_query/verification.rs` |
| `query::record_stats_may_match` | PROPERTY | prune soundness: if a segment is pruned, no record it held satisfies the filter | same |
| `schema::TableSchema::evolve` / `type_changes` / `normalize` / `fill_defaults` / `same_shape` | PROPERTY | adding an optional field evolves, adding a required field only with a default, a type change is reported for migration, coercion covers the supported matrix, defaults fill absent and null values only | `tests/prop_schema.rs`, `schema.rs` tests |
| `query::RecordQuery::validate` | INTEGRATION | undeclared fields, wrong-typed filter values, and undeclared projections fail before any segment read | `record_query/tests.rs` |
| record equality filters | INTEGRATION | boolean and JSON fields match equality even though they have no ordering comparison | `record_query::tests::equality_filters_match_bool_and_json_fields` |
| schema-tour example | END-TO-END | two span path schemas and two record table schemas ingest, compact, and answer hot and cold queries with corpus-derived oracles; the run writes a per-schema benchmark scorecard | `cargo run --release -p schema-tour` |
| `compact::build_record_stats` | INTEGRATION | exact i64, f64, and string bounds, distinct tracking with its cap, null and absent values leave a field unbounded | `record_stats_writer.rs` tests |
| `compact::schema_store` | INTEGRATION | identical re-registration is a no-op, a compatible shape becomes the next version, a type change is accepted and migrated, a bare required field is refused, a stored shape is re-validated on load, isolation by tenant, namespace, and table | `schema_store.rs` tests |
| type-change migration | INTEGRATION | a table written with text scores migrates to `f64`; the segment is rewritten, old rows read as numbers, a filter and average over the migrated column are correct, text search on spans still works, and an unconvertible value returns 400 without changing the schema or data | server `a_type_change_migrates_existing_rows`, `a_type_change_that_cannot_convert_leaves_the_schema_unchanged` |
| `compact::text_indexer` + `query::search_traces(text_query)` | INTEGRATION | prompts, outputs, nested JSON, and errors are searchable after compaction; hot spans are searchable before it; text combines with structural filters; corrupted containers are rejected; oversized fields clip; a repeated hot search reuses the base index and a new span builds a delta | `text_indexer.rs`, `search.rs` tests (`repeated_text_searches_reuse_the_hot_index`), server e2e |
| `schema::FieldType::tag` / `from_tag` | PROVEN | every tag the pack writes maps back to its type; every other byte is rejected | `schema.rs::verify` (Kani) |
| `query::allows` (prune bounds) | PROVEN + PROPERTY | a pruned `ge`, `le`, or `eq` bound proves no value in the segment can satisfy it; a value inside the range is never pruned | `record_query.rs::verify` (Kani), `record_query/verification.rs` |
| `compact::column_writer` | INTEGRATION | record and span columns round-trip through Parquet; missing values become nulls; JSON fields stay out of columns | `column_writer.rs` tests |
| server read limits | INTEGRATION | a fast request succeeds, a slow request times out, the cap rejects the next request until one finishes, caps and rates are per tenant, an over-limit HTTP read or aggregate returns 429, an over-rate ingest batch is rejected, and aggregate and record limits above 1000 return 400 | `limits.rs` tests, server `over_limit_queries_are_rejected_with_429`, `the_ingest_rate_cap_rejects_the_next_batch`, `aggregate_and_record_limits_are_capped` |
| health probes | INTEGRATION | `/health` answers 200 once the hot store loads, reports the package version and read-only flag, `/health/live` answers 200, both bypass a configured bearer token, and only the exact probe paths are public | `health_handler.rs`, server `health_reports_ready_after_the_hot_store_loads_and_bypasses_auth`, `health_probes_are_public_and_only_their_exact_paths` |
| error responses | INTEGRATION | table internal errors are redacted, and record aggregation with a path filter returns 400 instead of 500 | `table_handler.rs` test `table_internal_errors_are_redacted_and_aggregate_validation_is_400`, server `record_aggregate_rejects_a_filter_as_bad_request` |
| benchmark oracles | BENCHMARK | every search's result count must equal a corpus-derived oracle capped by the query limit; the aggregate must return the exact group count; each run writes a scorecard with dataset, store, commit, units, and competitor references | `tracelake-bench` smoke, scaled D1, and `--store env` runs |
| compaction segment rewrite | INTEGRATION | a segment whose bloom names a tombstoned id is rewritten without it, an emptied segment is removed, old files are deleted, and fetch, search, record query, and aggregate results stay correct; the test asserts a smaller segment and an absent trace in the new pack | server `deletes_are_visible_in_every_read_path_after_compaction` |
| delete tombstones and retention | INTEGRATION | a deleted trace and record are absent from fetch, structural search, text search, record query, and both aggregate endpoints after compaction; retention removes traces before a cutoff and keeps newer ones | server `deletes_are_visible_in_every_read_path_after_compaction`, `retention_deletes_traces_before_a_cutoff` |
| one-command TLS self-host | INTEGRATION | `deploy/selfhost.sh` generates a mode-600 env file, starts TraceLake + Caddy, exports Caddy's local root cert, serves `/health` over HTTPS with `curl --cacert`, rejects unauthenticated API access with 401, and accepts the generated bearer token with 200 | `deploy/selfhost.sh` localhost smoke |
| OpenAPI contract and TypeScript SDK | INTEGRATION | `GET /openapi.json` is public, parses as OpenAPI 3.1, and lists the API paths; the `@hey-api/openapi-ts` output is regenerated, typechecks, passes mock-transport tests, and a live Node smoke ingests, fetches, searches, and aggregates through `createTraceLakeClient` against a real server | server `openapi_document_is_public_and_lists_the_api_paths`, `clients/typescript/tests/client.test.ts`, live smoke |
| `compact` watermark and hot-key deletion | INTEGRATION | span and record compaction clear any legacy watermark and compact every hot key, including keys that sort below a legacy watermark; published segments are recovered through `hot_deletes_pending`; hot record deletion is value-aware and serialized with writes; a crash after publish neither duplicates a record nor loses a newer record; a second compaction with no new data writes no segment and deletes nothing, and query and aggregate results hold each record once | `compactor.rs`, `record_compactor.rs`, `tests/trace_search.rs` pack-free status/model test, server `repeat_compaction_writes_nothing_and_does_not_duplicate_results` |
| late span below a legacy watermark | INTEGRATION | a manifest with a legacy watermark above live hot keys still compacts a smaller trace id and a late span of an already compacted trace, leaves nothing hot, clears the watermark, and publishes the new segment | `compactor.rs` `a_span_that_sorts_below_the_old_watermark_is_compacted` |
| operational metrics | INTEGRATION | `/metrics` serves Prometheus text with the expected content type and metric families, is public with auth disabled or configured, and only its exact path is public; ingest, query, and compaction success and failure counters increment; series cardinality stays fixed and no tenant, namespace, trace, or span identifier appears in labels | server `metrics_endpoint_serves_prometheus_text_and_is_public`, `metrics_count_ingest_query_compaction_and_failures`, `metrics_count_a_failed_background_compaction`, `metrics_series_stay_bounded_and_exclude_tenant_identifiers` |
| `query::aggregate_records` / `aggregate_spans` | INTEGRATION | grouped count, avg, sum, and p95 over one and many column files; segments written under an older schema contribute nulls; unknown fields are rejected | `aggregate.rs` tests, server e2e |
| `query::query_records` / `get_record` | INTEGRATION | hot and cold merge with hot winning, stats prune proven by deleting the pruned pack, bloom-negative lookup, projection and limit, server e2e for custom tables and eval logs | `record_query/tests.rs`, server tests |
| `get_trace` / `search_traces` / server | INTEGRATION | hot/cold merge, bloom skip proof, stats prune proof, e2e HTTP | `trace_fetch.rs`, `search.rs`, server tests |

## 4. How to run

```bash
cargo test --workspace                     # everything incl. proptest suites (seconds)
cargo kani -p tracelake-core               # default tier, core (seconds to minutes)
cargo kani -p tracelake-query              # default tier, prune laws
cargo kani -p tracelake-core --features heavy-proofs   # opt-in heavy tier: timestamp codec, pack corruption
cargo kani -p tracelake-query --features heavy-proofs  # opt-in heavy tier: merge L3/L4
cargo kani -p tracelake-core --harness field_type_tags_round_trip
cargo kani -p tracelake-query --harness ge_prune_means_the_segment_max_is_below_the_bound
cargo clippy --workspace --all-targets -- -D warnings
```

The default tier (13 harnesses today) completes in about thirty seconds and is
what the CI Kani job runs. The heavy tier is opt-in because a single harness
exceeds GitHub's six-hour job limit on a hosted x86_64 runner.

CI runs the same: check job on every PR; a Kani job when
`tracelake-core/**` or `tracelake-query/**` changes; Miri (nightly,
non-blocking) on `tracelake-core`.

## 5. Agent / contributor protocol (mandatory)

1. **Changing a pure function in `tracelake-core` or the pure helpers in
   `tracelake-query`** (`merge.rs`, `stats_may_overlap`, `span_matches`,
   `summarize_trace`, `group_spans`): run `cargo test --workspace` AND the
   relevant `cargo kani -p …` before committing. If you cannot run Kani,
   say so in the commit message — do not claim PROVEN tier.
2. **New pure function in those modules**: add a proptest property and, where
   Kani can reach it, a `#[cfg(kani)]` harness in the same file. Update the
   manifest in §3.
3. **Bug fix in verified code**: first add the failing property (proptest or
   Kani assertion) that reproduces the bug, then fix, then commit both
   together. The proptest seed file this generates must be committed.
4. **Reading failures**:
   - proptest prints a shrunk counterexample and writes a seed to
     `*.proptest-regressions`; rerun with `PROPTEST_SEED=<seed>` to
     reproduce deterministically.
   - Kani failures show a trace to the violating input; "unwinding
     assertion" means raise `#[kani::unwind(N)]` or restructure the loop —
     never delete the property to make it pass.
5. **Never widen a margin, bound, or assume to make verification pass**
   without a written justification in the harness comment.
6. Keep harness strings fixed and small; symbolic `String`s explode solver
   time. Symbolic numerics with `kani::assume` bounds are the pattern (see
   `key.rs::verify`).

## 6. Known verification debts

- `stats_may_overlap` Kani proof pending an i64-nanosecond core extraction
  (chrono boundary) — PROPERTY tier until then.
- Solver-cost reality: harnesses over `format!`/std-parse/serde_json/OS-seeded
  hashing are restructured to verification cores (pure byte/int functions) —
  this is deliberate, not a coverage cut. Four harness groups exceed the PR CI
  solver budget and sit behind `--features heavy-proofs`: timestamp round-trip
  and ordering, merge L3/L4, trace-pack corruption, and record-pack corruption.
  Measurements from the v0.1.0 audit (Apple Silicon, 8 GiB, Kani 0.68, CBMC
  6.11): the timestamp ordering harness ran six hours on the x86_64 GitHub
  runner before the job limit cancelled it; a parse-based round-trip variant
  exhausts memory (CBMC status 15) after about three minutes; a single merge L3
  harness exceeded thirty minutes after the query build; and the pack corruption
  harnesses were still in symbolic execution after seven minutes even with the
  CRC stubbed out, because std's UTF-8 validation runs over symbolic-length id
  slices. They are recorded as KANI HARNESS, not PROVEN, until a run completes.
- Fuzzing with `cargo-fuzz` targets over the three parsers is planned. Miri
  already runs in CI on `tracelake-core` as a non-blocking nightly job; it is
  insurance because the codebase has no `unsafe` today.
- `summarize_trace` deserves direct PROPERTY-tier coverage once search
  summaries stabilize.
- The path grammar, JSON extraction, namespace path schema, and path-index
  decoder are PROPERTY and INTEGRATION tier. Kani is not wired for symbolic
  `String`, `serde_json::Value`, or the byte-slice reader; `merge_types` is finite
  but recursive and can gain a harness later.
- Path text is indexed for single-token `attributes.*` predicates; other shapes
  scan. A namespace without a path schema indexes every attribute, while a
  namespace with one indexes only paths declared `full_text_search: true`;
  the segment's `text_paths` records the choice. Record aggregation
  includes hot records and rejects path filters; hot and compacted duplicates
  are deduplicated by primary key with the hot row winning. Manifest
  publication is generation-fenced on stores with conditional PUT; local
  filesystems fall back to an unconditional PUT, so one writer per local
  directory remains the supported topology. Tombstone collection assumes a
  deleted trace or record id is not reused.
- The hot text index is cached with bounded deltas; the benchmark measures the
  compacted text index, not hot-index build time.
- Indexed single-span `attributes.*` predicates in path-filtered span
  aggregation read projected candidate rows from segment `.columns` and the hot
  Parquet batch across hot-only, cold single/multi-segment, and hot+cold layouts.
  Unsupported scopes and operators, and legacy segments without a summary or
  path index, hydrate matching traces from packs and build a temporary batch.
  The small-benchmark comparison remains dominated by in-memory DataFusion
  setup; it does not establish the cost of every current layout.
- The span and record Kani harnesses are the only decoder proofs; the
  DataFusion SQL generation and Parquet writing are INTEGRATION tier.
- The record pack Kani harness (`record_pack.rs::verify`) exists, is gated
  behind `--features heavy-proofs`, and is not part of the PR `kani`
  workflow. A local run exceeded 30 minutes on Apple Silicon, so the decoder
  stays PROPERTY tier until a run completes.
- Record-query pruning is sound while the hot store keeps the newest copy of
  every record. If SlateDB starts dropping compacted hot data, a pruned
  segment could return a stale version. See
  [adr-custom-schemas.md](research/adr-custom-schemas.md).
