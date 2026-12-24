# TraceLake goal

Make TraceLake the deployed storage and query backend for Evaris agent traces
and Inspect eval results, with remaining correctness gaps closed and measured
performance work tracked instead of guessed.

This is the living goal page. Update the status and progress log as work lands.

## Definition of done

- A release container runs at the chosen endpoint behind TLS, with a bearer
  token, persistent storage, health probes, backup and restore steps, and an
  upgrade path that has been exercised.
- The Evaris connector loads extracted runs and zstd-compressed `.eval`
  archives against that endpoint. The Traces and Tables views show the imported
  samples, and table queries and aggregates match the source logs.
- Release checks pass on the release commit: format, clippy, tests, Kani,
  audit, schema tour, and container smoke test.
- Benchmark scorecards are recorded with commit, hardware, dataset shape,
  store, cache state, and oracle result. Each accepted optimization has a
  before and after measurement.
- Known limits are listed in [release.md](release.md), and anything deliberately
  excluded is named here instead of left implicit.

## Status

### 1. Evaris rough edges: done

| Item | Where | Evidence |
|---|---|---|
| Zero-sample eval logs return 200 with `written: 0` | `tracelake-ingest/src/db.rs`, server tests | `339a61a`; empty log test |
| Eval rows keyed by `{eval_id}:{id}@{epoch}` with `sample_label` | `tracelake-ingest/src/inspect_ai.rs` | `339a61a`; two-run collision test |
| `.eval` archives read directly, including zstd zip entries | `examples/evaris-evals/ingest.py` | `339a61a`; fixture archive parsed and loaded |
| Derived trace ids include the eval id; importer honors tenant and token | `examples/evaris-evals/ingest.py` | `339a61a`, `645d704`, `fc7280d` |
| Table list API and viewer tab for typed tables and eval samples | `tracelake-server/src/table_handler.rs`, `tracelake-ui/src/pages/TablesPage.tsx` | `339a61a`, `db00d5a`; Playwright row/detail/trace-link check |

### 2. Deployment: local path done, public target open

Done in `fc7280d` and `db00d5a`:

- Multi-stage `Dockerfile`, `compose.yaml`, `.dockerignore`, and release image
  workflow.
- `/health` readiness and `/health/live` liveness probes that bypass auth.
- Graceful SIGTERM and Ctrl-C shutdown that drains requests and closes the hot
  store.
- Hard result limit cap, redacted internal errors, and a 400 for record
  aggregate path filters.
- Deployment guide with Compose, Caddy TLS example, S3/GCS settings, and
  Evaris archive loading.
- Local container `tracelake-local` is healthy on `127.0.0.1:8080` with bearer
  auth and a persistent volume.

Still open: choose the public host and domain, publish the image, provision
storage and secrets, run the backup and restore drill, load Evaris data into
that instance, and record the endpoint and operator steps.

### 3. Remaining feature gaps

| Priority | Gap | Done when |
|---|---|---|
| P0 | Public deployment and backup/restore drill | Health, auth, TLS, ingest, query, UI, restart, restore, and upgrade are demonstrated against the chosen host |
| P0 | Release checks and first tag | CI checks, Kani, audit, smoke benchmark, D1 subset, schema tour, and container smoke all recorded on the tag commit |
| P1 | GCS is configuration-tested only | One live GCS bucket passes ingest, compact, fetch, search, and delete smoke tests |
| Out of scope | Vector search, SQL, multi-region replication, built-in TLS, its own encryption at rest | Revisit only when a concrete consumer needs it |

### 4. Release gaps closed: done

- **Record compaction late keys and crash recovery.** Record compaction now
  keeps no watermark, records published segments in `hot_deletes_pending`,
  deletes a hot record only while it still equals the published record, and
  clears legacy watermarks. Tests cover late keys, crash after publish without
  duplication, and crash between publish and delete keeping a newer record.
- **Payload preview.** Search results already included bounded root
  `input_preview`/`output_preview` fields (512 bytes with truncation flags);
  `docs/api.md` now documents the current search request/response shape and the
  full-payload endpoint.
- **Structural search columns path.** Segment and hot summary tables answer
  structural searches without reading trace packs, including for traces split
  across several segments or hot and compacted layers. The regression suite
  deletes trace packs and still answers structural, text-index, and supported
  path-index filters. Unsupported custom filters and declared rollups retain
  the exact pack fallback.
- **Filtered span aggregation fast path.** Indexed single-span `attributes.*`
  predicates read segment `.columns` and hot Parquet across hot-only,
  single-segment, multi-segment, and hot+cold layouts. Unsupported predicates
  and legacy segments without the needed summary or path index keep the exact
  pack fallback.
- **Client SDKs and contract.** `openapi/tracelake.openapi.json` is the OpenAPI
  3.1 contract served at public `GET /openapi.json`. `clients/typescript` is
  generated from it with `@hey-api/openapi-ts` and wraps it with
  `createTraceLakeClient`; `clients/python` is a dependency-free Python client.
  Both have mock-transport tests for auth, JSON bodies, URL encoding, errors,
  pagination, records, evals, and metrics.
- **TLS and encryption at rest** are one-command self-hostable: `deploy/selfhost.sh`
  starts Caddy + TraceLake with automatic HTTPS (ACME for a public domain or
  local CA for localhost), and Compose supports encrypted paths via
  `TRACELAKE_DATA_PATH` plus S3 SSE/KMS environment forwarding.

### 5. Operational metrics and span late keys: done

- Operational metrics live in `tracelake-server/src/metrics.rs` and are served
  at public `GET /metrics` in Prometheus text format with fixed-label, bounded
  counters: request counts and duration sums by operation and outcome, spans
  written by ingest and OTLP, and manual and background compaction passes,
  duration, spans, segments, and failures. No tenant, namespace, trace, or span
  identifier is used as a label. Object-store request and byte counters are not
  covered yet and the reason is documented in `docs/api.md` and
  `docs/release.md`.
- Span and record compaction compact every hot key without a watermark and
  clear any legacy manifest watermark; regression tests cover span and record
  late keys plus crash recovery of pending hot deletes.
- Tests cover the endpoint shape and content type, public auth behavior,
  ingest/query/compaction counters, failure counters, and fixed cardinality
  without identifier labels.

### 6. Performance backlog

Every item starts with a recorded baseline and a named metric. Use the harness
and reporting rules in [benchmarks.md](benchmarks.md).

| Priority | Workload | Current limit to attack | Target or acceptance |
|---|---|---|---|
| P0 | Baseline on release head | Current recorded runs predate the recent commits and use memory stores | Record smoke, D1 subset, schema tour, and local-store smoke with commit and hardware |
| P0 | Cold object-store reads | S3/MinIO and live GCS runs have no measured latency or operation counts | Run the harness against MinIO and record cold fetch/search latency and GET counts |
| P1 | Structural search over compacted traces | Unsupported custom path filters and declared rollups still decode stored values or spans | Reduce fallback pack bytes and record before/after on a disclosed corpus |
| P1 | Text search | Opened segment indexes are process-cached on the HTTP path; cache hit rate and memory cost are not measured | Measure search latency and cache memory; keep the legacy per-query unpack path distinct in reports |
| P1 | Filtered span aggregation | Indexed single-span predicates use `.columns` across hot-only, cold, multi-segment, and hot+cold layouts; other filters use packs | Keep the oracle correct and measure the column fast path and fallback separately |
| P2 | Hot path filters | Scans hot spans directly with no hot path index | Measure at realistic hot sizes; add an index only if the measured cost blocks the target |
| P2 | Record queries | JSON decode and allocation dominate wide row scans | Improve projection/typed decode and record before/after without changing query semantics |
| P2 | Compaction throughput and lag | Single-threaded passes and fixed interval; sustained lag is not measured | Measure sustained ingest plus compaction lag and document the operating envelope |

## Operating loop

1. Pick the top unchecked item from the status tables and rewrite it as a
   verifiable statement.
2. For bugs: reproduce on the real surface first, add or keep a failing test,
   fix the root cause, and rerun the reproduction.
3. For features: name the data shape and boundary, keep the change small, and
   verify with unit, integration, and real-surface checks.
4. For performance: record the baseline scorecard, change one thing, rerun with
   the oracle passing, and write the result into [benchmarks.md](benchmarks.md).
5. For deployment: run the health, smoke ingest, query, restart, and restore
   checks on the actual target before calling it done.
6. Update this page, rebuild the docs site with `python3 site/build.py`, and
   commit each verified unit with its evidence.

## Progress log

### 2026-12-24

- Added one-command TLS self-hosting in `deploy/selfhost.sh` + `compose.tls.yaml`:
  generated API token, Caddy automatic HTTPS or local CA, HSTS/security headers,
  health wait, and local root-certificate export. Compose now supports an
  encrypted host path via `TRACELAKE_DATA_PATH` and forwards S3 SSE/KMS envs.
- Extended indexed path-filtered span aggregation to multi-segment and hot+cold
  layered traces using path-index span documents + summary span ids and segment
  columns, with a pack fallback only for unsupported predicates/legacy segments.
- Verified layered search without trace packs across structural, text-index,
  and path-indexed filters.

### 2026-12-23

- Closed the record-compaction late-key gap: `collect_record_groups` no longer
  filters by the table watermark; published segments are recovered through
  `hot_deletes_pending`; hot record deletion is value-aware and serialized with
  record writes so a newer record survives; legacy watermarks are cleared.
- Extended indexed path-filtered span aggregation to hot-only namespaces.
- Added a trace-search test proving status/model filters work after trace packs
  are deleted, and updated the Python SDK (`clients/python`), API docs, release
  limits, architecture, internals, storage, and durability docs to reflect the
  current implementation.
- Added the OpenAPI 3.1 contract (`openapi/tracelake.openapi.json`) served at
  `GET /openapi.json`, generated the TypeScript SDK in `clients/typescript`
  with `@hey-api/openapi-ts`, added an npm trusted-publishing workflow, and
  updated the API documentation to match the current search response shape and
  previews.

### 2026-12-20

- The 2026-12-20 filtered-aggregation fast path landed in `30ec3a6` for indexed
  single-span path filters over cold single-segment traces, with the exact
  hydration fallback retained elsewhere. Subsequent entries record hot-only and
  layered coverage. The original smoke median was 6.84 ms to 5.97 ms and D1 was
  6.53 ms to 6.36 ms on three alternating runs (oracle passed; see
  [benchmarks.md](benchmarks.md)). Tests cover payload-free reads, unrelated
  and pruned segments, dedupe, deletion, fallback behavior, and exact span/cost
  benchmark oracles.

### 2026-12-19

- Evaris rough edges landed in `339a61a`, `645d704`, and `db00d5a`: empty eval
  logs, run-scoped sample keys, direct zstd `.eval` parsing, tenant-safe
  importer, table list API, and the Tables viewer with eval row details.
- Deployment groundwork landed in `fc7280d`: container build, Compose, release
  workflow, health probes, graceful shutdown, result cap, error redaction, and
  the deployment guide. Local container smoke is healthy.
- Verification: UI typecheck and 271 Vitest tests pass; Evaris fixtures and a
  direct zstd `.eval` archive load through the importer; Playwright verified
  Tables rows, row JSON details, trace links, tab navigation, and the empty
  table state with no console errors.
- Operational metrics landed in `tracelake-server/src/metrics.rs`: public
  `/metrics` Prometheus exposition with fixed-label request, ingest, and
  compaction counters and duration sums, integrated with server routing and
  background/manual compaction, with endpoint, counter, failure, and
  cardinality tests.
- Span late-key docs match the current compactor: every hot span is compacted
  and a legacy manifest watermark is ignored and cleared. Record compaction
  received the same behavior on 2026-12-23; both span and record paths now
  compact every hot key and clear legacy watermarks. The existing regression
  test `a_span_that_sorts_below_the_old_watermark_is_compacted` passes.
- Production-readiness verification on `verify/production-readiness` (base
  `18bb21a`), recorded in `docs/verification-run-2026-12-19.md`:
  `cargo fmt --check`, clippy, 941 workspace tests (5 ignored), `cargo audit`
  after moving `serde_json` to 1.0.157 and `url` to 2.5.9, localized Kani
  harnesses (7 core + 4 query prune), schema tour, smoke and scaled D1 subset
  benchmark scorecards with matching oracles, docs site (28 pages), chaos
  selftest 8/8, failpoints 4/4, and random 3/3 all passed. Fixed the chaos
  aggregate request limit to stay within the server's 1000-row cap and
  serialized the heavy chaos server integration tests. Container
  `tracelake:verify` built and passed health, ingest, fetch, and
  `docker stop -t 30` smoke with exit 0. Live GCS, public deployment, the full
  ~1,220-run chaos acceptance set, and heavy Kani harnesses remain unverified.

## Next up

1. Choose the public deployment target, publish the image, and satisfy the
   deployment definition of done on that host.
2. Run the full release checklist and tag `v0.1.0` with scorecards attached.
3. Record a fresh baseline on current `main` for benchmark and perf work.
4. Run the live GCS smoke test.
