# Release

TraceLake is at version 0.1.0, tagged `v0.1.0`. No crate is published. A
container image can be built locally from the root `Dockerfile`, and
`.github/workflows/release.yml` publishes a multi-platform image
(`linux/amd64`, `linux/arm64`) to `ghcr.io/<owner>/<repo>` on `v*` tags. This
document states what that means, what a release must prove, and what an
operator must know before running it.

## Current state

| Item | State |
|---|---|
| Version | `0.1.0` in every workspace crate |
| Stage | Alpha |
| Tag | `v0.1.0` |
| Branch | `main` |
| Artifact | `tracelake-server` binary and OCI image built from the root `Dockerfile` |
| Crates.io | Not published |
| Container | Root `Dockerfile`; multi-platform image published on `v*` tags by `release.yml` (`linux/amd64`, `linux/arm64`) |
| License | Apache-2.0 |

Both `cargo install --path tracelake-server` and `cargo install --path .` install
a runnable server; the root `tracelake` binary forwards to the same entry point
as `tracelake-server`. The quickest deployment is Docker Compose; see
[deploy.md](deploy.md):

```bash
docker compose up --build -d
```

## What works

| Capability | How to use it |
|---|---|
| Ingest spans | `POST /v1/spans`, or `TraceLakeDb::put_spans` |
| Fetch a full trace | `GET /v1/traces/{tenant}/{ns}/{trace}` |
| Structural search | `POST /v1/traces/search` with time, status, and model |
| Full-text search | `text_query` over name, input, output, and error |
| Custom path filters | `filter` with `span`, `root`, `any`, `all`, and `trace` scopes |
| Trace rollups | Declare a `trace.*` path with a `rollup` |
| Materialized paths | Declare `materialize: true`, then aggregate on the path |
| Aggregate spans | `POST /v1/spans/aggregate` |
| Typed tables | Register a schema, write records, query and aggregate |
| Schema evolution | Add, drop, and change field types with migration |
| inspect-ai evals | `POST /v1/evals` |
| Evaris eval archives | `examples/evaris-evals/ingest.py` reads extracted logs and zstd-compressed `.eval` archives |
| Delete and retention | Trace and record tombstones, cutoff retention over hot and compacted traces |
| Compaction | Span and record compaction leave no watermark; late keys are compacted on the next pass, and pending hot deletes recover after a crash |
| Search and previews | Search results include bounded input/output previews with truncation flags; full payloads are fetched per span |
| Client SDKs | TypeScript SDK generated from `openapi/tracelake.openapi.json` in `clients/typescript`; dependency-free Python client in `clients/python` |
| OpenAPI contract | OpenAPI 3.1 document at `openapi/tracelake.openapi.json`, served publicly at `/openapi.json` |
| Background compaction | `TRACELAKE_COMPACT_INTERVAL_MS`, plus `POST /v1/compact` |
| Read-only serving | `TRACELAKE_READ_ONLY=1` |
| OTLP ingest | `POST /otlp/v1/traces`, protobuf or JSON |
| Object storage | Local, S3, and GCS through `object_store` |
| Auth | Optional admin token and tenant-scoped read or write tokens |
| Limits | Request size, query timeout, per-tenant concurrency and rate, result limit cap |
| Operations | `/health` and `/health/live` probes, `/metrics` Prometheus endpoint, graceful SIGTERM/Ctrl-C shutdown, Docker image |
| Self-host TLS and encryption | `./deploy/selfhost.sh <domain>` starts Caddy + TraceLake with automatic HTTPS, generated token, HSTS, and security headers; encrypted host paths or S3 SSE/KMS/GCS CMEK cover encryption at rest |

## What is not ready

These are known gaps, not hidden risks:

- **GCS is configuration-tested only.** S3 was exercised against an
  S3-compatible emulator. A live GCS run is still required if GCS is the
  production store.
- **Structural search uses summaries for ordinary filters; some custom filters
  still decode packs.** Status, model, time, tag, score, and text filters on
  single-layer and layered traces are answered from summary tables, layer
  indexes, and text indexes without trace packs. A custom `attributes.*`
  predicate the path index cannot answer (e.g. `contains_any`, `contains_all`,
  or text on an unindexed path, or a truncated legacy index), a declared
  `trace.*` rollup, or a legacy segment without a summary still decodes the
  needed path values or spans from its pack.
- **Filtered span aggregation uses columns across layers; unsupported filters
  use packs.** Indexed single-span `attributes.*` predicates (`exists`, `eq`,
  `ne`, ordering, `in`) read matching rows from segment `.columns` and hot
  Parquet across any number of segments and hot+cold layers, using the path
  index and summary span ids to keep the newest visible copy. Predicates or
  scopes that need span attributes (`root`, `all`, `trace`, `contains`,
  `contains_any`, `contains_all`, `text`), and legacy segments lacking a
  summary or path index, still hydrate matching traces from packs. Both paths
  return exact results.
- **Chaos acceptance is not complete.** The recorded random runs and named
  failpoints exercise crash recovery, but the full approximately 1,220-run
  acceptance set in [chaos.md](chaos.md) has not been recorded on a release
  commit.
- **No SDKs beyond Python and TypeScript.** The TypeScript SDK is generated
  from the OpenAPI contract and the Python client covers spans, OTLP, search,
  aggregates, path schemas, tables, records, evals, retention, and compaction.
  Other clients use the JSON API (`openapi/tracelake.openapi.json`) or
  OTLP/HTTP.
- **No threads, vector search, SQL, or multi-region replication.**
- **TLS is terminated by Caddy, not the Rust listener.** Run
  `./deploy/selfhost.sh <domain>` for the bundled Caddy + TraceLake Compose
  stack with automatic HTTPS, or terminate TLS at a platform proxy, as in
  [deploy.md](deploy.md). Run one writer per data directory or bucket prefix
  and use read-only replicas beside it.
- **No encryption at rest of its own.** Use an encrypted local volume
  (`TRACELAKE_DATA_PATH` on LUKS/FileVault/encrypted cloud disk), S3 SSE
  (`AWS_SERVER_SIDE_ENCRYPTION` and optional KMS key), or GCS default/CMEK
  encryption. Compose forwards the S3 encryption settings; TraceLake does not
  manage key lifecycle or rotation. Provider credentials and any SSE-C customer
  key are supplied through the server environment.

## Versioning

The workspace uses semantic versioning with a pre-1.0 policy:

- A breaking HTTP or data-format change bumps the minor version.
- A compatible addition bumps the patch version.
- The crate versions move together. A partial release is not supported.

Data formats have their own versions:

| Format | Current | Readable older |
|---|---|---|
| Trace pack | v3 | v2 |
| Record pack | v1 | None |
| Summary table | v1 (`TLSUMM01`) | Absent file falls back to pack-built summaries |
| Path index | v1 | None |
| Manifest | 1 | Missing fields default |
| Parquet columns | Schema by name | Missing column reads as null |

Forward compatibility is not promised. An older binary can fail to read a
manifest that names a newer file kind. Pin one binary version to one data
directory, or test the upgrade on a copy first.

## Release checklist

Run from a clean checkout on the release commit.

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo kani -p tracelake-core -p tracelake-query   # default tier (13 harnesses, ~30 s)
# Opt-in heavy tier, exceeds a hosted CI job limit: add --features heavy-proofs
cargo audit
```

Record the test count from the release run in the dated verification report;
do not copy a number from an older run.

Then:

1. Run the smoke benchmark and a scaled D1 subset. Keep both scorecards.
2. Run `cargo run --release -p schema-tour` and keep its scorecard.
3. Build the docs site with `python3 site/build.py` and check the pages.
4. Build the container, start it with a volume, check `/health`, ingest and
   fetch a span, and stop it with `docker stop -t 30`.
5. Confirm the audit exceptions in `.cargo/audit.toml` are still accurate.
6. Confirm the working tree is clean and the commit is the one you intend to
   tag.
7. Tag `v0.1.0` and create the GitHub release with notes from `CHANGELOG.md`
   and the commit log. The `[0.1.0]` section records this readiness wave.
8. Attach the benchmark scorecards and the commit hash to the release notes.
9. Wait for `release.yml` to publish the image index and confirm both
   `linux/amd64` and `linux/arm64` manifests are listed in
   `docker buildx imagetools inspect ghcr.io/<owner>/<repo>:<tag>`.

CI runs the same core checks:

| Workflow | Runs |
|---|---|
| `ci.yml` | `cargo fmt --check`, `cargo clippy`, `cargo test --workspace` |
| `ci.yml` (Miri) | `cargo +nightly miri test -p tracelake-core`, non-blocking |
| `kani.yml` | `cargo kani -p tracelake-core -p tracelake-query` default tier on core or query changes |
| `audit.yml` | RustSec advisories on lockfile changes and weekly |
| `release.yml` | on `v*` tags: tag/version check, full `ci.yml`, and a native `linux/amd64` + `linux/arm64` image build pushed by digest then merged into one image index with provenance and SBOM |

## Deployment

The deployment guide in [deploy.md](deploy.md) covers Docker Compose, running
the container, auth and TLS, health probes, graceful shutdown, and loading
Evaris eval archives. The storage choices and operational rules follow.

### Local

```bash
TRACELAKE_DATA_DIR=/var/lib/tracelake cargo run --release -p tracelake-server
```

The server creates the directory and keeps the hot store under `hot/` and
segments under `segments/`. Back up the whole directory.

### S3

```bash
TRACELAKE_STORE=s3 \
TRACELAKE_BUCKET=tracelake \
TRACELAKE_REGION=us-east-1 \
cargo run --release -p tracelake-server
```

Credentials come from the `AWS_*` provider chain. The server does not read
access keys from its own settings. For MinIO or another S3-compatible store, set
`TRACELAKE_ENDPOINT`. Path-style addressing is used when an endpoint is set.

### GCS

```bash
TRACELAKE_STORE=gcs \
TRACELAKE_BUCKET=tracelake \
cargo run --release -p tracelake-server
```

Credentials come from the `GOOGLE_*` provider chain.

### Topology

- Run one writer per data directory or bucket prefix.
- Run any number of read-only servers with `TRACELAKE_READ_ONLY=1`. They see
  data the writer has flushed and segments the writer has published.
- Do not point two writers at one directory or bucket prefix.
- Run health probes against `/health` and `/health/live`.
- Put TLS and any network policy in front of the server, using
  [deploy.md](deploy.md) for a Caddy example.

### Backup and restore

The configured store is the source of truth. Back up the bucket prefix, or the
local data directory. A restore is a copy back to the same layout, then a
restart. There is no export or import command.

A hot-store backup is consistent only if the writer is stopped or the store is
flushed. A segment backup is consistent at any time because segments are
immutable after publication.

### Upgrade

1. Stop the writer.
2. Back up the hot store and the manifest files.
3. Start the new binary on a copy first if the release changes a data format.
4. Start the writer. Readers can follow.

A downgrade is not supported across a format change. Restore the backup.

### Health

`GET /health` is the readiness probe: 200 once the hot store has loaded, 503
while it is loading or after a load failure. `GET /health/live` is the liveness
probe: 200 while the process answers. Neither requires a token. The startup log
prints the address, store, limits, read-only flag, and compaction interval.
`SIGTERM` and Ctrl-C drain requests and close the hot store before exit.

## Security posture

The threat model assumes an attacker controls span payloads, table schemas,
record bodies, query filters, and eval logs. If the attacker can write to the
object store, they control segment bytes too, so every parser treats stored
bytes as hostile.

### Controls

| Control | State |
|---|---|
| Optional bearer auth | Admin token and tenant-scoped read or write tokens |
| Tenant isolation | Keys, paths, schemas, and query prefixes all include tenant and namespace |
| Request size | 32 MiB |
| Read timeout | 30 s, returns 504 |
| Per-tenant concurrency | 16, returns 429 |
| Optional rate cap | Reads and ingest per tenant |
| Error redaction | Every 500 returns `{"error":"internal error"}`; details go to stderr |
| Identifier validation | Rejects `/`, `\`, `.`, `..`, control characters, and overlong values |
| Text container paths | Relative normal components only; `..` and absolute names refused |
| Field names | Letters, digits, `_`, `.`, `-`, up to 128 bytes |
| TLS | Not built in. Terminate at a proxy. |
| Encryption at rest | Delegated to the object store or volume |
| Audit log | None |
| RBAC | None. Tenant tokens only. |

### Fixed findings

- Tenant, namespace, and table names were placed raw into object paths. A name
  such as `..` could escape a filesystem store root. Fixed by
  `validate_path_segment` at every boundary.
- A crafted `.text` object could make the reader write outside its temporary
  directory. Fixed by resolving every container name as relative normal
  components.
- Request bodies had no size limit. Fixed at 32 MiB.
- 500 responses on the trace and span query paths returned internal paths.
  Fixed on every ingest, table, and query path.
- Reads had no timeout or per-tenant cap. Fixed. Result limits are capped at
  1000.
- There was no delete, tombstone, or retention path. Fixed; retention covers
  hot and compacted traces.
- Field names reached Parquet column names and aggregation SQL. Fixed by the
  character-set rule.

### Dependency audit

`cargo audit` found 17 vulnerabilities at the alpha review. `cargo update`
moved 12 to patched versions. Five remain because no dependency in the current
graph accepts the fixed version:

| Advisory | Crate | Fixed in | Pinned by | Exposure |
|---|---|---|---|---|
| RUSTSEC-2026-0391 | zstd 0.13.3 | 0.14.3 | parquet 60, datafusion 55, foyer | Compression inside storage and analytics. TraceLake's own pack path uses zstd 0.14.3. |
| RUSTSEC-2026-0403, RUSTSEC-2026-0398 | zstd-safe 7.3.0 | 8.2.0 | follows zstd | Decompression of stored blocks |
| RUSTSEC-2026-0195, RUSTSEC-2026-0194 | quick-xml 0.38.4 | 0.41.0 | object_store AWS feature | Parsing S3 responses. Not on the local path. |

The exceptions are recorded in `.cargo/audit.toml`. The CI job still fails on a
new advisory. Remove an ignore when the graph accepts the fixed version.

On 2026-12-19, `cargo audit` reported four additional advisories: three in
serde_json 1.0.154 (RUSTSEC-2026-0649, RUSTSEC-2026-0650, RUSTSEC-2026-0659)
and one in url 2.5.8 (RUSTSEC-2026-0592). `Cargo.lock` now pins serde_json
1.0.157 and url 2.5.9; `cargo audit` passes with the five exceptions above and
25 non-failing warnings.

### Exposure requirements

- Bind to loopback or a private network unless a proxy handles auth and TLS.
- Set `TRACELAKE_API_TOKEN` or `TRACELAKE_TENANT_TOKENS` before exposing the
  port beyond a trusted network.
- Keep the data directory writable only by the service user.
- Treat the bucket as a trusted boundary. A writer to the bucket can change
  segment bytes, though CRCs, bounds checks, and container path checks make
  silent corruption unlikely.
- Do not store regulated data until an audit story exists.

## Operational metrics

`GET /metrics` answers in Prometheus text format without a bearer token, like
the health probes. Counters are process-local and reset on restart. Labels are
fixed enums and never include tenant, namespace, trace, or span identifiers.

- `tracelake_requests_total{operation,outcome}` counts requests for ingest,
  OTLP ingest, compaction requests, trace fetch, search, span payload, span
  aggregate, path schemas, table and record APIs, evals, deletes, retention, and
  namespace listing. Outcomes are `ok`, `client_error`, or `server_error`.
  Requests refused by auth are not counted.
- `tracelake_request_duration_ms_total{operation}` sums handler durations.
- `tracelake_ingest_spans_written_total` counts spans accepted by the span
  ingest and OTLP endpoints.
- `tracelake_compaction_passes_total{trigger,outcome}` counts manual and
  background passes and failures, with
  `tracelake_compaction_duration_ms_total{trigger}`,
  `tracelake_compaction_spans_total{trigger}`, and
  `tracelake_compaction_segments_total{trigger}` beside it.
- Object-store request and byte counters are not exposed yet: the server passes
  its object store directly to the query and compaction crates, and counting
  those calls needs a wrapper across crates.

## Operational runbook

### Compaction is not keeping up

Check `tracelake_compaction_passes_total{trigger,outcome}` and
`tracelake_compaction_duration_ms_total` on `/metrics`, the hot store size, and
the segment count. Raise `TRACELAKE_COMPACT_MAX_SEGMENTS` or lower
`TRACELAKE_COMPACT_MAX_SPANS` so a pass finishes sooner. Compaction is
single-threaded per process; a larger deployment needs partitioned namespaces or
a future scheduler change.

### Manifest conflict

Another publisher advanced the generation. Read the manifest again and retry.
On a local store, confirm only one writer is running.

### A query returns 429

The tenant is at `TRACELAKE_TENANT_CONCURRENCY` or over
`TRACELAKE_TENANT_RATE`. Raise the limit or reduce concurrency at the client.
Both are per process and per tenant name.

### A query returns 504

The read passed `TRACELAKE_QUERY_TIMEOUT_MS`. A structural search over a large
segment is the usual cause. Add a time bound or a path filter, or raise the
timeout.

### A segment is corrupt

The pack or container CRC fails and the query returns 500. Identify the segment
from the server log. Restore the file from backup, or delete the segment entry
from the manifest and re-ingest the data if the source still exists. Do not
edit a pack in place.

### Disk is full

Clear the pack cache directory if `TRACELAKE_PACK_CACHE` is set. It is
disposable. Then compact and remove old segments only after confirming no
manifest references them.

### Token rotation

Restart with the new `TRACELAKE_API_TOKEN` or `TRACELAKE_TENANT_TOKENS`. There is
no hot reload. Rotate both sides together; an in-flight request with the old
token gets 401.

## Release decision

A `v0.1.0` tag is reasonable when the core trace path is stable and the gaps
above are stated in the release notes. A `v1.0.0` tag needs at least:

- A live GCS run.
- A D2 benchmark run with disclosed hardware.
- A documented upgrade and downgrade story across one release.

Until then, treat every release as an alpha: pin the binary, keep a backup, and
test the upgrade on a copy.
