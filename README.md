# TraceLake

A database for LLM agent traces. Recent spans live in a hot store; older spans
compact into immutable segments in the configured store. One trace is one block
read, not a distributed row reconstruction. Text search, path filters, and columnar
aggregation sit beside the trace store instead of in a second system.

TraceLake is at version 0.1.0 and has no tagged release. Treat it as alpha.

## What it does

- **Ingest** spans from any LLM app over HTTP.
- **Fetch** a full trace tree with three range reads: header, directory, and the
  one block that holds the trace.
- **Search** prompts, outputs, tool errors, and custom attributes.
- **Aggregate** latency, cost, tokens, and scores over Parquet columns.
- **Store side data** in typed tables, including inspect-ai eval samples.
- **Explore** traces in the bundled web viewer at `/ui`.
- **Receive** OpenTelemetry traces over OTLP/HTTP, protobuf or JSON.

One process owns the hot store and serves the JSON API; read-only processes can
serve reads beside it. With a remote store, object storage is the source of
truth and local disk is a disposable cache. With the local store, the data
directory is the source of truth.

## Quick start

Run the server and viewer with Docker Compose:

```bash
docker compose up --build -d
curl -fsS http://127.0.0.1:8080/health
```

Open `http://127.0.0.1:8080/ui`. Data is kept in the `tracelake-data` volume.

For a self-hosted HTTPS instance in one command:

```bash
./deploy/selfhost.sh traces.example.com
```

That generates an API token in `.env.selfhost` and starts TraceLake behind
Caddy with automatic ACME TLS (or a local CA for `localhost`), HSTS, and
security headers. For encryption at rest, point `TRACELAKE_DATA_PATH` at an
encrypted filesystem or use S3 SSE/KMS settings forwarded by Compose; see
[docs/deploy.md](docs/deploy.md#encryption-at-rest).

For a source checkout without Docker:

```bash
cargo run --release -p tracelake-server
```

It listens on `http://127.0.0.1:8080` and writes to `./tracelake-data`. The
deployment guide covers auth, TLS, S3/GCS, health probes, and upgrades at
[docs/deploy.md](docs/deploy.md). Ingest a span:

```bash
curl -sS http://127.0.0.1:8080/v1/spans \
  -H 'content-type: application/json' \
  -d '{
    "spans": [{
      "tenant_id": "acme",
      "namespace": "prod",
      "trace_id": "trace-1",
      "span_id": "span-a",
      "parent_span_id": null,
      "span_type": "llm",
      "name": "completion",
      "start_time": "2026-11-01T12:00:00Z",
      "end_time": "2026-11-01T12:00:01Z",
      "status": "ok",
      "attributes": {"env": "local"},
      "input": {"prompt": "hello"},
      "output": {"text": "world"},
      "tokens": {"prompt": 10, "completion": 20, "total": 30},
      "cost_usd": 0.001,
      "model": "gpt-4o",
      "provider": "openai",
      "error": null,
      "tags": ["smoke"],
      "scores": [{"name": "quality", "value": 0.9}]
    }]
  }'
```

Fetch it back:

```bash
curl -sS http://127.0.0.1:8080/v1/traces/acme/prod/trace-1
```

Publish segments:

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/compact
```

Search:

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/traces/search \
  -H 'content-type: application/json' \
  -d '{"tenant_id":"acme","namespace":"prod","limit":10}'
```

Build and open the web viewer:

```bash
cd tracelake-ui && npm install && npm run build
```

The server serves the viewer at `http://127.0.0.1:8080/ui` from
`tracelake-ui/dist` or `TRACELAKE_UI_DIR`. For synthetic test corpora, see
[tracelake-gen](tracelake-gen/README.md).

Export traces from any OpenTelemetry SDK or collector:

```bash
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:8080/otlp/v1/traces
export OTEL_RESOURCE_ATTRIBUTES=tracelake.tenant=acme,tracelake.namespace=prod
```

The attribute mapping, tenant rules, partial success, and rate limits are in
[docs/otlp.md](docs/otlp.md).

The server binds to loopback by default. Authentication is optional:
`TRACELAKE_API_TOKEN` sets an admin bearer token, and `TRACELAKE_TENANT_TOKENS`
adds tenant-scoped read or write tokens. Set one before exposing the port
beyond a trusted network.

For S3:

```bash
TRACELAKE_STORE=s3 \
TRACELAKE_BUCKET=tracelake \
TRACELAKE_REGION=us-east-1 \
cargo run --release -p tracelake-server
```

For GCS, set `TRACELAKE_STORE=gcs` and `TRACELAKE_BUCKET`. Credentials come from
the provider chain. The full configuration table is in the
[API guide](docs/api.md#configuration).

## Documentation

| Document | What it covers |
|---|---|
| [Architecture](docs/architecture.md) | Components, write and read paths, and the decisions behind them |
| [Storage layer](docs/storage.md) | Keys, files, formats, manifests, and compatibility |
| [Internals](docs/internals.md) | Algorithms, invariants, verification tiers, and debugging |
| [HTTP API](docs/api.md) | Every endpoint, type, filter, and status code |
| [OTLP ingest](docs/otlp.md) | OTLP/HTTP export, attribute mapping, partial success, and limits |
| [Schemas](docs/schemas.md) | Span path inference, declarations, rollups, and typed tables |
| [Durability](docs/durability.md) | Publishing, locks, and recovery after a crash |
| [Benchmarks](docs/benchmarks.md) | Harness, datasets, measured runs, and reporting rules |
| [Deploy](docs/deploy.md) | Docker Compose, HTTPS, auth, S3/GCS, health probes, and Evaris eval loading |
| [Goal](docs/goal.md) | Current deployment, gap-closing, and performance goal with status and next steps |
| [Release](docs/release.md) | Versioning, deployment, security posture, and the checklist |
| [Chaos tests](docs/chaos.md) | Crash harness, failpoints, invariants, and reports |

The evidence trail is separate: [verification.md](docs/verification.md) records
the proof and property coverage, and [docs/research](docs/research/README.md)
holds dated decision records.

Three runnable examples: the [schema tour](examples/schema-tour/README.md)
covers two span schemas and two record tables,
[inspect-ai evals](examples/inspect-ai-evals/README.md) loads a real eval log,
and the [Evaris connector](examples/evaris-evals/README.md) imports Inspect
`.eval` archives (including zstd-compressed archives) as eval rows and traces.

A static site is generated from the same Markdown:

```bash
python3 site/build.py
python3 -m http.server -d site 8080
```

## Project structure

```
tracelake/
  Cargo.toml                    # workspace root
  AGENTS.md                     # engineering rules and build guide
  docs/                         # the documentation set above
  site/                         # static site generator and output

  tracelake-core/               # types, keys, packs, path schema, manifest, bloom
  tracelake-ingest/             # SlateDB hot store, deletes, inspect-ai adapter
  tracelake-compact/            # compaction, segments, Parquet, Tantivy, schemas
  tracelake-query/              # fetch, search, path filters, aggregation
  tracelake-server/             # HTTP API, OTLP ingest, UI serving, auth, limits
  tracelake-bench/              # synthetic corpus, phases, oracles, scorecard
  tracelake-gen/                # deterministic synthetic traces as POST /v1/spans batches
  tracelake-chaos/              # kill -9 crash tests, failpoints, restart verification
  tracelake-ui/                 # React/TypeScript viewer served at /ui
  examples/schema-tour/         # end-to-end example with two span and two table schemas
  examples/inspect-ai-evals/    # a real inspect-ai log through ingest and query
```

## Build and test

```bash
cargo build --workspace
cargo test --workspace
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo kani -p tracelake-core -p tracelake-query
```

CI runs the format, lint, and test jobs on pushes to `main` and on pull
requests. The Kani job runs when `tracelake-core` or `tracelake-query` changes.
The audit job runs on lockfile changes and weekly.

## Benchmark

```bash
cargo run --release -p tracelake-bench -- --dataset smoke
cargo run --release -p tracelake-bench -- --dataset d1 --traces 1000 --spans 10 --payload 1024
cargo run --release -p schema-tour
```

Every run prints the dataset shape, a corpus-derived oracle, the phase timings,
and the scorecard path. A fast wrong answer fails the run. The measured numbers
and their caveats are in [docs/benchmarks.md](docs/benchmarks.md).

## Status and limits

Implemented: ingest, trace fetch, structural and full-text search with bounded
previews, path filters, trace rollups, Parquet aggregation, typed tables with
schema evolution, inspect-ai eval ingest, deletes, retention, crash-safe span
and record compaction with no late-key watermark, fenced manifests, read-only
serving, optional auth, local, S3, or GCS storage, OTLP/HTTP ingest, operational
metrics at `/metrics`, an OpenAPI 3.1 contract at `openapi/tracelake.openapi.json`
(served at `/openapi.json`), a generated TypeScript SDK in `clients/typescript`,
a dependency-free Python client in `clients/python`, and the web viewer.

Known gaps: GCS is configuration-tested only; some custom-filter and filtered
span-aggregation paths read stored values or packs as a fallback; no
multi-region replication, vector search, or SDKs beyond Python and TypeScript.
The full list and release criteria are in
[docs/release.md](docs/release.md).

Chaos tests:

```bash
cargo run -p tracelake-chaos -- --runs 1000 --seed 42
```

The harness kills a real server with `kill -9` at seeded moments and named
crash points, restarts it, and verifies that acknowledged spans are never
lost, duplicated, or resurrected. See [docs/chaos.md](docs/chaos.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
