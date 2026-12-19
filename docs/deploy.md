# Deploy TraceLake

This page is the shortest path from a checkout to a running TraceLake database
with its web viewer, for one machine or a public HTTPS endpoint. The API and
security details live in [api.md](api.md) and [release.md](release.md).

One process is the writer for one data directory or bucket prefix. It serves
the JSON API, OTLP/HTTP ingest, and the viewer at `/ui`. Read-only replicas can
run beside it with `TRACELAKE_READ_ONLY=1`. Object storage is the source of
truth for `s3` and `gcs`; for `local` the data volume is the source of truth.

## Quick start with Docker Compose

```bash
docker compose up --build -d
curl -fsS http://127.0.0.1:8080/health
```

Open `http://127.0.0.1:8080/ui`. The database lives in the named volume
`tracelake-data` at `/data` inside the container. The port is bound to loopback
by default, so this is safe on a developer machine without a token.

Ingest and read back a span:

```bash
curl -sS http://127.0.0.1:8080/v1/spans \
  -H 'content-type: application/json' \
  -d '{"spans":[{"tenant_id":"acme","namespace":"prod","trace_id":"t-1","span_id":"s-1","parent_span_id":null,"span_type":"llm","name":"completion","start_time":"2026-10-01T12:00:00Z","end_time":null,"status":"ok","input":{"prompt":"hello"},"output":null,"tokens":null,"cost_usd":null,"model":"gpt-4o","provider":"openai","error":null}]}'

curl -sS http://127.0.0.1:8080/v1/traces/acme/prod/t-1
```

Stop the writer with `docker compose down`; the volume stays until
`docker compose down -v`.

## Run the container directly

```bash
docker build -t tracelake:local .

docker run --rm -p 127.0.0.1:8080:8080 \
  -v tracelake-data:/data \
  tracelake:local
```

The image builds the web viewer and the server, runs as a non-root user, and
checks `GET /health` every 30 seconds. Its defaults are:

| Variable | Image default |
|---|---|
| `TRACELAKE_ADDR` | `0.0.0.0:8080` |
| `TRACELAKE_DATA_DIR` | `/data` |
| `TRACELAKE_UI_DIR` | `/app/ui` |

## Expose it with auth and TLS

Set an admin bearer token before binding a public interface. Tenant-scoped
tokens use `tenant:token` for read and write, or `tenant:token:read` for reads.

```bash
export TRACELAKE_API_TOKEN="$(openssl rand -hex 32)"
export TRACELAKE_BIND=0.0.0.0
export TRACELAKE_PORT=8080
docker compose up --build -d
```

Clients send `Authorization: Bearer $TRACELAKE_API_TOKEN`. The viewer asks for
the token and stores it in the browser only.

TraceLake does not terminate TLS itself. Put a reverse proxy in front of it.
With Caddy on the same Compose network, map a domain and use
[deploy/Caddyfile.example](../deploy/Caddyfile.example):

```bash
docker network create tracelake-edge
docker network connect --alias tracelake tracelake-edge tracelake-tracelake-1

TRACELAKE_DOMAIN=traces.example.com \
docker run --rm -d --name tracelake-caddy \
  --network tracelake-edge \
  -p 80:80 -p 443:443 \
  -e TRACELAKE_DOMAIN \
  -v "$PWD/deploy/Caddyfile.example:/etc/caddy/Caddyfile:ro" \
  -v caddy-data:/data -v caddy-config:/config \
  caddy:2
```

On a platform with managed TLS, terminate TLS at the load balancer or point
the platform's domain at the container's `8080` port. Keep the writer at one
replica. Run readers at `TRACELAKE_READ_ONLY=1` behind the load balancer if
read traffic needs more than one process.

## Run with S3 or GCS

For S3, set the bucket and region and use the provider credential chain
(`AWS_*`, workload identity, or instance role). Compose forwards `AWS_*` from
the host environment when set. `TRACELAKE_ENDPOINT` selects an S3-compatible
endpoint such as MinIO.

```bash
TRACELAKE_STORE=s3 \
TRACELAKE_BUCKET=tracelake \
TRACELAKE_REGION=us-east-1 \
TRACELAKE_PREFIX=tracelake \
TRACELAKE_API_TOKEN="$TRACELAKE_API_TOKEN" \
docker compose up --build -d
```

For GCS, set `TRACELAKE_STORE=gcs` and `TRACELAKE_BUCKET` and use
`GOOGLE_*` credentials. The code path is configuration-tested; a live GCS run
is still on the release checklist in [release.md](release.md).

With remote storage the container can be replaced without copying a volume.
The local disk only holds disposable caches unless `TRACELAKE_PACK_CACHE` or
SlateDB's local state is mounted. Keep the same `TRACELAKE_PREFIX` for every
writer and reader of one database, and run one writer per prefix.

## Health, shutdown, and updates

- `GET /health` is the readiness probe. It answers 200 once the hot store has
  loaded and 503 while it is starting or after a load failure. It needs no
  token.
- `GET /health/live` answers 200 while the HTTP process is alive. It needs no
  token.
- `GET /metrics` serves process-local Prometheus text counters for requests,
  ingest, and compaction. It needs no token; see
  [release.md](release.md#operational-metrics).
- `SIGTERM` and Ctrl-C stop accepting requests, drain in-flight requests, and
  close the hot store so acknowledged writes are durable. Give the container a
  normal stop timeout (`docker stop -t 30` or the platform default) rather than
  killing it.
- The startup log prints the listen address, store, limits, read-only flag,
  and compaction interval.

Update by replacing the image and restarting the writer. A data-format change
may require stopping the writer and taking a backup first; see the upgrade steps
in [release.md](release.md). A hot-store backup is consistent only while the
writer is stopped or flushed. A segment backup is consistent at any time.

## Load Evaris eval logs

The Evaris connector in `examples/evaris-evals/ingest.py` reads extracted
Inspect eval runs and zstd-compressed `.eval` archives, translates each sample
into `inspect_ai_samples` rows and a trace tree, and posts both to the server.
It uses the `zstd` command line tool or the Python `zstandard` package for
`.eval` archives whose zip entries use zstd compression.

```bash
TRACELAKE_API_TOKEN="$TRACELAKE_API_TOKEN" \
python3 examples/evaris-evals/ingest.py \
  --server http://127.0.0.1:8080 \
  --eval ../evaris/tests/fixtures/eval-logs/support-refund-smoke.eval
```

Each eval run gets its own namespace under tenant `evaris`. Open the viewer at
`/ui`, choose that namespace, and use the Traces and Tables tabs. The connector
also accepts `--api-token` or `TRACELAKE_API_TOKEN` for a secured server. See
[examples/evaris-evals/README.md](../examples/evaris-evals/README.md).

## Container publishing

`.github/workflows/release.yml` builds and pushes a container image to
`ghcr.io/<owner>/<repo>` for every tag matching `v*`, and on manual dispatch
with a `sha-<commit>` tag. Until the first tag is pushed, build locally with the
commands above. The image is a normal OCI container and runs on Fly.io, Render,
Railway, AWS App Runner, ECS, Kubernetes, or any host with Docker; attach a
persistent volume for `local` storage or provide S3/GCS credentials for remote
storage.
