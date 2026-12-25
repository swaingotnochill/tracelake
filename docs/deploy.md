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
checks `GET /health` every 30 seconds. The service user has UID 10001: a
host-directory bind at `TRACELAKE_DATA_PATH` must be writable by that UID (or
owned by it), and credential-file mounts must be readable by it. Image defaults
are:

| Variable | Image default |
|---|---|
| `TRACELAKE_ADDR` | `0.0.0.0:8080` |
| `TRACELAKE_DATA_DIR` | `/data` |
| `TRACELAKE_UI_DIR` | `/app/ui` |

## One-command self-host with TLS

For a single production instance, run the bundled Caddy + TraceLake Compose
stack:

```bash
./deploy/selfhost.sh traces.example.com
```

The script generates a bearer token into `.env.selfhost` (mode 600, gitignored),
starts Caddy and TraceLake, waits for readiness, and prints the HTTPS URL.

- Point the domain's DNS at the host and allow ports 80 and 443 so Caddy can
  obtain and renew a public ACME certificate.
- For a local TLS test, run `./deploy/selfhost.sh localhost`. Caddy uses its
  internal CA and the script exports the root certificate to
  `.tracelake-caddy-root.crt`; test with
  `curl --cacert .tracelake-caddy-root.crt https://localhost/health`.
- Caddy terminates TLS, redirects HTTP to HTTPS, gzip/zstd-compresses
  responses, and adds HSTS and browser security headers. The TraceLake
  container stays on the Compose network and remains bound to loopback
  `127.0.0.1:${TRACELAKE_PORT:-8080}` for local health checks.
- Override ports with `TRACELAKE_HTTP_PORT`, `TRACELAKE_HTTPS_PORT`, and
  `TRACELAKE_PORT` if 80/443 are unavailable.
- Re-run the same command, or update with
  `docker compose --env-file .env.selfhost -f compose.yaml -f compose.tls.yaml up -d --build`.
  Edit `.env.selfhost` to change the token or storage settings.
- Clients send `Authorization: Bearer $TRACELAKE_API_TOKEN`. The viewer asks
  for the token and stores it in the browser only.

For a plain HTTP loopback development server instead:

```bash
export TRACELAKE_API_TOKEN="$(openssl rand -hex 32)"
docker compose up --build -d
```

On a platform with managed TLS, terminate TLS at the load balancer or point
the platform's domain at the container's `8080` port. Keep the writer at one
replica. Run readers at `TRACELAKE_READ_ONLY=1` behind the load balancer if
read traffic needs more than one process. Compose forwards that variable from
the host environment, so a reader deployment can set it without editing the
service definition.

The Rust server itself does not listen for TLS. The bundled Caddy sidecar is
the supported self-hosted TLS termination path; operating system package or
proxy upgrades are handled by replacing the `caddy:2` image.

## Encryption at rest

TraceLake does not implement its own storage encryption. Use the storage
layer's encryption; Compose is wired to pass the relevant settings through.

### Local volume

The data volume contains the SlateDB hot store and published segments. Put it
on an encrypted filesystem:

- Linux: LUKS-encrypted block device mounted at e.g. `/mnt/encrypted`.
- macOS: FileVault-encrypted disk.
- Cloud VM: encrypted EBS/GCE Persistent Disk/Azure managed disk.

Bind an encrypted path with `TRACELAKE_DATA_PATH`:

```bash
TRACELAKE_DATA_PATH=/mnt/encrypted/tracelake \
TRACELAKE_STORE=local \
./deploy/selfhost.sh traces.example.com
```

`TRACELAKE_DATA_PATH` is written to `.env.selfhost` on first run. Backups of
the data directory or volume must also be encrypted.

### S3 or S3-compatible storage

`compose.yaml` forwards the object store encryption variables. For SSE-S3:

```bash
TRACELAKE_STORE=s3 \
TRACELAKE_BUCKET=tracelake \
TRACELAKE_REGION=us-east-1 \
AWS_SERVER_SIDE_ENCRYPTION=AES256 \
./deploy/selfhost.sh traces.example.com
```

For SSE-KMS, set `AWS_SERVER_SIDE_ENCRYPTION=aws:kms` (or
`aws:kms:dsse`) and `AWS_SSE_KMS_KEY_ID=<key-id>`; optionally set
`AWS_SSE_BUCKET_KEY_ENABLED=true`.
For SSE-C, set `AWS_SERVER_SIDE_ENCRYPTION=sse-c` and
`AWS_SSE_CUSTOMER_KEY_BASE64`; Compose forwards both to the server environment.
Inject the key and provider credentials through the platform's secret manager,
not into the image or a committed environment file. `AWS_ROLE_ARN` and
`AWS_WEB_IDENTITY_TOKEN_FILE` are also forwarded for workload identity.

### GCS

GCS encrypts objects by default with Google-managed keys. Configure a
customer-managed encryption key (CMEK) on the bucket when required; TraceLake
uses the provider credential chain (`GOOGLE_APPLICATION_CREDENTIALS` and
ADC).

TraceLake does not operate an external KMS or rotate provider secrets. Provider
credentials and any SSE-C customer key are delivered through the server
environment, so the process can use them for storage requests; `/metrics` does
not expose their values. Configure external key management and rotation in the
deployment platform. The local volume path relies on host filesystem encryption
and disk lock; keep host and backup encryption keys outside the TraceLake
container.

## Legacy Caddy example

[deploy/Caddyfile.example](../deploy/Caddyfile.example) is a minimal legacy
external-proxy example and lacks the maintained stack's hardening. Prefer
[deploy/Caddyfile](../deploy/Caddyfile) through `deploy/selfhost.sh`, or copy
its security headers and TLS settings explicitly for an external proxy.

## Run with S3 or GCS

For S3, set the bucket and region and use the provider credential chain
(`AWS_*`, workload identity, or instance role). Compose forwards the
`AWS_*` credentials and server-side encryption settings from the host
environment when set. `TRACELAKE_ENDPOINT` selects an S3-compatible endpoint
such as MinIO.

```bash
TRACELAKE_STORE=s3 \
TRACELAKE_BUCKET=tracelake \
TRACELAKE_REGION=us-east-1 \
TRACELAKE_PREFIX=tracelake \
AWS_SERVER_SIDE_ENCRYPTION=AES256 \
TRACELAKE_API_TOKEN="$TRACELAKE_API_TOKEN" \
./deploy/selfhost.sh traces.example.com
```

For GCS, set `TRACELAKE_STORE=gcs` and `TRACELAKE_BUCKET` and use
`GOOGLE_*` credentials. Compose forwards `GOOGLE_APPLICATION_CREDENTIALS`, but
does not mount the referenced host file: mount it read-only into the container
at that same path (for example with a Compose override), and make it readable by
the service user. The code path is configuration-tested; a live GCS run is still
on the release checklist in [release.md](release.md).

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

`.github/workflows/release.yml` builds and pushes a multi-platform container
image (`linux/amd64` and `linux/arm64`, built on native runners and merged into
one image index) to `ghcr.io/<owner>/<repo>` for every tag matching `v*`, and
on manual dispatch with a `sha-<commit>` tag. Each platform is pushed by digest
with provenance and SBOM attestations before the index is created. Until the
first tag is pushed, build locally with the commands above. The image is a
normal OCI container and runs on Fly.io, Render, Railway, AWS App Runner, ECS,
Kubernetes, or any host with Docker; attach a persistent volume for `local`
storage or provide S3/GCS credentials for remote storage.
