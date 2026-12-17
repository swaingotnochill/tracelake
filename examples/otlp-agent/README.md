# OTLP agent example

A small customer-support agent, instrumented with the standard OpenTelemetry
Python SDK, that exports its traces to TraceLake at `POST /otlp/v1/traces`,
and a checker that proves the export works through TraceLake's HTTP API.

| File | What it is |
|------|------------|
| `agent.py` | The agent: `TracerProvider` + `BatchSpanProcessor` + the standard OTLP/HTTP exporter for protobuf or for JSON. |
| `verify.py` | Checks every "done" criterion against running servers and prints PASS or FAIL per check. |
| `run.py` | Does everything from a clean checkout: builds or finds the server, starts servers, installs the Python packages, runs the agent and the checks, prints a summary. |
| `requirements.txt` | Pinned Python packages. |

## Run everything

From the repository root:

```bash
python3 examples/otlp-agent/run.py
```

It needs Python 3.10 or newer and either cargo or `TRACELAKE_SERVER_BIN` set
to a built server. The first release build of `tracelake-server` is slow (29
minutes measured on a 4-core machine that was running another build at the
same time); later builds are incremental. `CARGO_TARGET_DIR` is honoured.

```bash
TRACELAKE_SERVER_BIN=target/release/tracelake-server python3 examples/otlp-agent/run.py
```

What it does:

1. Builds `tracelake-server` with `cargo build --release -p tracelake-server`
   (skipped when `TRACELAKE_SERVER_BIN` is set).
2. Creates `examples/otlp-agent/.venv` and installs `requirements.txt` (once;
   again only when the file changes).
3. Starts four servers on free ports, each with its own data directory under a
   new `/tmp/tracelake-otlp-*` directory:
   - **plain**: no tokens, background compaction off (the checks compact on demand);
   - **tokens**: `TRACELAKE_TENANT_TOKENS` (a write token for `acme`, one for
     `globex`, a read token for `acme`) and an admin `TRACELAKE_API_TOKEN`;
   - **ratelimit**: `TRACELAKE_OTLP_SPANS_PER_SECOND=20`,
     `TRACELAKE_OTLP_BURST_SPANS=40`, and `TRACELAKE_OTLP_TENANT` /
     `TRACELAKE_OTLP_NAMESPACE` for the environment fallback;
   - **readonly**: `TRACELAKE_READ_ONLY=1` on the plain server's data.
4. Runs the agent three times: 1000 spans as protobuf, 1000 spans as gzipped
   JSON (both to the plain server), and 200 spans with the `acme` token to the
   token server. Each run keeps the request bodies it sent (`--dump-dir`).
5. Runs `verify.py`, prints its checks and a summary, and stops the servers.

The last lines look like this:

```
verify: 36 passed, 0 failed, 0 skipped

==== summary ====
PASS  agent, protobuf, 1000 spans: exit 0
PASS  agent, json + gzip, 1000 spans: exit 0
PASS  agent with a tenant token, 200 spans: exit 0
PASS  verify.py: verify: 36 passed, 0 failed, 0 skipped
PASS  overall (17s; logs and request dumps in /tmp/tracelake-otlp-…)
```

With a built server and the venv in place the whole run takes about 20
seconds (17 to 24 s measured). Creating the venv adds a few seconds on a
fast package mirror.

Options: `--keep` (below), `--spans N` (spans per agent run, default 1000),
`--ports 18500-18519` (take ports from a range instead of any free port),
`--workdir DIR` (instead of a new temporary directory). Server logs, the
request dumps and the checker's output (`logs/verify.txt`) stay in the work
directory.

## Open an agent trace in the viewer

```bash
python3 examples/otlp-agent/run.py --keep
```

does the same, builds the web viewer first if `tracelake-ui/dist` is missing
(`npm ci && npm run build` in `tracelake-ui`), leaves the plain server
running, and prints a link such as

```
http://127.0.0.1:<port>/ui/t/demo/support-agent-protobuf/trace/<trace id>
```

to the largest successful agent run, plus the `kill <pid>` that stops the
server. The server's data stays in the work directory.

## What verify.py checks

| Check | How |
|-------|-----|
| 1000 spans exported, protobuf and JSON | Both agent runs report every span accepted and none rejected; every sent span is read back with `GET /v1/traces/{tenant}/{namespace}/{trace_id}`; `GET /v1/namespaces` reports `span_count` 1000. |
| Each mapping line round-trips | The request bodies the agent sent (and a hand-built batch for the cases the agent does not produce) are decoded, mapped by an independent Python implementation of the mapping in `docs/otlp.md`, and compared field by field with the stored spans, one check per mapping line: ids and times, tenant/namespace, status and error message, span type, model/provider/tokens/input/output, cost/scores/tags, remaining attributes, `attributes.resource`, `attributes.otel`. A line also fails when one of its cases (every span type source, both error-message sources, `gen_ai.system` as provider, …) was never exercised. |
| Attributes over 1 MiB are cut | A 1.2 MB attribute and a 1.2 MB `gen_ai.input.messages` come back at most 1 MiB, as a prefix, listed in `attributes.otel.truncated`. |
| Values JSON has no plain form for | Through each standard exporter (protobuf and JSON), a span with an empty list, an empty map, NaN, inf and -inf (also as `tracelake.cost_usd` and a score) is exported and stored: lists and maps as sent, the non-finite numbers as the strings `"NaN"`, `"Infinity"`, `"-Infinity"`; the cost and the score stay in `attributes`. |
| Protobuf and JSON, plain or gzipped | The same spans in all four encodings are stored identically; other content types get 415, a malformed body 400. |
| 100 spans with 3 invalid | One batch per encoding with an all-zero trace id, a 4-byte span id and an end before its start: HTTP 200, `partial_success.rejected_spans` 3, the error message names the 3 spans, the other 97 are stored and counted. |
| Re-exporting has no effect | Every request the agent sent is sent again, byte for byte, while the spans are hot and again after `POST /v1/compact`: `span_count`, `last_write_time`, every trace body and the search listing are unchanged. |
| A tenant token writes only to its own tenant | With the `acme` token, a resource naming `tracelake.tenant=globex` (alone or next to an `acme` resource) is accepted with 200 and stored under `acme`, with nothing written to `globex`; `service.namespace=globex` is overridden the same way; the read token gets 403, no or an unknown token 401; the `globex` and admin tokens can write to `globex`. |
| Rate limits | A second full burst at once gets 429 with `Retry-After` ≥ 1 and stores nothing; the agent's standard exporter, sending 120 spans in batches of 20, waits as told and delivers every span. A read-only server answers 503 with `Retry-After`. |
| Trees out of order | Two built traces sent children first over three requests, with children that start before their parents (and a root that starts after all its descendants), plus every agent trace (the agent's queue worker has a clock that runs behind, so about a third of its runs have a child that starts before its parent): parent links, span order, the search row's root span and `span_count`, before and after compaction. |
| Tenant and namespace | `service.namespace` / `service.name` when `tracelake.*` are absent, `tracelake.*` preferred, the environment variables last, and a resource naming no tenant on a server without the variable rejected through `partial_success`. |

## Run the pieces by hand

```bash
cargo build --release -p tracelake-server
TRACELAKE_ADDR=127.0.0.1:8080 TRACELAKE_DATA_DIR=/tmp/tracelake-otlp-demo \
  target/release/tracelake-server &

python3 -m venv examples/otlp-agent/.venv
examples/otlp-agent/.venv/bin/pip install -r examples/otlp-agent/requirements.txt

examples/otlp-agent/.venv/bin/python examples/otlp-agent/agent.py \
  --endpoint http://127.0.0.1:8080/otlp/v1/traces --spans 1000 --format protobuf \
  --namespace support-agent-protobuf --dump-dir /tmp/otlp-dump-protobuf
examples/otlp-agent/.venv/bin/python examples/otlp-agent/agent.py \
  --endpoint http://127.0.0.1:8080/otlp/v1/traces --spans 1000 --format json --gzip \
  --namespace support-agent-json --dump-dir /tmp/otlp-dump-json

examples/otlp-agent/.venv/bin/python examples/otlp-agent/verify.py \
  --server http://127.0.0.1:8080 \
  --protobuf-dump /tmp/otlp-dump-protobuf --json-dump /tmp/otlp-dump-json

kill %1    # stop the server
```

Use a free port if 8080 is taken, and start from a new data directory:
the checks expect the agent's namespaces to hold exactly its 1000 spans.
`verify.py` ends with `verify: 31 passed, 0 failed, 3 skipped`: without
`--token-server`, `--rate-server` and `--readonly-server` those checks are
skipped. It compacts the server it checks.

## The agent

Each run handles one support ticket the way an LLM agent would and records it
with the [GenAI semantic conventions](https://opentelemetry.io/docs/specs/semconv/gen-ai/):

- `invoke_agent support-agent` (the root), with the user message, the final
  answer, and `tracelake.tags`;
- an input guardrail (`tracelake.span_type=eval`, `tracelake.score.safety`);
- a query rewrite with a completion model (`text_completion`);
- retrieval: `embeddings` (reported with the older `gen_ai.system`), a vector
  search (`tracelake.span_type=retriever`; now and then it finds nothing and
  reports empty lists) and a rerank (`custom:rerank`);
- a planning step (an internal span: `chain`);
- the tool loop: `chat` calls with `gen_ai.input.messages` /
  `gen_ai.output.messages`, token usage and `tracelake.cost_usd`, and
  `execute_tool` spans whose HTTP client spans (`GET /orders/{order}`, …)
  sometimes fail with 503 and are retried; chat calls are sometimes
  rate-limited (status message set);
- refunds go to an `invoke_agent refund-specialist` sub-agent;
- a Kafka producer span and a consumer span from a worker whose clock runs
  behind;
- an LLM judge (`tracelake.span_type=eval`, `tracelake.score.quality`,
  `tracelake.score.groundedness`) linked to the chat call it scored.

About one run in twelve fails: a tool's service stays down, the tool and the
run end with status ERROR and a recorded exception.

The model and tool calls are simulated, so no API key is needed, and the
output depends only on `--seed` and `--start-time`: the same pair gives the
same spans, ids included. The last run is cut short so that exactly
`--spans` spans are exported.

| Flag | Default | Meaning |
|------|---------|---------|
| `--format protobuf\|json` | `protobuf` | OTLP encoding |
| `--spans N` | 1000 | spans to export |
| `--endpoint URL` | `http://127.0.0.1:8080/otlp/v1/traces` | OTLP/HTTP traces URL |
| `--token T` | none | `Authorization: Bearer T` |
| `--gzip` | off | gzip request bodies |
| `--seed N` | 1 | random seed |
| `--tenant`, `--namespace` | `demo`, `support-agent` | resource attributes `tracelake.tenant` / `tracelake.namespace` |
| `--start-time T` | `2026-11-20T09:00:00Z` | when the first run starts (RFC 3339, or `now`); runs are 90 s apart |
| `--batch-size N` | 512 | `BatchSpanProcessor` batch size |
| `--dump-dir DIR` | none | keep every accepted request body as sent, plus `summary.json` |

The agent prints how many spans the server accepted and anything it reported
in `partial_success`, and exits 1 unless every span was accepted.

### The exporters

Both formats use the standard OpenTelemetry exporters, unchanged:
`opentelemetry-exporter-otlp-proto-http` for protobuf and
`opentelemetry-exporter-otlp-json-http` for JSON. The JSON exporter comes from
the same opentelemetry-python repository but is still a beta package;
`requirements.txt` pins it at 0.66b1 (with the SDK at 1.45.2 and the protobuf
exporter at 1.45.1). Both share one HTTP client, so gzip, retries on
429/502/503/504 and `Retry-After` behave the same.

To count what the server accepted and to keep the request bodies for
`--dump-dir`, `agent.py` wraps the exporter's HTTP transport (a private member,
another reason for the exact pins). It only observes: requests and answers pass
through unchanged.
