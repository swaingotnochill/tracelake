# OTel GenAI OTLP benchmark

A TraceLake benchmark protocol built on OpenTelemetry's GenAI semantic
conventions and OTLP/HTTP. It is a reproducible, agent-trace-shaped workload
with exact oracles — not an official OpenTelemetry benchmark. No vendor-neutral
public trace-database benchmark with a runnable harness and dataset was found;
SmithDB and Brainstore publish first-party numbers without a shared harness.
This benchmark makes TraceLake's own numbers comparable to a disclosed
workload instead.

## Workload

A deterministic corpus (`--seed 240533` by default) of complete agent traces:

| Trace index | Span | Kind | Model / tokens / cost |
|---|---|---|---|
| every trace | `invoke_agent` root | `agent` | — |
| every trace | `chat` (first) | `llm` | alternating `gpt-4o`/`openai` and `claude-sonnet-4`/`anthropic`, input/output tokens and `tracelake.cost_usd`; the trace fails (`status: error`) with a `timeout` error |
| every trace | `chat` (second) | `llm` | same model/tokens/cost |
| every trace | `execute_tool lookup_invoice`, `execute_tool refund_policy` | `tool` | — |
| every trace | `chain plan`, `chain verify` | `chain` | — |
| every trace | `embeddings` | `retriever` | same model/provider, no tokens |
| every trace | `retriever kb` | `retriever` | — |
| every trace | `eval quality` | `eval` | `tracelake.score.relevance` |
| every ninth trace (index 8, 17, …) | first `chat` carries status ERROR with `timeout after 30s` | | |

Each trace spans ~0.9 s starting 10 s after the previous one, so recency order
is strictly by trace index. `--payload-bytes` (default 1024) sets the length of
the deterministic prompt and output strings on both chat spans. Traces are
exported as OTLP/JSON resource batches to `POST /otlp/v1/traces` (optionally
gzipped) with resource attributes `tracelake.tenant` / `tracelake.namespace`.

Default: 1,000 traces × 10 spans = 10,000 spans at 1 KiB payload fields.

## What is measured and checked

Every phase compares against oracles computed from the corpus before any
request is sent:

| Phase | Request | Oracle |
|---|---|---|
| Ingest | OTLP/JSON batches (default 64 spans), concurrency 8 | HTTP 200, no rejected spans, error list empty; spans/s, MiB/s, request latency distribution |
| Freshness | one trace written last, then polled | first read showing all 10 spans after the ACK; ms |
| Recent traces | `POST /v1/traces/search` (limit 100, default sort) | exact ordered 100 most recent trace ids, exact `total` |
| Failed traces | same, `status: "error"`, cursor-paginated | exact failed trace id sequence |
| Prompt/output text | same, `text_query: "timeout"`, paginated | exact failed trace id set |
| Full trace fetch | `GET /v1/traces/...` for 50 sampled traces | exact span ids, names, parents, status, models, tokens, cost |
| Span aggregate | `POST /v1/spans/aggregate`, `group_by: ["model"]`, count/sum tokens/sum cost/p95 latency | exact per-model counts, token and cost sums; p95 reported (TraceLake percentiles are approximate) |
| Compaction | `POST /v1/compact` until no segments | pass count, segments, wall ms; queries repeated after |
| Mixed load | 40% fetch, 20% recent, 20% failed, 10% text, 10% aggregate, concurrency 4, 10 s | per-operation latency, errors |

Latency is measured client-side from just before the request until the whole
response is read. Percentiles are nearest-rank over successful requests;
failures are never dropped. "Hot" means the hot store before compaction;
"compacted" means after the server has compacted (and cached what it read);
this is not a claim about cold S3 — local disk and a warm process cache are
labelled as such in the scorecard's `host` and `server_health` fields.

## Run

```bash
cargo build --release -p tracelake-server
python3 benchmark/otel-genai-otlp/run.py \
    --traces 1000 --batch-spans 64 --ingest-concurrency 8 \
    --query-iterations 20 --query-concurrency 4 --mixed-seconds 10 \
    --output target/otel-genai-benchmark.json
```

`run.py` starts a fresh server on a free port with a temporary data
directory, waits for `/health`, runs `bench.py`, and stops the server with
SIGTERM. `TRACELAKE_SERVER_BIN` overrides the binary path; `--token` sets an
admin bearer token if the server requires one.

Seeded runs are reproducible: the same `--seed` and corpus flags send the same
trace ids, span ids, timestamps, and payloads. For larger runs use
`--traces 10000` and keep the server's compaction interval at 0 so compaction
is timed alone. Publish the scorecard and the dataset flags together; do not
compare across machines or storage tiers without labelling both.

## Files

| File | Purpose |
|------|---------|
| `bench.py` | Corpus, oracles, HTTP client, workload phases, scorecard writer. Standard library only. |
| `run.py` | Starts a fresh server, runs `bench.py`, cleans up. |
