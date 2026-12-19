# Evaris eval logs in TraceLake

This example loads the Evaris Inspect eval fixtures into a local TraceLake
server as both:

- `inspect_ai_samples` rows through `POST /v1/evals`
- browseable traces through `POST /v1/spans`, one trace per eval sample with
  the sample root and nested Inspect event/model spans

Each eval run gets its own namespace under tenant `evaris`, named
`<task>-<MM-DD-HHMM>` (for example `support-refund-06-12-1610`). The eval table
also keys rows by eval and sample (`{eval_id}:{id}@{epoch}` in `sample_id`,
with the original `{id}@{epoch}` in `sample_label`), so different runs can be
loaded into one namespace without overwriting each other's rows.

## Run

Start the server and UI:

```bash
cargo build -p tracelake-server
TRACELAKE_UI_DIR="$PWD/tracelake-ui/dist" \
TRACELAKE_DATA_DIR="$PWD/tracelake-data/evaris" \
cargo run -p tracelake-server
```

Load the extracted Evaris fixtures and the inspect-ai example:

```bash
python3 examples/evaris-evals/ingest.py --server http://127.0.0.1:8080
```

Load a zstd-compressed `.eval` archive directly, and optionally a whole
directory of them:

```bash
python3 examples/evaris-evals/ingest.py --server http://127.0.0.1:8080 \
  --eval ../evaris/tests/fixtures/eval-logs/support-refund-smoke.eval
```

Direct `.eval` parsing uses Python's stdlib `compression.zstd` when available,
then the Python `zstandard` package, then the `zstd` command line tool.
Standard zip entries are read with Python's `zipfile`.

When the server has `TRACELAKE_API_TOKEN` or tenant tokens configured, pass
`--api-token <token>` or set `TRACELAKE_API_TOKEN` in the environment. The
connector sends it as a bearer token on both `/v1/evals` and `/v1/spans`.

Trace ids default to `sample-<eval_id>-<id>-epoch-<epoch>` (or the sample's
`metadata.trace_id` when present), so two runs of the same task keep distinct
traces even if they share a namespace. Each run is loaded into its own
namespace named from the task and creation time.

The default input is the extracted Evaris fixtures under
`../evaris/tests/integration/.logs/eval_extracts` plus
`examples/inspect-ai-evals/evals.json`. Override with
`--extracts-dir`, `--eval`, or `--example-log`.

Then open `http://127.0.0.1:8080/ui` and choose a namespace under `evaris`.
The sidebar's namespace page has **Traces** and **Tables** tabs. Traces shows
each sample trace: the root eval span carries the task, model, sample id/epoch,
target, input, output, score, error, and Inspect metadata, with the event/model
child spans below it. Tables shows `inspect_ai_samples` rows with per-row JSON
details (input, target, output, scores) and links to each sample's trace.
