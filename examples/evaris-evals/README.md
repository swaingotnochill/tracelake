# Evaris eval logs in TraceLake

This example loads the Evaris Inspect eval fixtures into a local TraceLake
server as both:

- `inspect_ai_samples` rows through `POST /v1/evals`
- browseable traces through `POST /v1/spans`, one trace per eval sample with
  the sample root and nested Inspect event/model spans

Each eval run gets its own namespace under tenant `evaris`, named
`<task>-<MM-DD-HHMM>` (for example
`support-refund-06-12-1610`), so runs with repeated sample ids
do not overwrite each other in the eval table.

## Run

Start the server and UI:

```bash
cargo build -p tracelake-server
TRACELAKE_UI_DIR="$PWD/tracelake-ui/dist" \
TRACELAKE_DATA_DIR="$PWD/tracelake-data/evaris" \
cargo run -p tracelake-server
```

Load the eval logs:

```bash
python3 examples/evaris-evals/ingest.py --server http://127.0.0.1:8080
```

The default input is the extracted Evaris fixtures under
`../evaris/tests/integration/.logs/eval_extracts` plus
`examples/inspect-ai-evals/evals.json`. Override with
`--extracts-dir` / `--example-log`.

Then open `http://127.0.0.1:8080/ui` and choose a namespace under `evaris`.
Each sample trace has the root eval span with input, output, target, model,
scores and Inspect metadata, plus the event/model child spans.
