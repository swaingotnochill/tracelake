# tracelake-gen

Deterministic synthetic traces for tests, benchmarks, and UI demos. No real logs or
model outputs are involved: text comes from small word lists, and numbers from a
seeded random stream.

The output is a directory of JSON files, each a ready-made body for `POST /v1/spans`,
a `spans.jsonl` file with every span on its own line (the expected answer for tests),
and a `manifest.json` that records the settings, the totals, and the twin groups.
**The same seed and flags always give the same bytes.**

## Quick start

```bash
cd ~/tracelake
cargo run -p tracelake-gen -- --out /tmp/traces --traces 200 --twins 5
```

Send the batches to a running server (see the main README for starting it):

```bash
for f in /tmp/traces/batch-*.json; do
  curl -sS http://127.0.0.1:8080/v1/spans -H 'content-type: application/json' -d @"$f"; echo
done
```

Every span uses tenant `acme` and namespace `synthetic` unless `--tenant` and
`--namespace` say otherwise, so a trace is fetched with
`GET /v1/traces/acme/synthetic/<trace_id>`. Trace ids look like `gen42-0000007`
(seed, then trace number); twin traces are `gen42-twin00003-ok`, `gen42-twin00003-fail`, and
`gen42-twin00003-retry`.

If you used `--late-rate`, post the late files only after compacting (see "Late
delivery" below).

Trace ids depend only on the seed and the trace number, so two corpora made with the
same seed but different flags share ids and would merge on the server. Give each
corpus its own `--namespace` (or seed).

For large corpora use `cargo run --release -p tracelake-gen -- ...`. On this desktop a
release build wrote 100,000 traces (1.1 million spans, about 1 GB) in 23 seconds; a
debug build manages about 700 traces a second.

`cargo run -p tracelake-gen -- --help` lists every flag with its default.

## Shapes (`--shape support|coding|rag|mixed`)

`mixed` (the default) picks one of the three for each trace.

**support** — an agent answering a customer:

```
support-agent (agent)
  route-intent (llm)              classifies the message into one of five intents
  kb-search (retriever)           help-center articles
  handle-request (chain)          1..branching tool calls, each:
    select-tool (llm)
    lookup-order / issue-refund / reset-password / ... (tool)
    or, sometimes, a specialist sub-agent (plan-subtask, then its own tool calls)
  draft-reply (llm)
  quality-eval (eval)             helpfulness, correctness scores (--eval-rate)
```

A tool call becomes a specialist sub-agent 25% of the time at the first level, and half
as often at each level below, and never once a trace has 2,000 spans, so deep and wide
settings stay a manageable size (depth 12 with branching 16 gives about a hundred spans
per trace on average; the largest seen in 240,000 such traces had about 900).

**coding** — plan, then edit and test in a loop:

```
coding-agent (agent)
  plan (llm)
  read-files (tool)
  attempt-1 (chain)
    edit (llm) + apply-patch (tool)   once per file, 1..branching files
    run-tests (tool)                  may fail its tests: status error, "3 of 120 tests failed"
    debug-agent (agent)               sometimes, after failing tests: analyze-failure, grep-codebase
  attempt-2 ...                       another attempt after failing tests, up to --max-retries more
  summarize (llm)
  review (eval)                       diff_quality, tests_passed scores
```

Failing tests are part of the normal loop, so a successful coding trace can contain
`run-tests` spans with status `error`. If the tests still fail on the last attempt,
the trace fails: that attempt's chain and the root get status `error`, and the root's
error is "tests still failing after 3 attempts".

**rag** — a retrieval pipeline:

```
rag-pipeline (chain)
  embed-query (llm, text-embedding-3-small)
  retrieve (chain)
    vector-search (retriever)         1..branching indexes searched in parallel
    rerank (retriever, rerank-v3.5)
  generate-answer (llm)
  groundedness-eval (eval)            groundedness, relevance scores
```

Every root span carries `user_id`, `session_id`, `region`, `app_version`, and
`experiment.variant` attributes, plus shape-specific ones (`customer.tier`,
`channel`; `repo`, `language`, `branch`; `corpus`, `index_version`). About 30% of
roots get a `user_feedback` score of 0 or 1. Every span is tagged `synthetic` and
its shape name.

## Knobs

| Flag | Default | Meaning |
|------|---------|---------|
| `--seed N` | 42 | the random seed |
| `--traces N` | 100 | regular traces (twins come on top) |
| `--max-depth N` | 4 | deepest tree, root = 1 (2..12). Wrapper spans and sub-agents appear only when they fit; at 2 every step hangs directly off the root |
| `--branching N` | 3 | largest fan-out (1..16): tool calls per request, files per attempt, indexes searched |
| `--payload-bytes N` | 512 | base text size N, at most 4194304; see the table below for what each step gets |
| `--error-rate P` | 0.01 | chance that a step fails with an error; the trace stops there and its root span gets status `error`. Error rate plus timeout rate must not exceed 1, so `--error-rate 1` needs `--timeout-rate 0` |
| `--timeout-rate P` | 0.01 | chance that a step times out (30 s for tools, 60 s for LLM calls); retried up to `--max-retries` times, then the trace stops |
| `--slow-tool-rate P` | 0.05 | chance that a tool call succeeds but takes 10 to 30 times longer |
| `--max-retries N` | 2 | retries after a timeout, and extra coding attempts after failing tests (0..10) |
| `--models LIST` | `gpt-4o=4,claude-sonnet-4-5=3,gemini-2.5-flash=2,llama-3.1-70b=1` | weighted chat-model mix |
| `--pricing FILE` | built-in table | JSON array of `{"model", "provider", "input_usd_per_mtok", "output_usd_per_mtok", "usd_per_call"}`; adds models or replaces built-in prices |
| `--eval-rate P` | 0.5 | share of traces that end with an eval span carrying scores |
| `--tag TAG` | | extra tag on every span (repeatable) |
| `--attr KEY=VALUE` | | extra attribute on every span; VALUE is read as JSON if it parses (`--attr build=12`, `--attr 'flags=["a"]'`), otherwise as text (repeatable). Keys the generator writes itself (`user_id`, `twin`, `attempt`, ...) are refused |
| `--users N` | 50 | size of the `user_id` pool |
| `--tenant`, `--namespace` | acme, synthetic | where the spans go |
| `--start TIME`, `--window-minutes N` | 2026-11-01T00:00:00Z, 1440 | traces are spread evenly over this window, which must lie between 1970 and 2262 (the server stores nanoseconds) |

Text sizes for `--payload-bytes N` (prompt context is added to the user message; JSON
completions are small and fixed):

| Step | Prompt context | Completion or result |
|------|----------------|----------------------|
| `draft-reply`, `edit` | N | N |
| `summarize` | N | N/2 |
| `analyze-failure` | N/2 | N/2 |
| `plan-subtask` | N/4 | N/4 |
| `select-tool` | N/4 | JSON |
| support tool calls | | N/4 |
| `generate-answer` | 2N | N |
| `route-intent`, `plan` | none | JSON |
| `kb-search` | | N/4 per article |
| `vector-search` | | N/8 per hit |

A **step** is an LLM, tool, or retriever span. Agent and chain spans are containers,
and eval spans never fail. When a step fails for good, every open span above it is
closed with status `error` ("child span span-0006 failed"), and the root span's
`error` is the step's error message (for a coding trace that runs out of attempts, the
message above). Tokens and `cost_usd` are set on successful
model calls; cost is `prompt × input price + completion × output price (+ per-call price)`,
with prices in USD per million tokens.

The built-in prices are illustrative list prices, there to make cost fields realistic
in size; they are not a billing reference. `manifest.json` records the table used.

## Twin traces (`--twins N`)

Each twin group is three traces generated from one seed:

- **baseline** (`-ok`): error and timeout rates forced to zero, so it always finishes
  (the coding shape passes its tests on the last attempt at the latest).
- **failing** (`-fail`): identical to the baseline up to one step, which fails with
  `"<step>: upstream returned HTTP 503 (injected twin failure)"`. The trace stops there,
  so it is the baseline cut short.
- **retry** (`-retry`): the baseline with one extra tool call just before one of its
  tool steps: a failed call of the same tool (`"<step>: upstream returned HTTP 503,
  retrying"`, same input), then a 500 ms pause, then the baseline's call.

What stays identical (apart from `trace_id` and the root's `twin.role`):

- Failing twin: every span that ended before the failing step. The failing step has the
  same span id, name, and start time in both.
- Retry twin: every baseline span is there with the same id and content. Spans that
  start at or after the retried step are shifted later by exactly `retry_shift_ms`
  (the extra call's duration plus the pause); spans that contain it (its parents) end
  that much later; everything before it is unchanged. The extra span's id is the
  retried span's id plus `-retry` (`span-0006-retry`), so no other id moves. It has
  the same parent, name, type, and input as the retried span, and status `error`.
  The extra call is not a step and does not count in `retried_steps`.

Which steps:

- The failing step is chosen from the seed, or with `--twin-fail-step NAME` it is the
  first step with that name. Steps every trace of a shape has: support `route-intent`,
  `kb-search`, `select-tool`, `draft-reply`; coding `plan`, `read-files`, `edit`,
  `apply-patch`, `run-tests`, `summarize`; rag `embed-query`, `vector-search`,
  `rerank`, `generate-answer`.
- The retried step is a tool step chosen from the seed, or with `--twin-retry-step NAME`
  the first tool step with that name (for example support `lookup-order` or
  `create-ticket`; coding `read-files`, `apply-patch`, `run-tests`, or `grep-codebase`
  when a debug agent ran). The RAG shape has no tool
  spans, so its retry twin repeats the `rerank` call instead. Calls that run in
  parallel (RAG's `vector-search`) are never chosen, because the shift would not be
  the same for everything after them.
- A group without the named step (another shape in `mixed`, or a tool this
  conversation did not use) falls back to a seeded random step; the manifest says
  `"requested_step_found": false` (or `requested_retry_step_found`) and the command
  prints a warning.

Every root in a group carries `{"twin": {"group": "...", "role": "baseline" | "failing" | "retry"}}`.
`manifest.json` lists each group with the three trace ids, the failing step (position,
span id, name, error), and the retry (retried step's position, span id and name, the
extra span's id, and `retry_shift_ms`).

## Out-of-order delivery (`--out-of-order`)

Spans are reordered before they are cut into batches: each span moves a seeded random
distance, always fewer than `--shuffle-window` places (default 1000) from where it
would be in order. Spans of one trace end up in different batches, interleaved with
other traces, and children often arrive before their parents. The shuffle is as
reproducible as the rest, and the set of spans is exactly the same as without the flag.
A window of 1 keeps the original order.

## Late delivery (`--late-rate P`)

A share P of the spans is held back in `late-000001.json`, `late-000002.json`, ...
instead of the normal batch files, to send after the server has compacted the rest.
That exercises the hard case: a trace that is partly in compacted segments and partly
in the hot store. Which spans are late depends only on the seed and the span's ids,
so it is the same with or without `--out-of-order`. Roots can be late too.

```bash
cargo run -p tracelake-gen -- --out /tmp/late --traces 200 --late-rate 0.2
# start the server with background compaction off: TRACELAKE_COMPACT_INTERVAL_MS=0
for f in /tmp/late/batch-*.json; do curl -sS http://127.0.0.1:8080/v1/spans -H 'content-type: application/json' -d @"$f"; echo; done
curl -sS -X POST http://127.0.0.1:8080/v1/compact; echo
for f in /tmp/late/late-*.json; do curl -sS http://127.0.0.1:8080/v1/spans -H 'content-type: application/json' -d @"$f"; echo; done
```

Every trace should then read back exactly as in `spans.jsonl`, before and after another
compaction. That second compaction moves the late spans into a new segment, including
those whose keys sort below spans compacted earlier, so a late trace ends up split
across segments; reads merge them. `scripts/live-check.sh` does all of this and checks it (see Tests).

## Output

```
DIR/batch-000001.json   {"spans":[...]}   at most --batch-spans spans (default 1000)
DIR/batch-000002.json                     and --batch-bytes bytes (default 8 MiB, at most 32 MiB,
...                                       the server's request limit)
DIR/late-000001.json    the same, for spans held back by --late-rate (post after compacting)
DIR/spans.jsonl         every span, one JSON object per line, in generation order
DIR/manifest.json       settings, totals, twin groups, and the list of files
```

`spans.jsonl` is the oracle: it holds exactly the spans of all batch and late files,
in the order they were generated (trace by trace), whatever `--out-of-order` and
`--late-rate` did to the batches. Each line is the same JSON as in the batches. Skip
it with `--no-jsonl`.

A span larger than `--batch-bytes` gets a batch file of its own, which is then over the
budget (the manifest lists every file's size). A span that would not fit in the
server's 32 MiB request limit at all stops the run with an error.

Even in order, a trace can be split across two batches at a batch boundary; the server
puts it back together.

The generator refuses to write into a directory that already holds its output;
`--force` deletes the old `batch-*.json`, `late-*.json`, `spans.jsonl`, and
`manifest.json` first and leaves any other file alone.

`manifest.json` has `counts`: traces, spans, traces by shape, spans by status, failed
traces, slow tool spans, retried steps, spans with scores, late spans, total tokens, and
total cost.
Tests can use these as the expected answers. `failed_traces` counts traces whose root
has status `error`; a server search for `"status": "error"` finds more, because it
matches any error span, including failed test runs inside coding traces that succeeded.

## Determinism

- Output depends only on the flags: no clock, no environment, no hash-map ordering.
  The output directory's name is not recorded.
- Randomness comes from a built-in SplitMix64 generator rather than the `rand` crate,
  whose seeded output may change between versions. Only integer arithmetic and exactly
  rounded float operations are used (no `exp`, `ln`, or `powf`), so the numbers should
  be the same on every platform.
- Trace `i` draws from its own stream, so adding traces does not change the content of
  the earlier ones (their start times do change, because the window is divided among
  all traces).
- A change to the generator's code can change the output. The test
  `output_bytes_are_pinned` fails when that happens, so it is a deliberate decision.

## From Rust

```rust
use tracelake_gen::{GenConfig, Shape, generate_all, twin_group};

let config = GenConfig { shape: Shape::Coding, traces: 10, ..GenConfig::default() };
for generated in generate_all(&config) {
    // generated.trace is a tracelake_core::Trace; generated.failure says where it failed.
}
let [baseline, failing, retry] = twin_group(&GenConfig { twins: 1, ..GenConfig::default() }, 0);
```

`write_output(&config, &OutputConfig::new(dir))` writes the same files as the command line.

## Tests

`cargo test -p tracelake-gen` checks: identical bytes for identical settings (in order
and out of order), pinned output, tree shape (single root, parents exist, children inside
their parent's time span, depth and fan-out limits, bounded size), rates, payload size,
tags, attributes and model mix, cost formula, twin equality up to the failing step, the
shuffle distance, batch limits, `--force`, command-line errors, and that every batch is
accepted by the server's own `POST /v1/spans` handler with every trace read back
unchanged, before and after compaction, including late spans posted after compaction.
It also checks the retry twin span by span against its baseline and that
`spans.jsonl` holds exactly the generated spans.

`scripts/live-check.sh` runs the whole flow against a real server process: it builds
both binaries, starts a server on a spare port (`PORT`, default 18090) with a temporary
data folder, generates twins with out-of-order and late batches, posts, compacts, posts
the late spans, checks every trace against `spans.jsonl`, the twin groups,
`GET /v1/namespaces` and a text search, compacts again and re-checks, and prints
`PASS` or `FAIL`. Extra arguments are passed to the generator.

### Search check at 100,000 traces (`scripts/search-check.py`)

`scripts/search-check.py` checks `POST /v1/traces/search` against `spans.jsonl` on a
large corpus. It needs only Python 3 and release binaries:

```bash
cargo build --release -p tracelake-server -p tracelake-gen
python3 tracelake-gen/scripts/search-check.py --server target/release/tracelake-server \
  --gen target/release/tracelake-gen --work /tmp/search-check   # --traces 100000 --port 18340
```

It generates three corpora in `--work` (100,000 mixed traces with twins, errors, timeouts,
scores, out-of-order batches and 2% late spans; a small one for the hot store; one to
ingest while scrolling) and a few hundred hand-made traces for what the generator does not
produce (custom and system span types, several roots, orphans, a parent cycle, unfinished
spans, non-ASCII payloads over 512 bytes, non-string payloads, error text on ok spans,
attributes of several types, more tags). A seeded 40% of the late spans are moved one to
five hours away from their trace, so those traces straddle segments in time.

It then starts the server on a fresh data folder, posts the batches about 100,000 spans at
a time with a compaction after each (about a dozen segments), posts changed copies of 100
spans, deletes 25 traces, posts half the late spans, compacts again, and posts the rest of
the late spans, the hot corpus and more hand-made spans, which stay in the hot store. An oracle computed from the same files (the
derived trace values, filters, sort order and 10,000 total cap of the search contract in
`docs/api.md`) is compared with the server:

- **a.** 50 searches covering every filter, text query and sort: every page through the
  cursor, every field of every row (previews included), `total` and `total_capped`, and
  the same `next_cursor` for the same request.
- **b.** 200 seeded random searches: the whole result (the first 1,000 rows when there
  are more than 10,000) and the totals, to catch segments pruned by mistake; it reports
  how many searches pruned segments.
- **c.** 10,000 results scrolled 100 at a time while another thread posts new traces and
  compacts: every trace that existed when scrolling began appears once, in order.
- **d.** First-page time (limit 50) for 120 varied searches, three rounds, with hot
  spans present: p50, p95, max and the server's memory; passes when p95 is under 300 ms.

Each check prints `PASS` or `FAIL` with the first mismatches, a summary follows (corpus,
segments, hot spans, timings, server memory after loading and at the end), and the exit
status is 1 when any check fails. Options:

- `--checks a,b` runs some of the checks (c runs last because it adds data).
- `--reuse-data` skips loading and starts from the copy of the loaded data that every full
  run saves in `--work`/`data-loaded` (for example to time check d on a new build).
- `--max-server-rss-mb N` (default 3000) stops the server and fails the run if its memory
  goes above N; `--max-load L` (default 4) makes check d wait, up to 30 minutes, until the
  machine's load average is below L, and the load is printed with the timings.
- `--fresh` regenerates the corpus (needed after changing the generator), `--prepare-only`
  only builds the corpus and the oracle, `--self-test` only checks the oracle on hand-worked
  cases.

The corpus and oracle are reused from `--work` when the seed, size and the oracle's code are
unchanged. A 100,000-trace run needs about 5 GB of disk there and 0.8 GB of memory for the
checker, and takes about 30 minutes, most of it loading, compacting and check d.
