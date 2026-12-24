# Benchmarks

Benchmarks are the product contract. A trace database is useful only if a full
trace loads quickly, a filtered list returns the right rows, and text search
finds the prompt. This document records the harness, the datasets, the measured
runs, and the claims the numbers do and do not support.

Three rules apply to every number here:

- Correctness comes first. Each phase checks corpus-derived IDs, ordering,
  summaries, totals, or aggregates as applicable. A fast wrong answer is a
  failed run.
- The dataset shape and store are disclosed next to the result. A number
  without them is not comparable.
- Warm-cache and cold-reader runs are separate. "Cold" in the harness names a
  reader without writable hot data; the object store and OS cache remain shared.

## Competitor reference

These are vendor-published numbers, checked on 2026-06-03. They are not
reproduced here. They set the workload shape, not a like-for-like score.

| Workload | SmithDB | Brainstore | Note |
|---|---|---|---|
| Trace tree load | P50 92 ms / P99 595 ms | Not published in the same shape | Full trace inspection |
| Single run load | P50 71 ms / P99 358 ms | Span load 346 ms at 3.9M traces | One run or span payload |
| Runs filtering | P50 82 ms / P99 434 ms | Not published in the same shape | Status, model, metadata, feedback, tags, time |
| Trace ingestion | P50 630 ms / P99 1.47 s | Write latency 6,984 ms at 3.9M traces | Durable ACK and read-after-write measured separately |
| Full-text search | P50 400 ms / P99 870 ms | 401 ms at 3.9M traces | Prompt, output, error, tool text |
| Threads filtering | P50 131 ms / P95 268 ms | Not published in the same shape | Multi-trace conversations |

Sources:

- https://www.langchain.com/blog/introducing-smithdb
- https://www.braintrust.dev/blog/brainstore-benchmarks
- https://www.braintrust.dev/blog/brainstore-architecture

## Targets

These are the targets the design aims at, not results. A target becomes a
result only when a run in the section below meets it with a disclosed dataset.

| Workload | Target |
|---|---|
| Trace tree load, hot cache | P50 < 75 ms / P99 < 500 ms |
| Trace tree load, cold object store | P50 < 150 ms / P99 < 750 ms |
| Single span load | P50 < 60 ms / P99 < 300 ms |
| Runs filtering | P50 < 65 ms / P99 < 350 ms |
| Recent failed traces, limit 100 | P50 < 75 ms / P99 < 400 ms |
| Full-text search, top 50 | P50 < 300 ms / P99 < 750 ms |
| Threads filtering | P50 < 100 ms / P95 < 220 ms |
| Hydrate 100 matching traces | P50 < 250 ms / P99 < 1 s |
| p95 latency by model or tool | P50 < 100 ms / P99 < 500 ms |
| Cost or tokens by model | P50 < 100 ms / P99 < 500 ms |
| Fresh read-after-write visibility | Visible < 1 s, no compaction wait |
| Trace ingest latency | P50 < 500 ms / P99 < 1.2 s |
| Sustained ingest | > 100k spans/s, stretch > 500k spans/s |
| Compaction | Keeps up with ingest with < 15 min lag |

The measured runs use an in-memory store and therefore do not test the cold
object-store targets.

## Harness

Run the release suite:

```bash
cargo run --release -p tracelake-bench -- --dataset smoke
cargo run --release -p tracelake-bench -- --dataset d1 --traces 1000 --spans 10 --payload 1024
cargo run --release -p tracelake-bench -- --dataset smoke --store env --scorecard target/smoke-env.json
```

`--help` prints all arguments. Parsing is strict: unknown or positional arguments,
unknown datasets and stores, missing values, invalid numbers, and zero sizes are
errors rather than being silently ignored. The default corpus, with no
`--dataset` flag, is 2,000 traces x 10 spans x 2 KiB per payload field. Later
shape flags override a named preset.

| Flag | Meaning |
|---|---|
| `--dataset smoke` | 200 traces, 10 spans, 1 KiB per payload field |
| `--dataset d1` | 10,000 traces, 20 spans, 1 KiB |
| `--dataset d2` | 3.9M traces, 20 spans, 10 KiB |
| `--dataset d3` | 50M traces, 20 spans, 10 KiB |
| `--traces N` | Override the trace count; must be positive |
| `--spans N` | Override spans per trace; must be positive |
| `--payload N` | Override bytes per input and output field; must be positive |
| `--iterations N` | Exact concurrent-search iteration count. Default 20. |
| `--concurrency N` | Concurrent-search workers. Default 4. |
| `--store memory` | Fresh in-memory object and hot stores. This is the default. |
| `--store env` | Use `TRACELAKE_STORE` and its settings |
| `--reuse` | Explicitly permit a non-empty local `TRACELAKE_DATA_DIR`; existing data can corrupt the oracle |
| `--scorecard PATH` | Machine-readable result. Default `target/tracelake-bench-scorecard.json`. |

Without `--reuse`, a local environment store must be new or empty. This prevents
an accidental second run from querying an earlier corpus. It does not clear
remote buckets, OS caches, or an explicitly reused directory.

The generator uses one tenant (`tenant-bench`), one namespace (`default`), four
models and providers, and agent, LLM, tool, retriever, and chain spans. Models
vary within a trace. The deterministic `user_id` mapping is independent of model
parity, with values `user-0` through `user-49`. Every ninth trace has one error
span with `tool timeout after 30s`. Each input and output has a deterministic
trace/span-specific sentence repeated to the requested byte length: token mixtures
vary between spans, while each field remains compressible. Costs and latencies
also vary deterministically. These changes do not alter configured trace, span,
or payload sizes.

The oracle is computed from the generated corpus before any query runs. It
derives exact ordered trace identifiers and summary status/span count for traces
with an error span, traces with `attributes.user_id=user-1`, and traces whose
text contains `timeout`.

Legacy searches are ordered by latest matching span; `search_page` is ordered by
earliest trace start, so their expected orders are derived independently. Every
single-shot search compares the complete returned ID sequence, truncated at the
page limit. `search_page` also checks exact/capped total and `total_capped`.
Every concurrent iteration runs the same exact assertions. A wrong count alone
cannot pass, and neither can a page containing the right number of wrong IDs.

The aggregate oracle derives every model group's exact count, cost sum, and p95
latency, both with and without the path filter. A separate ungrouped, unfiltered
aggregate checks total count and cost. Aggregate execution is synchronous after
compaction; only its execution is inside the recorded timer.

Phases:

1. Ingest the whole corpus directly through `TraceLakeDb::put_spans`.
2. Fetch at most 100 traces from the hot store.
3. Run legacy status and path searches plus `search_page` status and path searches on hot data.
4. Compact once.
5. Create `cold_reader` with no writable hot data and fetch one trace, recording its duration once.
6. Fetch the sample and run legacy status/path/text searches.
7. Distribute exactly `--iterations` legacy status queries across workers, checking every response.
8. Run `search_page_cold`, `path_search_page_cold`, and `text_search_page_cold` using the engine behind HTTP search.
9. Run path-filtered grouped, unfiltered grouped, and unfiltered ungrouped aggregates.

`search_page` phases call `TraceLakeReader::search_page` directly with the same
`SearchRequest` used by `POST /v1/traces/search`; they do not serialize HTTP JSON,
traverse Axum middleware, use a network socket, or include server limiter overhead.
Ingest likewise uses the database API directly, not the HTTP ingest endpoint,
OTLP, or an SDK.

"Cold" identifies the reader, not a cold machine or remote object store. In the
default run a fresh in-memory hot store backs `cold_reader`, while the in-memory
object store and OS page cache remain shared with earlier phases. Environment
mode opens a read-only reader at the same hot path. Thus these runs exclude
remote network latency and do not prove an OS-cache-cold result. A production S3
run also adds object-store GET latency and request cost.

Scorecards retain `commit`, `dataset`, `store`, and `results`, and add `dirty`,
UTC `timestamp_utc`, `build_profile`, OS, architecture, CPU, memory, logical CPU
count, concurrency options, and a store/cache description. Fetch timing divides
by the actual number sampled, including datasets smaller than 100 traces. Use a
unique scorecard path to preserve earlier runs.

## Measured runs

### 2026-12-24, GA-readiness harness, fresh baseline

Commit `ae84029` plus the uncommitted GA-readiness changes (the scorecards
record `dirty: true`). Machine: Apple M3, 8 GiB RAM, Darwin 24.4, arm64,
release profile, in-memory object store, with other work on the machine
(load average around 6 to 8 during the runs). "Cold" means a fresh reader
with an empty hot store and shared in-memory object store; it is not a cold
S3 or OS-cache-cold measurement.

Harness oracle: exact ordered trace IDs, summaries and totals for every
search; exact IDs/order for the concurrent phase; exact group counts, sums,
and approximate p95 (within a 5% / 1 ms band, matching the documented
approximate-percentile contract) for the span aggregates.

**Smoke, 200 traces x 10 spans, 1024 B payload fields, three runs**
(scorecards `target/ga-fresh-smoke-r{1,2,3}.json`; values are the median of
the three runs, with all three in parentheses):

| Phase | Median | Runs |
|---|---|---|
| ingest (direct `put_spans`) | 21,063 spans/s | 20,269; 21,063; 21,677 |
| compact | 7,299 spans/s | 5,808; 7,299; 7,953 |
| fetch_hot | 81 us/trace | 51; 81; 117 |
| fetch_cold_first | 0.3 ms | 0.2; 0.3; 0.3 |
| fetch_cold_warm | 61 us/trace | 52; 61; 109 |
| search_hot (legacy engine) | 14.8 ms | 9.4; 14.8; 17.6 |
| search_cold (legacy engine) | 5.5 ms | 4.5; 5.5; 7.7 |
| search_page_hot | 3.7 ms | 3.5; 3.7; 5.3 |
| search_page_cold | 0.7 ms | 0.6; 0.7; 1.5 |
| path_search_page_cold | 0.2 ms | 0.2; 0.2; 0.3 |
| text_search_page_cold | 3.3 ms | 2.6; 3.3; 4.9 |
| text_search_cold (legacy engine) | 134.4 ms | 128.9; 134.4; 199.8 |
| search_concurrent p50 / p95 | 4.9 / 6.8 ms | 4.3-8.2; 5.2-9.7 |
| aggregate_spans (path-filtered, 4 groups) | 16.7 ms | 7.2; 16.7; 25.1 |
| aggregate_spans_unfiltered_grouped (4 groups, 2000 spans) | 8.4 ms | 6.6; 8.4; 10.8 |
| aggregate_spans_unfiltered (2000 spans) | 6.0 ms | 4.7; 6.0; 7.1 |

**D1 subset, 1,000 traces x 10 spans (10,000 spans), 1024 B payload fields**
(scorecard `target/ga-fresh-d1.json`, single run, fewer iterations):

| Phase | Result |
|---|---|
| ingest (direct `put_spans`) | 61,457 spans/s (163 ms for 10,000 spans) |
| compact | 14,348 spans/s (697 ms, 1 segment) |
| fetch_hot | 85 us/trace |
| fetch_cold_first | 0.3 ms |
| fetch_cold_warm | 53 us/trace |
| search_page_hot | 5.1 ms (100 of 112, exact IDs/order) |
| search_page_cold | 3.5 ms (100 of 112, exact IDs/order) |
| path_search_page_hot | 23.4 ms (20 of 20) |
| path_search_page_cold | 1.6 ms (20 of 20) |
| text_search_page_cold | 3.8 ms (100 of 112) |
| search_concurrent p50 / p95 | 16.9 / 19.9 ms, 10 exact iterations, concurrency 2 |
| aggregate_spans (path-filtered, 4 groups, 200 spans) | 12.2 ms |
| aggregate_spans_unfiltered_grouped (4 groups, 10,000 spans) | 15.3 ms |
| aggregate_spans_unfiltered (10,000 spans) | 8.5 ms |

`fetch_cold_first` is 0.2-0.3 ms on both corpora after the decoded
trace-pack metadata and bloom caches; the metadata cache removes the pack
HEAD/header/directory reads for repeated fetches, and the bloom cache removes
repeated `.bloom` GETs. The legacy `search_traces` text engine is slower than
the production `search_page` engine because it rechecks text against the
merged live copy of every candidate trace.

### 2026-12-24, external OTel GenAI OTLP benchmark

`benchmark/otel-genai-otlp/` is a repo-local benchmark protocol built on the
OpenTelemetry GenAI semantic conventions and OTLP/HTTP. It exports a
deterministic corpus of 1,000 agent traces x 10 spans (10,000 spans, 1 KiB
payload fields, 111 failing traces) as 167 OTLP/JSON batches of 64 spans to a
fresh release server, then checks exact oracles for recency, failed-trace
search, full-text search, full trace fetch, span aggregates (count, token and
cost sums, approximate p95), compaction, and a 10 s mixed workload. Script,
metric definitions, and commands are in
[benchmark/otel-genai-otlp/README.md](../benchmark/otel-genai-otlp/README.md).
The same server version and host as above; scorecard
`target/otel-genai-benchmark.json`, all oracle checks passed.

| Phase | Result |
|---|---|
| OTLP ingest (167 requests, 64 spans each, concurrency 4; HTTP JSON decode+mapping+storage) | 2,230 spans/s; request p50 102 ms, p95 111 ms; 0 rejected |
| Freshness (ACK to complete read of a trace written last) | 3.6 ms |
| Compaction after ingest | 2 passes, 1 segment, 2.89 s |
| fetch (50 traces, one pass) | median 0.66 ms, p95 0.99 ms |
| recent search (limit 100) | median 2.3 ms |
| failed search (status=error, paginated, 111 traces) | median 2.75 ms |
| text search (`timeout`, paginated, 111 traces) | median 3.6 ms |
| aggregate by model (count/sum/p95 over 10,000 spans) | median 30.9 ms |
| mixed 10 s, concurrency 4 (40% fetch, 20% recent, 20% failed, 10% text, 10% aggregate) | 430 req/s, 0 errors; overall p50 3.4 ms, p95 35 ms, p99 72 ms |

OTLP ingest is dominated by JSON decode, mapping, and per-span storage; it
is not an SDK-exporter end-to-end latency and does not claim durable S3
latency. The server answers 503 with `Retry-After: 5` when all four decode
slots are busy; a client with more than four concurrent exporters retries
like an OTel exporter.

### 2026-12-20, filtered span aggregation column fast path

Commit `30ec3a6` on `perf/filtered-aggregation`, baseline `18bb21a`.
Machine: Apple M3, 8 GiB, macOS Darwin 24.4.0 arm64, release build. Store:
in-memory object store. Cache state: fresh cold reader with an empty hot
store and no local pack cache; summary and path metadata caches may be warm
from earlier search phases in the same benchmark process. The machine was
shared with other builds, so the first process in each group paid cold
code-page faults; the table reports the median of three alternating runs
and names all three values. After scorecards were written before the commit,
so their `commit` field records the workspace head `18bb21a`; the measured
source is `30ec3a6`.

Before: filtered aggregation decoded trace packs for matching traces and
built a temporary span Parquet batch. After: a single span-scoped predicate
over an indexed `attributes.*` path uses the path index to name candidate
trace ids, then reads only requested columns and candidate rows from the
segment `.columns` Parquet file. Hot copies, multi-segment traces, and
predicates needing span attributes (root/all/trace/text/contains/negation)
keep the exact pack hydration fallback.

| Corpus | Baseline `aggregate_spans` | After | Change |
|---|---|---|---|
| Smoke, 200 traces x 10 spans, 1 KiB payload fields | 6.84 ms (191.35, 5.60, 6.84) | 5.97 ms (20.65, 5.97, 5.69) | -12.7% |
| Scaled D1, 1,000 traces x 10 spans, 1 KiB payload fields | 6.53 ms (14.00, 6.51, 6.53) | 6.36 ms (6.33, 7.81, 6.36) | -2.6% |

Both oracles passed: the baseline checks the group count; the after harness
also checks exact span counts (40 smoke, 200 D1) and aggregate cost. The
integration test `indexed_filter_reads_columns_not_packs_or_unrelated_segments`
deletes trace packs and the unrelated segment's column file and still returns
the exact two spans, proving matching trace filtering does not decode payloads
or read unrelated segment columns.

Commands:

```bash
cargo run --release -p tracelake-bench -- --dataset smoke
cargo run --release -p tracelake-bench -- --dataset d1 --traces 1000 --spans 10 --payload 1024
```

The limiter is DataFusion setup and planning, not trace-pack I/O, on this
small in-memory corpus. Warm profile of the after path on D1: candidate lookup
0.53 ms, context/table registration 0.93 ms, SQL planning plus collection
4.41 ms. The 2% selectivity (4/200 and 20/1,000 traces) keeps the old pack
path's temporary batch tiny and its payloads repetitive/compressible, so the
column scan's win is modest; larger payloads or more matching trace blocks
shift the balance toward avoiding pack decode. The fast path also bounds
literal candidate lists at 128 trace ids and falls back to pack hydration for
the cases above to keep exact visible-trace filter semantics.

### 2026-11-21, current build

Commit `31354dc` on `main`. Machine: Apple Silicon, macOS. Release build.
In-memory object store. Other work was running on the machine, so absolute
times are inflated; ratios hold.

Smoke corpus, 200 traces x 10 spans, 1 KiB per payload field, about 5 MB
serialized:

```text
ingest:                  94.7 ms    21,123 spans/s
compact:                893.5 ms     2,238 spans/s, 1 segment
fetch_cold_first:       192 us      10 spans
fetch_hot:               56 us/trace
fetch_cold_warm:         51 us/trace
search_hot:              9.0 ms     23 traces
search_cold:            10.4 ms     23 traces
search_concurrent:      p50 11.1 ms, p95 15.1 ms, p99 16.1 ms
path_search_hot:         8.8 ms     4 traces
path_search_cold:      390 us       4 traces
text_search_cold:       14.2 ms     23 traces
aggregate_spans:        19.2 ms     1 group
```

Scaled D1 subset, 1,000 traces x 10 spans, 1 KiB per payload field, about 26 MB
serialized:

```text
ingest:                 70.2 ms    142,442 spans/s
compact:               921.0 ms     10,858 spans/s, 1 segment
fetch_cold_first:      138.9 us     10 spans
fetch_hot:              44 us/trace
fetch_cold_warm:        54 us/trace
search_hot:             38.5 ms     100 of 112 traces (limit 100)
search_cold:            37.2 ms     100 of 112 traces
search_concurrent:      p50 46.0 ms, p95 65.4 ms, p99 67.9 ms
path_search_hot:        40.7 ms     20 traces
path_search_cold:        1.3 ms     20 traces
text_search_cold:       85.5 ms     100 of 112 traces
aggregate_spans:         6.6 ms     1 group
```

What the numbers show:

- A hot fetch is tens of microseconds. A compacted fetch is the same order,
  because it reads one trace block, not the whole pack. The first compacted
  fetch varies with cache state: the scorecard runs recorded 93 ms and 376 ms
  on a cold pack cache, while the warm-cache runs in these tables recorded a
  few hundred microseconds.
- A path filter on compacted data is much cheaper than a structural search. The
  path index returns 20 candidate trace ids; only those traces are read.
- The hot path filter is slower than the cold one. It scans the hot spans
  directly; there is no hot path index.
- A structural search still reads the whole pack for each matching segment.
  Its cost follows segment size. The time filter and path index are what keep
  it bounded.
- Text search over a 26 MB segment costs about 85 ms for 100 traces. The index
  is unpacked and opened per segment per query.

### 2026-11-16, production-shaped suite

The harness gained named presets, an exact oracle, an external-store mode, and
a scorecard. Scaled D1 subset, release build, in-memory store:

```text
dataset: 1,000 traces x 10 spans = 10,000 spans, 1 KiB per payload field, ~26 MB
oracle: 112 failed traces, 20 user-1 traces, 112 text matches, 1 aggregate group
ingest: 64 ms (155k spans/s)
compact: 518 ms (19.3k spans/s)
fetch_hot: 43 us/trace
fetch_cold_warm: 68 us/trace
search_cold (status=error): 43.4 ms, 100 of 112 traces
search_concurrent (10 iterations, concurrency 4): p50 52.9 ms, p99 61.6 ms
path_search_cold (attributes.user_id=user-1): 1.3 ms, 20 traces
text_search_cold ("timeout"): 39.7 ms, 100 of 112 traces
aggregate_spans (group by model, path-filtered): 7.0 ms, 1 group
```

The same smoke corpus ran against a local filesystem store through
`--store env` and completed every phase. A MinIO run uses the same mode; a live
MinIO run is not recorded here.

### 2026-11-15, path filter run

Small smoke run, same machine and in-memory store, release build:

```text
dataset: 200 traces x 10 spans = 2,000 spans, 1 KiB per payload field, ~5 MB
ingest: 110 ms (18.1k spans/s)
compact: 377 ms (5.3k spans/s)
fetch_hot: 83 us/trace
fetch_cold_warm: 74 us/trace
search_cold (status=error): 9.8 ms, 23 traces
search_concurrent (20 iterations, concurrency 4): p50 8.4 ms, p95 10.3 ms, p99 10.4 ms
path_search_hot (attributes.user_id=user-1): 11.5 ms, 4 traces
path_search_cold (attributes.user_id=user-1): 484 us, 4 traces
text_search_cold ("timeout"): 10.9 ms, 23 traces
aggregate_spans (group by model, path-filtered): 19.2 ms, 1 group
```

### 2026-10-31, range-read fix

Before the fix, a cold fetch read and checksummed the entire segment pack. The
cost was linear in pack size and independent of trace size:

| Corpus | Pack size | Cold fetch per trace |
|---|---|---|
| 100 traces | 4 MB | 1.15 ms |
| 500 traces | 23 MB | 5.1 ms |
| 1,000 traces | 46 MB | 9.9 ms |

The fix added a per-block CRC to the pack directory and changed fetch to three
range reads: header, directory, and the one block. After the fix:

| Corpus | Pack size | Cold fetch per trace |
|---|---|---|
| 100 traces | 4 MB | 160 us |
| 1,000 traces | 46 MB | 135 us |

That is about 60 times faster at 46 MB, and the cost now follows the trace.
A unit test pins the corruption behavior: a bad block is reported even when the
whole-pack footer has been restamped.

## Record and schema workloads

### Schema tour

`cargo run --release -p schema-tour` exercises two span path schemas and two
record table schemas in one process. Timings are the p50 and p95 of 15
iterations after compaction.

| Scenario | Phase | p50 | p95 | Oracle |
|---|---|---|---|---|
| support-agent | span ingest | 185 ms | 185 ms | 1,800 spans |
| coding-agent | record ingest | 205 ms | 205 ms | 520 records |
| all | compact | 809 ms | 809 ms | 2 span segments, 2 record segments |
| support-agent | search status=error | 6.2 ms | 12.0 ms | 24 traces |
| support-agent | path filter + rollup projection | 1.5 ms | 1.6 ms | 15 traces |
| support-agent | attribute text filter | 5.4 ms | 6.8 ms | 64 traces |
| support-agent | aggregate by region | 4.7 ms | 5.6 ms | 3 regions |
| coding-agent | repo filter + sum rollup | 2.1 ms | 9.2 ms | 50 traces |
| coding-agent | declared text path | 6.0 ms | 11.4 ms | 75 traces |
| coding-agent | aggregate lines by repo | 3.7 ms | 6.1 ms | 3 repositories |
| rag-documents | typed range query | 0.9 ms | 3.2 ms | 40 records |
| code-reviews | typed boolean query | 0.2 ms | 1.7 ms | 80 records |
| rag-documents | aggregate by source | 2.4 ms | 3.5 ms | 3 sources |

The scorecard is `target/schema-tour-benchmark.json`. It records the declared
paths, materialized columns, text paths, rollups, table fields, and every
result row.

### Record queries

Ten segments of 1,000 records each, about 2.4 KB per record, in-memory object
store, release build, machine under load. Median of five alternating runs:

| Query | Median | Range |
|---|---|---|
| All 17 fields, no filter | 208 ms | 194 to 210 ms |
| 2 fields, no filter | 33 ms | 31 to 33 ms |
| 2 fields, filter matching every segment | 32 ms | 30 to 35 ms |
| 2 fields, filter pruning 9 of 10 segments | 2.7 ms | 2.6 to 3.0 ms |
| Point lookup (bloom over 10 segments, one pack read) | 0.67 ms | 0.60 to 1.00 ms |

The limiter is JSON decoding and allocation, not object-store I/O, because the
store is in memory. Pruning removes whole pack reads, so it cuts both decoding
and I/O. Projection skips the JSON parse of fields nobody asked for. With S3,
add one GET per scanned pack.

## What is not measured

- Full D2 (3.9M traces) and D3 (50M traces). The presets exist; the runs need
  machines this project has not used.
- A cold S3 or GCS run with network latency, request cost, and cache behavior.
  The S3 code path has been exercised against an S3-compatible emulator, not
  benchmarked at scale.
- Threads filtering. The API has no thread field yet.
- OTLP/SDK exporter end-to-end ingest and HTTP transport/middleware overhead for the
  `tracelake-bench` phases. Search phases call the production `search_page` query
  engine directly, not its HTTP endpoint; ingest calls `put_spans` directly. The
  separate OTel GenAI OTLP benchmark above exercises the HTTP OTLP endpoint and the
  HTTP query endpoints.
- Cache hit rate, object-store operation counts, CPU, memory, and storage
  amplification per file kind.
- Compaction throughput at sustained ingest. The runs above compact a fixed
  corpus once.
- Cross-process read-after-write freshness. The hot fetches run in the writing
  process; the read-only reader path is not measured.
- Tail latency under mixed concurrent workloads. The concurrent phase runs one
  query shape.

An earlier benchmark plan listed W1 through W10 and D1 through D5. The harness
implements the phases above, not that full plan. Treat the missing rows as open
work, not as passing tests.

## Reporting rules

A published result includes:

- The commit and whether the source tree was dirty.
- The UTC timestamp, build profile, OS/architecture, CPU, memory, and concurrent load caveat.
- The dataset shape. The generator is deterministic and has no seed flag.
- The store and whether it is memory, local disk, or remote.
- The reader and cache state, including what was fresh and what remained shared.
- The oracle and whether exact IDs/order, summaries, totals, and aggregates passed.
- The measurement path: direct database/query API versus an HTTP/SDK endpoint.
- The unit and actual sample/iteration counts. "100 traces" is not "100 traces per second."
- The competitor number with its source and date.

Single runs are diagnostic, not distribution estimates. When reporting medians,
name the number of runs and preserve each run's scorecard; do not present direct
in-memory engine measurements as HTTP end-to-end or remote-cold results.

Do not claim TraceLake beats SmithDB or Brainstore unless the workload shape
matches, the dataset scale is disclosed, correctness passed, and warm and cold
behavior are separated. The competitor table is reference, not a result.

## Reproduce

```bash
cargo run --release -p tracelake-bench -- --dataset smoke --iterations 5 --concurrency 2 --scorecard target/ga-audit-smoke.json
cargo run --release -p tracelake-bench -- --dataset d1 --traces 1000 --spans 10 --payload 1024 --iterations 5 --concurrency 2 --scorecard target/ga-audit-d1-subset.json
cargo run --release -p tracelake-bench -- --dataset smoke --store env --scorecard target/smoke-env.json
cargo run --release -p schema-tour
```

The output states the dataset shape, elapsed time, rate, exact correctness result,
and scorecard path. Keep the scorecard with any result you publish. Scorecards
record source dirtiness but do not identify the contents of uncommitted changes.
