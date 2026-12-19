# Benchmarks

Benchmarks are the product contract. A trace database is useful only if a full
trace loads quickly, a filtered list returns the right rows, and text search
finds the prompt. This document records the harness, the datasets, the measured
runs, and the claims the numbers do and do not support.

Three rules apply to every number here:

- Correctness comes first. Each phase asserts a count derived from the corpus.
  A fast wrong answer is a failed run.
- The dataset shape and store are disclosed next to the result. A number
  without them is not comparable.
- Warm-cache and cold-cache runs are separate. "Cold" in the harness means a
  fresh hot store, not a cold object-store connection.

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

Run the suite:

```bash
cargo run --release -p tracelake-bench -- --dataset smoke
cargo run --release -p tracelake-bench -- --dataset d1 --traces 1000 --spans 10 --payload 1024
cargo run --release -p tracelake-bench -- --dataset smoke --store env
```

The default corpus, with no `--dataset` flag, is 2,000 traces x 10 spans x
2 KiB per payload field. A named preset replaces that shape.

| Flag | Meaning |
|---|---|
| `--dataset smoke` | 200 traces, 10 spans, 1 KiB per payload field |
| `--dataset d1` | 10,000 traces, 20 spans, 1 KiB |
| `--dataset d2` | 3.9M traces, 20 spans, 10 KiB |
| `--dataset d3` | 50M traces, 20 spans, 10 KiB |
| `--traces N` | Override the trace count |
| `--spans N` | Override spans per trace |
| `--payload N` | Override bytes per input and output field |
| `--iterations N` | Concurrent-search iterations. Default 20. |
| `--concurrency N` | Concurrent-search workers. Default 4. |
| `--store memory` | In-memory object store. This is the default. |
| `--store env` | Use `TRACELAKE_STORE` and its settings |
| `--scorecard PATH` | Machine-readable result. Default `target/tracelake-bench-scorecard.json`. |

The generator uses one tenant (`tenant-bench`), one namespace (`default`), two
models, and `user_id` values `user-0` through `user-49`. Every ninth trace has
one error span with the text `tool timeout after 30s`. Input and output payloads
repeat realistic sentences, so the text index has real terms to tokenize.

The oracle is computed from the generated corpus before any query runs. It
records:

- Traces with an error span.
- Traces with a span whose `attributes.user_id` is `user-1`.
- Traces whose text contains `timeout`.
- Model groups among the `user-1` traces.

Every single-shot search phase compares its result count to `min(oracle, limit)`.
The concurrent phase reports latency only. The aggregate compares its group
count exactly. A mismatch fails the run.

Phases, in order:

1. Ingest the whole corpus in one batch.
2. Fetch 100 traces from the hot store.
3. Search `status=error` on the hot store.
4. Search `attributes.user_id=user-1` on the hot store.
5. Compact.
6. Fetch one trace from a fresh empty hot store.
7. Fetch 100 traces from that reader.
8. Search `status=error` on the compacted data.
9. Run concurrent searches.
10. Search the path filter on the compacted data.
11. Search `timeout` through the text index.
12. Aggregate spans grouped by model with the path filter.

"Cold" here means a reader with no hot data. In the default run the object store
is still in memory, so the timings exclude network latency. A production S3 run
adds one or more GETs per range, roughly 20 to 80 ms each on a cold connection.

## Measured runs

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
- OTLP and SDK ingest.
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

- The commit.
- The dataset shape. The generator is deterministic and has no seed flag.
- The store and whether it is memory, local disk, or remote.
- The cache state and how it was cleared.
- The oracle and whether it passed.
- The unit. "100 traces" is not "100 traces per second."
- The competitor number with its source and date.

Do not claim TraceLake beats SmithDB or Brainstore unless the workload shape
matches, the dataset scale is disclosed, correctness passed, and warm and cold
behavior are separated. The competitor table is reference, not a result.

## Reproduce

```bash
cargo run --release -p tracelake-bench -- --dataset smoke
cargo run --release -p tracelake-bench -- --dataset d1 --traces 1000 --spans 10 --payload 1024
cargo run --release -p tracelake-bench -- --dataset smoke --store env
cargo run --release -p schema-tour
```

The output states the dataset shape, elapsed time, rate, a correctness count
derived from the corpus, and the scorecard path. Keep the scorecard with any
result you publish.
