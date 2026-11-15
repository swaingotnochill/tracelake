# Performance review

Reviewed on 2026-10-31 with `tracelake-bench`. The review found one defect worth
fixing immediately: a cold trace fetch cost grew with segment size instead of
trace size. It is fixed.

## Method

- Hardware: Apple Silicon, 8 cores, macOS, load average about 10 during the runs
  because other work was running. Absolute times are inflated; ratios hold.
- Build: `--release`.
- Store: in-memory object store, so timings include serialization, decoding,
  indexing, and range copies. They exclude network latency. A production S3 run
  adds one GET per range, roughly 20 to 80 ms on a cold connection.
- Dataset: 1,000 traces by 10 spans, 2 KB payload per input and output field,
  about 46 MB serialized.
- Each run executes every phase once, in order, and each phase asserts its row
  and trace counts, so a timing cannot describe work that did not happen.
- Three runs: 2026-10-31, same binary, same machine.

## Results

| Phase | Median | Range |
|-------|--------|-------|
| Ingest, one batch | 176 ms, 56.9k spans/s | 174 to 275 ms |
| Compact (pack, bloom, stats, Tantivy, Parquet) | 957 ms, 10.4k spans/s | 921 to 1,008 ms |
| Fetch cold, first trace | 0.36 ms | 0.24 to 0.39 ms |
| Fetch cold, warm loop | 169 us per trace | 160 to 171 us |
| Fetch hot | 153 us per trace | 153 to 165 us |
| Search cold, status filter | 123 ms for 100 traces | 118 to 135 ms |
| Text search cold | 122 ms for 100 traces | 113 to 123 ms |
| Aggregate spans, group by model | 10.9 ms | 9.9 to 36.6 ms |

The aggregate range is wide because the first run paid one-time setup. The
suite's own correctness counts: 6 matching traces found by the status search
with a 100-trace limit, 2 model groups in the aggregate.

## The defect and the fix

Before the review, a cold fetch read and checksummed the entire segment pack. A
46 MB pack took 9.9 ms per trace. Scaling the corpus confirmed the limiter:

| Corpus | Pack size | Cold fetch per trace |
|--------|-----------|----------------------|
| 100 traces | 4 MB | 1.15 ms |
| 500 traces | 23 MB | 5.1 ms |
| 1,000 traces | 46 MB | 9.9 ms |

The cost was linear in pack size and independent of trace size, which is exactly
wrong for the primary query.

The fix has two parts. Each trace block now carries its own CRC32 in the pack
directory, and `TracePackWriter::read_trace` fetches three ranges instead of the
whole object: the header, the directory, and the one block that holds the trace.
The block checksum is verified after the range read. A corrupted block is
reported even when the whole-pack footer has been restamped, which a unit test
pins.

After the fix, the same fetch is 0.14 to 0.17 ms and does not grow with the pack:

| Corpus | Pack size | Cold fetch per trace (after) |
|--------|-----------|------------------------------|
| 100 traces | 4 MB | 160 us |
| 1,000 traces | 46 MB | 135 us |

That is about 60 times faster at 46 MB, and the cost now follows the trace.

## Remaining limits

- **Search reads whole packs.** A structural search decodes every matching
  segment pack, so its cost follows segment size. Pruning by stats and time is
  what keeps it bounded. Column files and per-field indexes would remove this.
- **Compaction is single-threaded but bounded.** The server runs it on an
  interval and on `POST /v1/compact`, under one process-local gate. It compacts
  only keys above the namespace watermark and deletes those hot keys, so repeat
  runs do no work. A pass publishes at most `TRACELAKE_COMPACT_MAX_SEGMENTS`
  segments, and each segment is split at a trace boundary at
  `TRACELAKE_COMPACT_MAX_SPANS` spans. One oversized trace still becomes one
  oversized segment.
- **Text search over hot data uses a base index plus deltas.** New spans build a
  small delta; an updated or removed span rebuilds the base. Deltas are capped
  at 8 indexes or 10,000 spans. The benchmark's text search runs after
  compaction, so it measures the segment index, not the hot cache.
- **Attribute text is indexed as JSON.** A single-token `attributes.*` path
  predicate can use the segment JSON index when the path is declared
  `full_text_search: true` (or every attribute, when no schema exists);
  multi-token and non-attribute paths scan exact spans. `text_query` still
  searches the fixed name/input/output/error fields.
- **Filtered span aggregation reads packs.** With a path filter, aggregation
  collects matching traces through the path index and builds a temporary
  Parquet batch, so it does not use the segment column files. Unfiltered
  aggregation still reads the columns. Record and span aggregation include hot
  rows and deduplicate a hot/compacted pair by primary key, with the hot row
  winning.
- **Path filters use a single-path range read.** A single span-scoped predicate
  prunes segments from manifest bounds, reads the segment's `.pathdir`, one
  `.paths` entry, and the trace mapping, then reads only matching traces from
  the pack. Composite and trace-scoped predicates decode the whole `.paths`
  object; segments written before `.pathdir` still take that path.
- **Path filters fall back for root, all, trace, and negated predicates.** The
  span path index cannot answer a whole-trace condition, so those segments are
  read from the pack and filtered exactly.
- **Trace packs are block-compressed.** Version 3 packs frame each trace block
  with a codec byte and store it as Zstd when that makes the block smaller;
  blocks under 256 bytes stay raw. A block's CRC covers the codec byte and the
  stored payload, so corruption is detected before decompression. Version 2
  packs still decode.
- **Pack storage is tiered.** Each segment carries a `hot`, `warm`, or `cold`
  tier. `TRACELAKE_PACK_CACHE` keeps fetched hot and warm blocks on local disk;
  cold blocks always read object storage. The cache is disposable and keyed by
  pack path and trace id, so a lost cache only costs a refetch.
- **Rate limiting is opt-in.** `TRACELAKE_TENANT_RATE` caps reads and ingest
  per tenant per second.

## Path filter run (2026-11-15)

Small smoke run of the custom-path features, same machine and in-memory store,
release build:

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

The cold path search is faster than the structural search because the path
index returns four candidate trace ids and only those traces are range-read from
the pack. This is a smoke run: 2,000 spans, one segment, no concurrency, and no
cold object-store latency. It is not a production benchmark.

## Production-shaped suite (2026-11-16)

The harness now has named dataset presets, an exact oracle, an external-store
mode, and a machine-readable scorecard.

- `--dataset smoke` keeps the 200-trace smoke shape.
- `--dataset d1` is 10K traces x 20 spans x 1 KiB payload (200K spans).
- `--dataset d2` is 3.9M traces x 20 spans x 10 KiB payload (78M spans).
- `--dataset d3` is 50M traces x 20 spans x 10 KiB payload (1B spans).
- `--traces`, `--spans`, and `--payload` override a preset, so a laptop can run
  a disclosed subset of D1 rather than claiming full-scale results.
- `--store memory` (default) uses the in-memory object store; `--store env`
  uses `TRACELAKE_STORE`, `TRACELAKE_BUCKET`, `TRACELAKE_ENDPOINT`,
  `TRACELAKE_PREFIX`, and `TRACELAKE_DATA_DIR`, including MinIO through an S3
  endpoint.
- Every search compares its result count to an oracle computed from the
  generated corpus; the aggregate checks its exact group count.
- `--scorecard path.json` writes commit, dataset shape, store, every phase with
  its unit and oracle, and the SmithDB/Brainstore reference numbers.

Scaled D1 subset, release build, in-memory store:

```text
dataset: 1,000 traces x 10 spans = 10,000 spans, 1 KiB per payload field, ~26 MB
oracle: 112 failed traces, 20 user-1 traces, 112 text matches, 1 aggregate group
ingest: 64 ms (155k spans/s)
compact: 518 ms (19.3k spans/s)
fetch_hot: 43 us/trace
fetch_cold_warm: 68 us/trace
search_cold (status=error): 43.4 ms, 100 of 112 traces (query limit 100)
search_concurrent (10 iterations, concurrency 4): p50 52.9 ms, p99 61.6 ms
path_search_cold (attributes.user_id=user-1): 1.3 ms, 20 traces
text_search_cold ("timeout"): 39.7 ms, 100 of 112 traces
aggregate_spans (group by model, path-filtered): 7.0 ms, 1 group
scorecard: target/benchmark-d1-scaled.json
```

The same smoke corpus against a local filesystem object store through
`--store env` (`TRACELAKE_STORE=local`) completed every phase and wrote its own
scorecard, which exercises the non-memory store path. A MinIO run uses the same
`--store env` mode; start MinIO first, for example:

```bash
docker run -p 9000:9000 minio/minio server /data
TRACELAKE_STORE=s3 TRACELAKE_BUCKET=tracelake TRACELAKE_ENDPOINT=http://127.0.0.1:9000 \
  TRACELAKE_REGION=us-east-1 AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  cargo run --release -p tracelake-bench -- --dataset smoke --store env
```

A live MinIO run is not recorded here because the Docker daemon was unavailable
on the recording machine.

## Schema tour example (2026-11-16)

`cargo run --release -p schema-tour` exercises two span path schemas and two
record table schemas in one process. Each query compares its count to a corpus
oracle; timings are the p50 and p95 of 15 iterations after compaction.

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

The scorecard is written to `target/schema-tour-benchmark.json` and records the
declared paths, materialized columns, text paths, rollups, table fields, and
every result row.

## Reproduce

```bash
cargo run --release -p tracelake-bench -- --dataset smoke
cargo run --release -p tracelake-bench -- --dataset d1 --traces 1000 --spans 10 --payload 1024
cargo run --release -p tracelake-bench -- --dataset smoke --store env
```

The output states the dataset shape, the elapsed time, the rate, a correctness
count derived from the corpus, and the scorecard path.
