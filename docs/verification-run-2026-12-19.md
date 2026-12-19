# Verification run: 2026-12-19

Production-readiness verification of TraceLake on branch
`verify/production-readiness`, based on commit
`18bb21a7623cf9906beb9a7ef94e0a0ddaa7c21d`. The session started on 2026-12-19
IST and finished after midnight IST on 2026-12-20.

## Environment

- Apple M3 (arm64), 8 GB RAM, macOS 15.4.1 (24E263)
- rustc 1.99.1 / cargo 1.99.1
- Kani 0.68.0, CBMC 6.11.0
- cargo-audit 0.22.2
- Python 3.13.12
- Docker 27.4.0 (Docker Desktop)
- Bounded jobs: `-j 2` for cargo builds/tests, `CARGO_BUILD_JOBS=1` for Kani.
  The host was shared with other workstreams during the first part of the run,
  so wall times are inflated; timings below are the observed values.

## Summary

| Check | Result |
|---|---|
| `cargo fmt --check` | PASS (exit 0) |
| `cargo clippy --workspace --all-targets -- -D warnings` | PASS (exit 0) |
| `cargo test --workspace` | PASS after fixes: 941 passed, 0 failed, 5 ignored (40 test binaries + 7 doc-test blocks) |
| `cargo audit` | PASS after lockfile update: 0 vulnerabilities, 25 allowed warnings; 5 exceptions in `.cargo/audit.toml` still apply |
| `cargo kani` (bounded harness selection) | PASS: 7/7 core harnesses + 4/4 query prune harnesses verified; full suite not run |
| `schema-tour` | PASS: exit 0, all span/record query oracles verified |
| Benchmark `smoke` | PASS: all corpus-derived oracles matched, scorecard saved |
| Benchmark `scaled D1 subset` | PASS: all corpus-derived oracles matched, scorecard saved |
| `python3 site/build.py` | PASS: exit 0, 28 HTML pages, 0 broken local links |
| Chaos `selftest` | PASS: 8/8 runs |
| Chaos `failpoints` subset | PASS: 4/4 runs (`--failpoint-runs 1 --seed 42`) |
| Chaos `random` subset | PASS: 3/3 runs (`--runs 3 --seed 42`) |
| Container build and smoke | PASS: `tracelake:verify` built; `/health` and `/health/live` 200, ingest `written: 1`, fetch returned the span, `docker stop -t 30` exited 0, container/volume removed |

## Failures found and fixes

1. **`cargo audit` failed with 4 vulnerabilities.**
   - Before: exit 1 for `serde_json` 1.0.154 (RUSTSEC-2026-0649,
     RUSTSEC-2026-0650, RUSTSEC-2026-0659) and `url` 2.5.8
     (RUSTSEC-2026-0592).
   - Fix: `cargo update -p serde_json -p url`. Cargo.lock moved
     `serde_json` 1.0.154 → 1.0.157, `url` 2.5.8 → 2.5.9, and transitive
     `form_urlencoded` 1.2.2 → 1.2.3.
   - After: `cargo audit` exits 0; 25 warnings remain (unmaintained/unsound/
     yanked transitive crates) and the five `.cargo/audit.toml` ignores
     (`zstd` 0.13.3, `zstd-safe` 7.3.0, `quick-xml` 0.38.4) still match the
     dependency graph (`cargo tree` confirmed).

2. **Chaos server tests failed against the built-in server with
   `{"error":"limit must be at most 1000"}`.**
   - Cause: `tracelake-chaos/src/client.rs` sent `limit: 100_000` for
     `POST /v1/spans/aggregate`, while the server enforces
     `MAX_RESULT_LIMIT = 1_000`. The failing tests were
     `a_random_run_passes_against_the_built_in_server`,
     `a_crash_point_run_dies_at_its_point_and_passes`, and
     `the_self_test_notices_every_kind_of_damage`.
   - Fix: tie `AGGREGATE_LIMIT` to `tracelake_server::MAX_RESULT_LIMIT`
     (1,000) instead of the hardcoded 100,000; no plan creates more groups
     than that. Existing chaos server integration tests cover the regression.

3. **Chaos server integration tests timed out when run concurrently under
   host load.**
   - With nine tests running together, compaction requests exceeded the 120 s
     harness timeout and the compactor-lease check missed its takeover window.
     Running the same binary with `--test-threads=1` passed 9/9 in 35.94 s.
   - Fix: a `tokio::sync::Mutex` static in `tracelake-chaos/tests/server.rs`
     serializes the nine heavy server/compactor/self-test integration tests so
     the default `cargo test --workspace` is reliable. After the fix the final
     plain `cargo test --workspace -j 2` passed all 9 in 38.52 s.

## Release checklist details

### Format, lint, and tests

```bash
cargo fmt --check
# exit 0

cargo clippy --workspace --all-targets -j 2 -- -D warnings
# exit 0 (first full check 19m 41s; re-check after edits 6.45s)
```

Initial `cargo test --workspace -j 2` failed on the three chaos server tests
described above. After both fixes:

```bash
cargo test --workspace -j 2
# exit 0
```

Observed: **941 passed; 0 failed; 5 ignored** across 40 test binaries and 7
doc-test blocks (47 `test result: ok` blocks). The 5 ignored tests are
explicit manual/benchmark tests (100K-span ingest, mirror memory, and three
release benchmarks). Selected suite results include:

- `tracelake-chaos` lib: 127 passed
- `tracelake-chaos` server integration: 9 passed
- `tracelake-compact` lib: 139 passed; property tests passed
- `tracelake-core` lib: 118 passed; all property test files passed
- `tracelake-ingest` lib: 64 passed, 2 ignored
- `tracelake-query` lib: 113 passed, 3 ignored; integration/property tests passed
- `tracelake-server` lib: 148 passed; all 5 integration test files passed

### Audit

```bash
cargo audit
# initially exit 1: 4 vulnerabilities, 25 warnings

cargo update -p serde_json -p url
cargo audit
# exit 0, 25 allowed warnings, 5 ignored advisories
```

### Kani (bounded)

The full `cargo kani -p tracelake-core -p tracelake-query` was not run. The
documented heavy harnesses (`record_pack`/`trace_pack` corruption proofs,
timestamp codec, merge L3/L4) are known to exceed practical local Apple
Silicon time and run in the x86_64 CI job. Selected harnesses were run with
`CARGO_BUILD_JOBS=1`:

```bash
CARGO_BUILD_JOBS=1 cargo kani -p tracelake-core \
  --harness field_type_tags_round_trip \
  --harness bit_positions_stay_inside_the_word_array \
  --harness decode_is_total_on_arbitrary_bytes \
  --harness merge_is_associative \
  --harness merge_is_commutative \
  --harness the_default_value_is_the_merge_identity \
  --harness digit_fold_is_total_on_arbitrary_segments
# exit 0: Complete - 7 successfully verified harnesses, 0 failures, 7 total

CARGO_BUILD_JOBS=1 cargo kani -p tracelake-query \
  --harness ge_prune_means_the_segment_max_is_below_the_bound \
  --harness le_prune_means_the_segment_min_is_above_the_bound \
  --harness eq_prune_means_the_value_is_outside_the_range \
  --harness equality_inside_the_range_is_never_pruned
# exit 0: Complete - 4 successfully verified harnesses, 0 failures, 4 total
```

Not run in this session: `restamped_corruptions_never_panic_in_decode_or_directory`
(`record_pack`, `trace_pack`), `timestamp_codec_round_trips_every_non_negative_value`,
`timestamp_segments_order_like_numbers`, `last_layer_wins_on_span_id_conflict`,
`no_loss_and_no_spurious_spans`.

### Schema tour

```bash
CARGO_BUILD_JOBS=2 cargo build --release -p schema-tour -p tracelake-bench -j 2
# exit 0 (10m 18s)

target/release/schema-tour
# exit 0
```

Observed: `verified 4 support queries, 3 coding queries, and 3 record queries`.
Scorecard saved at `target/schema-tour-benchmark.json`. Scenario oracle counts
all matched:

| Scenario | Phase | p50 | p95 | Oracle |
|---|---|---|---|---|
| support-agent | span ingest | 189.25 ms | 189.25 ms | 1800 spans |
| coding-agent | record ingest | 202.12 ms | 202.12 ms | 520 records |
| all | compact | 15528.57 ms | 15528.57 ms | 2 span segments, 2 record segments |
| support-agent | search status=error | 2.80 ms | 3.10 ms | 24 traces |
| support-agent | path filter + rollup projection | 0.44 ms | 0.48 ms | 15 traces |
| support-agent | attribute text filter | 13.12 ms | 17.45 ms | 64 traces |
| support-agent | aggregate by region | 3.60 ms | 11.95 ms | 3 regions |
| coding-agent | repo filter + sum rollup | 1.39 ms | 1.89 ms | 50 traces |
| coding-agent | declared text path | 5.65 ms | 13.94 ms | 75 traces |
| coding-agent | aggregate lines by repo | 2.93 ms | 8.71 ms | 3 repositories |
| rag-documents | typed range query | 0.47 ms | 0.49 ms | 40 records |
| code-reviews | typed boolean query | 0.17 ms | 0.20 ms | 80 records |
| rag-documents | aggregate by source | 2.40 ms | 10.17 ms | 3 sources |

### Benchmarks

The release binaries built above were invoked directly with the documented
harness flags (equivalent to `cargo run --release -p tracelake-bench -- ...`):

```bash
target/release/tracelake-bench --dataset smoke \
  --scorecard target/scorecard-smoke.json
# exit 0

target/release/tracelake-bench --dataset d1 \
  --traces 1000 --spans 10 --payload 1024 \
  --scorecard target/scorecard-d1-subset.json
# exit 0
```

Both scorecards record commit `18bb21a7623cf9906beb9a7ef94e0a0ddaa7c21d`,
in-memory object store, 1024 B payload fields, 10 spans per trace.

Smoke corpus: 200 traces x 10 spans = 2,000 spans, ~5 MB serialized.

- Oracle: 23 failed traces, 4 `user-1` traces, 23 text matches, 1 aggregate group
- ingest 97.09 ms (20,600 spans/s); compact 693.14 ms (2,885 spans/s, 1 segment)
- fetch_cold_first 343.08 µs; fetch_hot 53 µs/trace; fetch_cold_warm 60 µs/trace
- search_hot 7.31 ms (23 traces); search_cold 4.26 ms (23 traces)
- search_concurrent p50 3.93 ms / p95 4.18 ms / p99 4.33 ms (20 iterations, concurrency 4)
- path_search_hot 8.74 ms / path_search_cold 386.63 µs (4 traces)
- text_search_cold 3.95 ms (23 traces); aggregate_spans 20.32 ms (1 group)

Scaled D1 subset: 1,000 traces x 10 spans = 10,000 spans, ~26 MB serialized.

- Oracle: 112 failed traces, 20 `user-1` traces, 112 text matches, 1 aggregate group
- ingest 184.96 ms (54,067 spans/s); compact 1.638 s (6,104 spans/s, 1 segment)
- fetch_cold_first 182.25 µs; fetch_hot 73 µs/trace; fetch_cold_warm 46 µs/trace
- search_hot 35.83 ms (100 of 112 traces); search_cold 8.82 ms (100 traces)
- search_concurrent p50 19.52 ms / p95 22.79 ms / p99 23.09 ms (20 iterations, concurrency 4)
- path_search_hot 41.74 ms / path_search_cold 1.83 ms (20 traces)
- text_search_cold 7.85 ms (100 traces); aggregate_spans 7.48 ms (1 group)

### Docs site

```bash
python3 site/build.py
# exit 0
```

Observed 28 HTML pages generated/checked, with 0 broken internal links in a
local href scan of all `site/*.html` pages.

### Chaos

Exact commands run (reports written under a session temporary directory with
`--out` so they did not touch tracked files):

```bash
cargo run -p tracelake-chaos -- --only selftest --seed 42 --jobs 2 --out $OUT/selftest
# PASS: 8 of 8 planned runs done, 0 failed; 10 kill -9, 6 restarts, 186 spans verified

cargo run -p tracelake-chaos -- --only failpoints --failpoint-runs 1 --seed 42 --jobs 2 --out $OUT/failpoints
# PASS: 4 of 4 planned runs done, 0 failed; 4 crash points hit, 4 restarts, 191 spans verified
# crash points: after_segment_create, after_manifest_publish, before_hot_key_delete,
# retention_rewrite_midway

cargo run -p tracelake-chaos -- --only random --runs 3 --seed 42 --jobs 2 --out $OUT/random
# PASS: 3 of 3 planned runs done, 0 failed; 5 kill -9, 5 restarts, 394 spans verified
# derived run seeds: 0xb9ab9ed3901afbc3, 0x265530da1cda9fbc, 0xb75020da87945f73
```

This is a bounded subset, not the full ~1,220-run acceptance set.

### Container

Docker daemon responded (`docker info`: server 27.4.0, Docker Desktop).

```bash
docker build --progress=plain -t tracelake:verify .
# exit 0: image sha256:131f17d857004a0452cf65b2723d509a07b9f06dac6576afb162fe880286832a

docker run -d --name tracelake-verify \
  -p 127.0.0.1:18089:8080 \
  -v tracelake-verify-data:/data tracelake:verify
```

Observed on the temporary container:

- `GET http://127.0.0.1:18089/health` returned
  `{"status":"ok","version":"0.1.0","read_only":false}`
- `GET /health/live` returned the same healthy body
- `POST /v1/spans` with one span returned `{"written":1}`
- `GET /v1/traces/acme/prod/t-1` returned the exact span that was ingested
- `docker stop -t 30 tracelake-verify` returned the container name and
  `docker inspect` reported `exited exit=0`
- `docker rm tracelake-verify` and `docker volume rm tracelake-verify-data`
  removed the temporary container and volume

The existing unrelated `tracelake-local` container on port 8080 was not
touched.

## Not verified

- **Live GCS**: configuration-tested only; no live bucket run.
- **Public deployment and backup/restore drill**: not performed; no public host,
  domain, TLS proxy, or published image.
- **Full chaos acceptance set**: only the selftest, 1 run per crash point, and
  3 random runs were run; the full 1,000-random/50-per-failpoint acceptance was
  not run.
- **Full Kani suite**: selected harnesses only; see the Kani section.
- **Full D2/D3 benchmarks and live S3/MinIO benchmark**: only in-memory smoke
  and scaled D1 subset were run.
