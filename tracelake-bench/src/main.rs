//! TraceLake benchmark suite. Run with `cargo run --release -p tracelake-bench`.
//!
//! Every phase prints the dataset shape, the elapsed time, and a correctness
//! count, so a timing cannot pass for work that did not happen.

mod data_gen;

use data_gen::CorpusConfig;
use serde_json::json;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::collections::BTreeSet;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracelake_compact::Compactor;
use tracelake_core::{Span, SpanStatus};
use tracelake_ingest::TraceLakeDb;
use tracelake_query::{
    AggregateMetric, AggregateRequest, FilterScope, PathFilter, PathOperator, PathPredicate,
    TraceLakeReader, TraceSearch,
};
use tracelake_server::store::StoreSettings;

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-bench";
const NAMESPACE: &str = "default";
const FETCH_SAMPLE: usize = 100;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let (config, options) = parse_args();
    let environment = open_environment(&options).await?;
    let store = Arc::clone(&environment.store);
    let base_path = environment.base_path.clone();
    let corpus = data_gen::traces(config);
    let oracle = Oracle::new(&corpus);
    let spans: Vec<Span> = corpus.iter().flatten().cloned().collect();
    assert_eq!(
        spans.len(),
        config.span_count(),
        "generated span count must match the declared dataset"
    );
    let input_bytes: usize = spans
        .iter()
        .map(|span| {
            serde_json::to_vec(span)
                .map(|bytes| bytes.len())
                .unwrap_or(0)
        })
        .sum();

    println!(
        "dataset: {} traces x {} spans = {} spans, payload {} B per field, \
         ~{} MB serialized, {}",
        config.trace_count,
        config.spans_per_trace,
        config.span_count(),
        config.payload_bytes,
        input_bytes / 1_000_000,
        environment.label
    );
    println!(
        "oracle: {} failed traces, {} user-1 traces, {} text matches, {} aggregate groups, {} aggregate spans",
        oracle.failed,
        oracle.path_user_1,
        oracle.text_timeout,
        oracle.aggregate_groups,
        oracle.aggregate_spans
    );

    let started = Instant::now();
    environment.db.put_spans(&spans).await?;
    let ingest = started.elapsed();
    println!(
        "ingest: {:?} ({:.0} spans/s)",
        ingest,
        rate(config.span_count(), ingest)
    );
    let mut results = vec![ResultRow::new(
        "ingest",
        format!("{:.0}", rate(config.span_count(), ingest)),
        "spans/s",
        format!("{} spans", config.span_count()),
    )];

    let hot = reader(&environment.db, &store, &base_path);
    let fetch_hot = time_fetch(&hot, config.trace_count, config.spans_per_trace).await?;
    let failed = failed_search();
    let search_hot = time_search(&hot, &failed, "search_hot", oracle.failed).await?;
    let path_search = path_search();
    let path_hot = time_search(&hot, &path_search, "path_search_hot", oracle.path_user_1).await?;

    let started = Instant::now();
    let compacted = Compactor::new(Arc::clone(&store), base_path.clone())
        .compact(&environment.db)
        .await?;
    let compact = started.elapsed();
    println!(
        "compact: {:?} ({:.0} spans/s, {} segments)",
        compact,
        rate(config.span_count(), compact),
        compacted.len()
    );
    results.push(ResultRow::new(
        "compact",
        format!("{:.0}", rate(config.span_count(), compact)),
        "spans/s",
        format!("{} segments", compacted.len()),
    ));

    let cold_db = environment.cold_db().await?;
    let cold = reader(&cold_db, &store, &base_path);

    let first = Instant::now();
    let trace = cold
        .get_trace(TENANT, NAMESPACE, "trace-0000000")
        .await?
        .expect("compacted trace exists");
    println!(
        "fetch_cold_first: {:?} ({} spans)",
        first.elapsed(),
        trace.spans.len()
    );

    let fetch_cold = time_fetch(&cold, config.trace_count, config.spans_per_trace).await?;
    let search_cold = time_search(&cold, &failed, "search_cold", oracle.failed).await?;
    let concurrent = concurrent_search(&cold, &failed, &options).await?;
    let path_cold =
        time_search(&cold, &path_search, "path_search_cold", oracle.path_user_1).await?;
    let text_search = time_search(
        &cold,
        &TraceSearch {
            text_query: Some("timeout".to_string()),
            ..TraceSearch::default()
        },
        "text_search_cold",
        oracle.text_timeout,
    )
    .await?;

    println!("fetch_hot: {:.0} us/trace", micros(fetch_hot, FETCH_SAMPLE));
    println!(
        "fetch_cold_warm: {:.0} us/trace",
        micros(fetch_cold, FETCH_SAMPLE)
    );
    println!(
        "search_hot (status=error): {:?}, {} traces",
        search_hot.0, search_hot.1
    );
    println!(
        "search_cold (status=error): {:?}, {} traces",
        search_cold.0, search_cold.1
    );
    println!(
        "search_concurrent ({} iterations, concurrency {}): p50 {:?}, p95 {:?}, p99 {:?}, max {:?}, {} traces/query",
        options.iterations,
        options.concurrency,
        concurrent.0,
        concurrent.1,
        concurrent.2,
        concurrent.3,
        concurrent.4
    );
    println!(
        "path_search_hot (attributes.user_id=user-1): {:?}, {} traces",
        path_hot.0, path_hot.1
    );
    println!(
        "path_search_cold (attributes.user_id=user-1): {:?}, {} traces",
        path_cold.0, path_cold.1
    );
    println!(
        "text_search_cold (\"timeout\"): {:?}, {} traces",
        text_search.0, text_search.1
    );

    results.push(ResultRow::new(
        "fetch_cold_first",
        format!("{:.1}", first.elapsed().as_secs_f64() * 1000.0),
        "ms",
        format!("{} spans", trace.spans.len()),
    ));
    results.push(ResultRow::new(
        "fetch_hot",
        format!("{:.0}", micros(fetch_hot, FETCH_SAMPLE)),
        "us/trace",
        format!("{} traces sampled", config.trace_count.min(FETCH_SAMPLE)),
    ));
    results.push(ResultRow::new(
        "fetch_cold_warm",
        format!("{:.0}", micros(fetch_cold, FETCH_SAMPLE)),
        "us/trace",
        format!("{} traces sampled", config.trace_count.min(FETCH_SAMPLE)),
    ));
    for (phase, timed, oracle_value) in [
        ("search_hot", search_hot, oracle.failed),
        ("search_cold", search_cold, oracle.failed),
        ("path_search_hot", path_hot, oracle.path_user_1),
        ("path_search_cold", path_cold, oracle.path_user_1),
        ("text_search_cold", text_search, oracle.text_timeout),
    ] {
        results.push(ResultRow::new(
            phase,
            format!("{:.1}", timed.0.as_secs_f64() * 1000.0),
            "ms",
            format!("{} of {} matching traces", timed.1, oracle_value),
        ));
    }
    results.push(ResultRow::new(
        "search_concurrent_p50",
        format!("{:.1}", concurrent.0.as_secs_f64() * 1000.0),
        "ms",
        format!(
            "{} iterations, concurrency {}",
            options.iterations, options.concurrency
        ),
    ));
    results.push(ResultRow::new(
        "search_concurrent_p99",
        format!("{:.1}", concurrent.2.as_secs_f64() * 1000.0),
        "ms",
        format!(
            "{} iterations, concurrency {}",
            options.iterations, options.concurrency
        ),
    ));

    let started = Instant::now();
    let aggregate = cold
        .aggregate_spans(
            TENANT,
            NAMESPACE,
            &AggregateRequest {
                group_by: vec!["model".to_string()],
                metrics: vec![
                    AggregateMetric::Count,
                    AggregateMetric::P95 {
                        field: "latency_ms".to_string(),
                    },
                    AggregateMetric::Sum {
                        field: "cost_usd".to_string(),
                    },
                ],
                filter: Some(path_search_filter()),
                limit: 10,
            },
        )
        .await?;
    let aggregate_elapsed = started.elapsed();
    if aggregate.rows.len() != oracle.aggregate_groups {
        return Err(format!(
            "aggregate oracle: expected {} groups, found {}",
            oracle.aggregate_groups,
            aggregate.rows.len()
        )
        .into());
    }
    let aggregate_spans: i64 = aggregate
        .rows
        .iter()
        .filter_map(|row| row.get("count").and_then(serde_json::Value::as_i64))
        .sum();
    if aggregate_spans != oracle.aggregate_spans {
        return Err(format!(
            "aggregate oracle: expected {} spans, found {}",
            oracle.aggregate_spans, aggregate_spans
        )
        .into());
    }
    let aggregate_cost: f64 = aggregate
        .rows
        .iter()
        .filter_map(|row| row.get("sum_cost_usd").and_then(serde_json::Value::as_f64))
        .sum();
    if (aggregate_cost - oracle.aggregate_cost).abs() > 1e-6 {
        return Err(format!(
            "aggregate oracle: expected cost {}, found {}",
            oracle.aggregate_cost, aggregate_cost
        )
        .into());
    }
    println!(
        "aggregate_spans (group by model, path-filtered, count/p95/sum): {:?}, {} groups, {} spans",
        aggregate_elapsed,
        aggregate.rows.len(),
        aggregate_spans
    );
    results.push(ResultRow::new(
        "aggregate_spans",
        format!("{:.1}", aggregate_elapsed.as_secs_f64() * 1000.0),
        "ms",
        format!("{} groups, {} spans", aggregate.rows.len(), aggregate_spans),
    ));

    let scorecard = write_scorecard(&options, config, &environment.label, &results)?;
    println!("scorecard: {}", scorecard.display());

    Ok(())
}

/// Ground truth computed from the generated corpus. Search assertions compare
/// the engine's result count to these numbers, capped by the query limit.
struct Oracle {
    failed: usize,
    path_user_1: usize,
    text_timeout: usize,
    aggregate_groups: usize,
    aggregate_spans: i64,
    aggregate_cost: f64,
}

impl Oracle {
    fn new(corpus: &[Vec<Span>]) -> Self {
        let failed = corpus
            .iter()
            .filter(|spans| spans.iter().any(|span| span.status == SpanStatus::Error))
            .count();
        let path_user_1 = corpus
            .iter()
            .filter(|spans| {
                spans.iter().any(|span| {
                    span.attributes
                        .get("user_id")
                        .and_then(|value| value.as_str())
                        == Some("user-1")
                })
            })
            .count();
        let text_timeout = corpus
            .iter()
            .filter(|spans| {
                spans.iter().any(|span| {
                    span.error
                        .as_deref()
                        .is_some_and(|error| error.to_ascii_lowercase().contains("timeout"))
                        || span.name.to_ascii_lowercase().contains("timeout")
                        || span.input.as_ref().is_some_and(|value| {
                            value.to_string().to_ascii_lowercase().contains("timeout")
                        })
                        || span.output.as_ref().is_some_and(|value| {
                            value.to_string().to_ascii_lowercase().contains("timeout")
                        })
                })
            })
            .count();
        let matching: Vec<&Span> = corpus
            .iter()
            .filter(|spans| {
                spans.iter().any(|span| {
                    span.attributes
                        .get("user_id")
                        .and_then(|value| value.as_str())
                        == Some("user-1")
                })
            })
            .flat_map(|spans| spans.iter())
            .collect();
        let aggregate_groups: BTreeSet<&str> = matching
            .iter()
            .filter_map(|span| span.model.as_deref())
            .collect();
        let aggregate_spans = i64::try_from(matching.len()).unwrap_or(i64::MAX);
        let aggregate_cost = matching.iter().filter_map(|span| span.cost_usd).sum();

        Self {
            failed,
            path_user_1,
            text_timeout,
            aggregate_groups: aggregate_groups.len(),
            aggregate_spans,
            aggregate_cost,
        }
    }
}

/// One benchmark measurement for the machine-readable scorecard.
struct ResultRow {
    phase: &'static str,
    value: String,
    unit: &'static str,
    oracle: String,
}

impl ResultRow {
    fn new(phase: &'static str, value: String, unit: &'static str, oracle: String) -> Self {
        Self {
            phase,
            value,
            unit,
            oracle,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StoreMode {
    Memory,
    Env,
}

struct Environment {
    store: Arc<dyn ObjectStore>,
    db: TraceLakeDb,
    base_path: String,
    hot_path: String,
    label: String,
    external: bool,
}

impl Environment {
    /// A cold reader merges no hot data. For a remote store it opens the same
    /// hot path read-only; the in-memory run uses a fresh empty hot store.
    async fn cold_db(&self) -> Result<TraceLakeDb, Box<dyn Error>> {
        if self.external {
            Ok(TraceLakeDb::open_read_only(Arc::clone(&self.store), &self.hot_path).await?)
        } else {
            Ok(TraceLakeDb::open_in_memory("/bench-cold").await?)
        }
    }
}

async fn open_environment(options: &BenchOptions) -> Result<Environment, Box<dyn Error>> {
    match options.store {
        StoreMode::Memory => Ok(Environment {
            store: Arc::new(InMemory::new()),
            db: TraceLakeDb::open_in_memory("/bench-ingest").await?,
            base_path: BASE_PATH.to_string(),
            hot_path: "/bench-ingest".to_string(),
            label: "in-memory object store".to_string(),
            external: false,
        }),
        StoreMode::Env => {
            let settings = StoreSettings::from_env()?;
            let store = settings.open()?;
            let hot_path = settings.hot_path();
            let db = TraceLakeDb::open(Arc::clone(&store), &hot_path).await?;
            Ok(Environment {
                store,
                db,
                base_path: settings.segment_path(),
                hot_path,
                label: settings.describe(),
                external: true,
            })
        }
    }
}

fn reader(db: &TraceLakeDb, store: &Arc<dyn ObjectStore>, base_path: &str) -> TraceLakeReader {
    TraceLakeReader::new(db.clone(), Arc::clone(store), base_path)
}

async fn time_fetch(
    reader: &TraceLakeReader,
    trace_count: usize,
    spans_per_trace: usize,
) -> Result<Duration, Box<dyn Error>> {
    let sample = trace_count.min(FETCH_SAMPLE);
    let started = Instant::now();

    for trace in 0..sample {
        let trace = reader
            .get_trace(TENANT, NAMESPACE, &format!("trace-{trace:07}"))
            .await?
            .expect("trace exists");
        assert_eq!(trace.spans.len(), spans_per_trace);
    }

    Ok(started.elapsed())
}

async fn time_search(
    reader: &TraceLakeReader,
    search: &TraceSearch,
    label: &str,
    expected: usize,
) -> Result<(Duration, usize), Box<dyn Error>> {
    let expected = expected.min(search.limit);
    let started = Instant::now();
    let summaries = reader.search_traces(TENANT, NAMESPACE, search).await?;
    if summaries.len() != expected {
        return Err(format!(
            "{label} oracle: expected {expected} traces, found {}",
            summaries.len()
        )
        .into());
    }
    Ok((started.elapsed(), summaries.len()))
}

fn micros(elapsed: Duration, count: usize) -> f64 {
    elapsed.as_micros() as f64 / count.max(1) as f64
}

fn rate(count: usize, elapsed: Duration) -> f64 {
    count as f64 / elapsed.as_secs_f64()
}

struct BenchOptions {
    iterations: usize,
    concurrency: usize,
    store: StoreMode,
    scorecard: Option<PathBuf>,
}

fn apply_dataset(config: &mut CorpusConfig, name: &str) {
    match name.to_ascii_lowercase().as_str() {
        "smoke" => {
            config.trace_count = 200;
            config.spans_per_trace = 10;
            config.payload_bytes = 1_024;
        }
        // docs/benchmarks.md D1: 10K traces, 200K spans.
        "d1" => {
            config.trace_count = 10_000;
            config.spans_per_trace = 20;
            config.payload_bytes = 1_024;
        }
        // D2: 3.9M traces, 78M spans, 10KB median span payload.
        "d2" => {
            config.trace_count = 3_900_000;
            config.spans_per_trace = 20;
            config.payload_bytes = 10_240;
        }
        // D3: 50M traces, 1B spans.
        "d3" => {
            config.trace_count = 50_000_000;
            config.spans_per_trace = 20;
            config.payload_bytes = 10_240;
        }
        _ => {}
    }
}

fn parse_args() -> (CorpusConfig, BenchOptions) {
    let mut config = CorpusConfig::default();
    let mut options = BenchOptions {
        iterations: 20,
        concurrency: 4,
        store: StoreMode::Memory,
        scorecard: None,
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut index = 0;

    while index + 1 < args.len() {
        let name = args[index].as_str();
        let value = args[index + 1].as_str();
        match name {
            "--dataset" => apply_dataset(&mut config, value),
            "--traces" => {
                if let Ok(value) = value.parse() {
                    config.trace_count = value;
                }
            }
            "--spans" => {
                if let Ok(value) = value.parse() {
                    config.spans_per_trace = value;
                }
            }
            "--payload" => {
                if let Ok(value) = value.parse() {
                    config.payload_bytes = value;
                }
            }
            "--iterations" => {
                if let Ok(value) = value.parse::<usize>() {
                    options.iterations = value.max(1);
                }
            }
            "--concurrency" => {
                if let Ok(value) = value.parse::<usize>() {
                    options.concurrency = value.max(1);
                }
            }
            "--store" => {
                options.store = if value.eq_ignore_ascii_case("memory") {
                    StoreMode::Memory
                } else {
                    StoreMode::Env
                };
            }
            "--scorecard" => options.scorecard = Some(PathBuf::from(value)),
            _ => {}
        }
        index += 2;
    }

    (config, options)
}

/// Writes the machine-readable scorecard and prints the competitor reference
/// table. TraceLake numbers are only comparable where the workload shape and
/// dataset are disclosed next to them.
fn write_scorecard(
    options: &BenchOptions,
    config: CorpusConfig,
    store_label: &str,
    results: &[ResultRow],
) -> Result<PathBuf, Box<dyn Error>> {
    let commit = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let scorecard = json!({
        "commit": commit,
        "dataset": {
            "traces": config.trace_count,
            "spans_per_trace": config.spans_per_trace,
            "spans": config.span_count(),
            "payload_bytes_per_field": config.payload_bytes,
        },
        "store": store_label,
        "results": results
            .iter()
            .map(|row| json!({
                "phase": row.phase,
                "value": row.value,
                "unit": row.unit,
                "oracle": row.oracle,
            }))
            .collect::<Vec<_>>(),
        "competitors": [
            {
                "workload": "trace tree load",
                "smithdb": "P50 92 ms / P99 595 ms",
                "brainstore": "not published in the same shape"
            },
            {
                "workload": "runs filtering",
                "smithdb": "P50 82 ms / P99 434 ms",
                "brainstore": "not published in the same shape"
            },
            {
                "workload": "full-text search",
                "smithdb": "P50 400 ms / P99 870 ms",
                "brainstore": "401 ms on 3.9M traces"
            },
            {
                "workload": "trace ingestion latency",
                "smithdb": "P50 630 ms / P99 1.47 s",
                "brainstore": "6,984 ms on 3.9M traces"
            }
        ]
    });

    let path = options
        .scorecard
        .clone()
        .unwrap_or_else(|| PathBuf::from("target/tracelake-bench-scorecard.json"));
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&path, serde_json::to_vec_pretty(&scorecard)?)?;

    println!("competitor reference (docs/benchmarks.md):");
    println!("| Workload | TraceLake run | SmithDB | Brainstore |");
    println!("|---|---|---|---|");
    println!(
        "| trace tree load | fetch_cold_warm above | P50 92 ms / P99 595 ms | not published |"
    );
    println!("| runs filtering | search_cold above | P50 82 ms / P99 434 ms | not published |");
    println!(
        "| full-text search | text_search_cold above | P50 400 ms / P99 870 ms | 401 ms at 3.9M traces |"
    );
    println!("| ingestion | ingest above | P50 630 ms / P99 1.47 s | 6,984 ms at 3.9M traces |");

    Ok(path)
}

async fn concurrent_search(
    reader: &TraceLakeReader,
    search: &TraceSearch,
    options: &BenchOptions,
) -> Result<(Duration, Duration, Duration, Duration, usize), Box<dyn Error>> {
    let per_worker = options.iterations.div_ceil(options.concurrency);
    let mut set = JoinSet::new();

    for _ in 0..options.concurrency {
        let reader = reader.clone();
        let search = search.clone();
        set.spawn(async move {
            let mut durations = Vec::with_capacity(per_worker);
            let mut traces = 0;
            for _ in 0..per_worker {
                let started = Instant::now();
                traces += reader
                    .search_traces(TENANT, NAMESPACE, &search)
                    .await?
                    .len();
                durations.push(started.elapsed());
            }
            Ok::<_, tracelake_query::QueryError>((durations, traces))
        });
    }

    let mut durations = Vec::new();
    let mut traces = 0;
    while let Some(result) = set.join_next().await {
        let (worker_durations, worker_traces) = result??;
        durations.extend(worker_durations);
        traces += worker_traces;
    }
    durations.sort();
    let count = durations.len().max(1);
    let percentile = |percent: f64| durations[((count - 1) as f64 * percent).round() as usize];
    let max = *durations.last().unwrap_or(&Duration::ZERO);

    Ok((
        percentile(0.50),
        percentile(0.95),
        percentile(0.99),
        max,
        traces / count,
    ))
}

fn failed_search() -> TraceSearch {
    TraceSearch {
        status: Some(SpanStatus::Error),
        ..TraceSearch::default()
    }
}

fn path_search_filter() -> PathFilter {
    PathFilter::Predicate(PathPredicate {
        scope: FilterScope::Any,
        path: "attributes.user_id".to_string(),
        op: PathOperator::Eq,
        value: Some(json!("user-1")),
    })
}

fn path_search() -> TraceSearch {
    TraceSearch {
        filter: Some(path_search_filter()),
        ..TraceSearch::default()
    }
}
