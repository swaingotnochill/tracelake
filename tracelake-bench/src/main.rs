//! TraceLake benchmark suite. Run with `cargo run --release -p tracelake-bench`.
//!
//! Every phase prints the dataset shape, the elapsed time, and a correctness
//! count, so a timing cannot pass for work that did not happen.

mod data_gen;

use chrono::SecondsFormat;
use data_gen::CorpusConfig;
use serde_json::{Value, json};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::memory::InMemory;
use std::collections::BTreeMap;
use std::error::Error;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracelake_compact::Compactor;
use tracelake_core::{Span, SpanStatus};
use tracelake_ingest::TraceLakeDb;
use tracelake_query::trace_search::request::{OneOrMany, SortSpec, status_name};
use tracelake_query::trace_search::{SearchRequest, SearchResponse};
use tracelake_query::{
    AggregateMetric, AggregateRequest, AggregateResult, FilterScope, PathFilter, PathOperator,
    PathPredicate, TraceLakeReader, TraceSearch, TraceSummary,
};
use tracelake_server::store::{StoreKind, StoreSettings};

const BASE_PATH: &str = "tracelake/segments";
const TENANT: &str = "tenant-bench";
const NAMESPACE: &str = "default";
const FETCH_SAMPLE: usize = 100;
const SEARCH_LIMIT: usize = 100;
const FLOAT_TOLERANCE: f64 = 1e-9;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (config, options) = match parse_args(&args)? {
        CliAction::Run(config, options) => (config, options),
        CliAction::Help => {
            print_usage();
            return Ok(());
        }
    };
    let environment = open_environment(&options).await?;
    let store = Arc::clone(&environment.store);
    let base_path = environment.base_path.clone();
    let corpus = data_gen::traces(config);
    let oracle = Oracle::new(&corpus);
    let spans: Vec<Span> = corpus.into_iter().flatten().collect();
    if spans.len() != config.span_count() {
        return Err(format!(
            "generated span count {} does not match declared count {}",
            spans.len(),
            config.span_count()
        )
        .into());
    }
    let input_bytes: usize = spans.iter().try_fold(0usize, |total, span| {
        serde_json::to_vec(span).map(|bytes| total + bytes.len())
    })?;
    let spans = Arc::new(spans);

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
        "oracle: {} failed traces, {} user-1 traces, {} text matches, {} filtered aggregate groups, {} filtered aggregate spans; {} unfiltered groups, {} unfiltered spans",
        oracle.failed.page.len(),
        oracle.path.page.len(),
        oracle.text.page.len(),
        oracle.filtered_groups.len(),
        oracle.filtered_total.count,
        oracle.all_groups.len(),
        oracle.total.count
    );

    let started = Instant::now();
    environment.db.put_spans(&spans).await?;
    let ingest = started.elapsed();
    println!(
        "ingest (direct TraceLakeDb::put_spans): {:?} ({:.0} spans/s)",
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
    let search_hot = time_search(&hot, &failed, "search_hot", &oracle).await?;
    let path_search = path_search();
    let path_hot = time_search(&hot, &path_search, "path_search_hot", &oracle).await?;
    let search_page_hot =
        time_search_page(&hot, QueryKind::Failed, "search_page_hot", &oracle).await?;
    let path_search_page_hot =
        time_search_page(&hot, QueryKind::Path, "path_search_page_hot", &oracle).await?;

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
        .ok_or("compacted trace trace-0000000 is missing")?;
    let first_elapsed = first.elapsed();
    println!(
        "fetch_cold_first: {:?} ({} spans)",
        first_elapsed,
        trace.spans.len()
    );

    let fetch_cold = time_fetch(&cold, config.trace_count, config.spans_per_trace).await?;
    let search_cold = time_search(&cold, &failed, "search_cold", &oracle).await?;
    let concurrent = concurrent_search(&cold, &failed, &options, &oracle).await?;
    let path_cold = time_search(&cold, &path_search, "path_search_cold", &oracle).await?;
    let text_search = time_search(&cold, &text_search(), "text_search_cold", &oracle).await?;
    let search_page_cold =
        time_search_page(&cold, QueryKind::Failed, "search_page_cold", &oracle).await?;
    let path_search_page_cold =
        time_search_page(&cold, QueryKind::Path, "path_search_page_cold", &oracle).await?;
    let text_search_page_cold =
        time_search_page(&cold, QueryKind::Text, "text_search_page_cold", &oracle).await?;

    println!(
        "fetch_hot: {:.0} us/trace ({} samples)",
        micros(fetch_hot.0, fetch_hot.1),
        fetch_hot.1
    );
    println!(
        "fetch_cold_warm: {:.0} us/trace ({} samples)",
        micros(fetch_cold.0, fetch_cold.1),
        fetch_cold.1
    );
    for (phase, timed) in [
        ("search_hot", search_hot),
        ("search_cold", search_cold),
        ("path_search_hot", path_hot),
        ("path_search_cold", path_cold),
        ("text_search_cold", text_search),
    ] {
        println!("{phase}: {:?}, {} traces", timed.0, timed.1);
    }
    for (phase, timed) in [
        ("search_page_hot", search_page_hot),
        ("search_page_cold", search_page_cold),
        ("path_search_page_hot", path_search_page_hot),
        ("path_search_page_cold", path_search_page_cold),
        ("text_search_page_cold", text_search_page_cold),
    ] {
        println!("{phase}: {:?}, {} traces", timed.0, timed.1);
    }
    println!(
        "search_concurrent ({} iterations, concurrency {}): p50 {:?}, p95 {:?}, p99 {:?}, max {:?}, {} traces/query",
        concurrent.iterations,
        options.concurrency,
        concurrent.p50,
        concurrent.p95,
        concurrent.p99,
        concurrent.max,
        concurrent.traces_per_query
    );

    results.push(ResultRow::new(
        "fetch_cold_first",
        milliseconds(first_elapsed),
        "ms",
        format!("{} spans", trace.spans.len()),
    ));
    for (phase, fetch) in [("fetch_hot", fetch_hot), ("fetch_cold_warm", fetch_cold)] {
        results.push(ResultRow::new(
            phase,
            format!("{:.0}", micros(fetch.0, fetch.1)),
            "us/trace",
            format!("{} traces sampled", fetch.1),
        ));
    }
    for (phase, timed, total) in [
        ("search_hot", search_hot, oracle.failed.legacy.len()),
        ("search_cold", search_cold, oracle.failed.legacy.len()),
        ("path_search_hot", path_hot, oracle.path.legacy.len()),
        ("path_search_cold", path_cold, oracle.path.legacy.len()),
        ("text_search_cold", text_search, oracle.text.legacy.len()),
        ("search_page_hot", search_page_hot, oracle.failed.page.len()),
        (
            "search_page_cold",
            search_page_cold,
            oracle.failed.page.len(),
        ),
        (
            "path_search_page_hot",
            path_search_page_hot,
            oracle.path.page.len(),
        ),
        (
            "path_search_page_cold",
            path_search_page_cold,
            oracle.path.page.len(),
        ),
        (
            "text_search_page_cold",
            text_search_page_cold,
            oracle.text.page.len(),
        ),
    ] {
        results.push(ResultRow::new(
            phase,
            milliseconds(timed.0),
            "ms",
            format!(
                "{} of {} matching traces, exact IDs/order/summaries",
                timed.1, total
            ),
        ));
    }
    for (phase, elapsed) in [
        ("search_concurrent_p50", concurrent.p50),
        ("search_concurrent_p95", concurrent.p95),
        ("search_concurrent_p99", concurrent.p99),
    ] {
        results.push(ResultRow::new(
            phase,
            milliseconds(elapsed),
            "ms",
            format!(
                "{} exact iterations, concurrency {}, {} traces/query",
                concurrent.iterations, options.concurrency, concurrent.traces_per_query
            ),
        ));
    }

    run_aggregates(&cold, &oracle, &mut results).await?;

    let scorecard = write_scorecard(&options, config, &environment.label, &results)?;
    println!("scorecard: {}", scorecard.display());

    Ok(())
}

#[derive(Clone, Copy)]
enum QueryKind {
    Failed,
    Path,
    Text,
}

impl QueryKind {
    fn matches_span(self, span: &Span) -> bool {
        match self {
            Self::Failed => span.status == SpanStatus::Error,
            Self::Path => span.attributes.get("user_id").and_then(Value::as_str) == Some("user-1"),
            Self::Text => {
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
            }
        }
    }
}

#[derive(Clone, Copy)]
struct SummaryTruth {
    status: &'static str,
    span_count: usize,
}

struct SearchTruth {
    legacy: Vec<String>,
    page: Vec<String>,
}

impl SearchTruth {
    fn new(corpus: &[Vec<Span>], kind: QueryKind) -> Self {
        let mut legacy: Vec<_> = corpus
            .iter()
            .filter_map(|spans| {
                let last_match = spans
                    .iter()
                    .filter(|span| kind.matches_span(span))
                    .map(|span| span.start_time)
                    .max()?;
                Some((last_match, spans.first()?.trace_id.clone()))
            })
            .collect();
        legacy.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));

        let mut page: Vec<_> = corpus
            .iter()
            .filter(|spans| spans.iter().any(|span| kind.matches_span(span)))
            .filter_map(|spans| {
                let first = spans.iter().map(|span| span.start_time).min()?;
                Some((first, spans.first()?.trace_id.clone()))
            })
            .collect();
        page.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));

        Self {
            legacy: legacy.into_iter().map(|(_, id)| id).collect(),
            page: page.into_iter().map(|(_, id)| id).collect(),
        }
    }
}

/// Percentiles come from DataFusion's `approx_percentile_cont` and are
/// documented as approximate, so the oracle allows a small relative band
/// around the exact nearest-rank value instead of requiring equality.
const APPROXIMATE_PERCENTILE_TOLERANCE: f64 = 0.05;
/// Smallest absolute band for approximate percentiles, in milliseconds.
const APPROXIMATE_PERCENTILE_FLOOR_MS: f64 = 1.0;

#[derive(Clone)]
struct AggregateTruth {
    count: i64,
    cost: f64,
    latencies: Vec<f64>,
}

impl AggregateTruth {
    fn add(&mut self, span: &Span) {
        self.count += 1;
        self.cost += span.cost_usd.unwrap_or(0.0);
        if let Some(end) = span.end_time {
            self.latencies.push(
                end.signed_duration_since(span.start_time)
                    .num_milliseconds() as f64,
            );
        }
    }

    fn p95(&self) -> Option<f64> {
        if self.latencies.is_empty() {
            return None;
        }
        let mut latencies = self.latencies.clone();
        latencies.sort_by(f64::total_cmp);
        let rank = (0.95 * latencies.len() as f64).ceil() as usize;
        latencies.get(rank.saturating_sub(1)).copied()
    }
}

/// Ground truth computed from the generated corpus. Search assertions compare
/// exact ordered identifiers and summary fields, not only result counts.
struct Oracle {
    failed: SearchTruth,
    path: SearchTruth,
    text: SearchTruth,
    summaries: BTreeMap<String, SummaryTruth>,
    filtered_groups: BTreeMap<String, AggregateTruth>,
    all_groups: BTreeMap<String, AggregateTruth>,
    filtered_total: AggregateTruth,
    total: AggregateTruth,
}

impl Oracle {
    fn new(corpus: &[Vec<Span>]) -> Self {
        let truth = |kind| SearchTruth::new(corpus, kind);
        let mut summaries = BTreeMap::new();
        let mut filtered_groups: BTreeMap<String, AggregateTruth> = BTreeMap::new();
        let mut all_groups: BTreeMap<String, AggregateTruth> = BTreeMap::new();
        let mut filtered_total = empty_aggregate();
        let mut total = empty_aggregate();

        for spans in corpus {
            let Some(first) = spans.first() else {
                continue;
            };
            let status = if spans.iter().any(|span| span.status == SpanStatus::Error) {
                "error"
            } else if spans.iter().any(|span| span.status == SpanStatus::Timeout) {
                "timeout"
            } else {
                "ok"
            };
            summaries.insert(
                first.trace_id.clone(),
                SummaryTruth {
                    status,
                    span_count: spans.len(),
                },
            );
            let filtered = spans.iter().any(|span| QueryKind::Path.matches_span(span));
            for span in spans {
                let model = span.model.as_deref().unwrap_or("<none>").to_string();
                all_groups
                    .entry(model.clone())
                    .or_insert_with(empty_aggregate)
                    .add(span);
                total.add(span);
                if filtered {
                    filtered_groups
                        .entry(model)
                        .or_insert_with(empty_aggregate)
                        .add(span);
                    filtered_total.add(span);
                }
            }
        }

        Self {
            failed: truth(QueryKind::Failed),
            path: truth(QueryKind::Path),
            text: truth(QueryKind::Text),
            summaries,
            filtered_groups,
            all_groups,
            filtered_total,
            total,
        }
    }

    fn search(&self, search: &TraceSearch) -> &SearchTruth {
        if search.status == Some(SpanStatus::Error) {
            &self.failed
        } else if search.text_query.is_some() {
            &self.text
        } else {
            &self.path
        }
    }

    fn page(&self, kind: QueryKind) -> &SearchTruth {
        match kind {
            QueryKind::Failed => &self.failed,
            QueryKind::Path => &self.path,
            QueryKind::Text => &self.text,
        }
    }
}

fn empty_aggregate() -> AggregateTruth {
    AggregateTruth {
        count: 0,
        cost: 0.0,
        latencies: Vec::new(),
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
    /// The object store and OS page cache remain shared in both modes.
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
            label: "in-memory object store; fresh empty hot store for cold_reader; object store and OS cache shared".to_string(),
            external: false,
        }),
        StoreMode::Env => {
            let settings = StoreSettings::from_env()?;
            refuse_non_empty_local_store(&settings, options.reuse)?;
            let store = settings.open()?;
            let hot_path = settings.hot_path();
            let db = TraceLakeDb::open(Arc::clone(&store), &hot_path).await?;
            Ok(Environment {
                store,
                db,
                base_path: settings.segment_path(),
                hot_path,
                label: format!("{}; cold_reader is read-only at the same path; object store and OS cache shared", settings.describe()),
                external: true,
            })
        }
    }
}

fn refuse_non_empty_local_store(
    settings: &StoreSettings,
    reuse: bool,
) -> Result<(), Box<dyn Error>> {
    if settings.kind != StoreKind::Local || reuse {
        return Ok(());
    }
    let mut entries = match std::fs::read_dir(&settings.data_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if entries.next().transpose()?.is_some() {
        return Err(format!(
            "local store directory {} is not empty; use a fresh TRACELAKE_DATA_DIR or pass --reuse to acknowledge mixing stores and caches",
            settings.data_dir.display()
        )
        .into());
    }
    Ok(())
}

fn reader(db: &TraceLakeDb, store: &Arc<dyn ObjectStore>, base_path: &str) -> TraceLakeReader {
    TraceLakeReader::new(db.clone(), Arc::clone(store), base_path)
}

async fn time_fetch(
    reader: &TraceLakeReader,
    trace_count: usize,
    spans_per_trace: usize,
) -> Result<(Duration, usize), Box<dyn Error>> {
    let sample = trace_count.min(FETCH_SAMPLE);
    let started = Instant::now();

    for trace_index in 0..sample {
        let trace_id = format!("trace-{trace_index:07}");
        let trace = reader
            .get_trace(TENANT, NAMESPACE, &trace_id)
            .await?
            .ok_or_else(|| format!("fetch oracle: trace {trace_id} is missing"))?;
        if trace.spans.len() != spans_per_trace {
            return Err(format!(
                "fetch oracle: {trace_id} expected {spans_per_trace} spans, found {}",
                trace.spans.len()
            )
            .into());
        }
    }

    Ok((started.elapsed(), sample))
}

async fn time_search(
    reader: &TraceLakeReader,
    search: &TraceSearch,
    label: &str,
    oracle: &Oracle,
) -> Result<(Duration, usize), Box<dyn Error>> {
    let expected = oracle.search(search);
    let started = Instant::now();
    let summaries = reader.search_traces(TENANT, NAMESPACE, search).await?;
    verify_legacy_search(
        label,
        &summaries,
        &expected.legacy,
        search.limit,
        &oracle.summaries,
    )?;
    Ok((started.elapsed(), summaries.len()))
}

fn verify_legacy_search(
    label: &str,
    summaries: &[TraceSummary],
    expected: &[String],
    limit: usize,
    truth: &BTreeMap<String, SummaryTruth>,
) -> Result<(), String> {
    let expected = &expected[..expected.len().min(limit)];
    let actual: Vec<&str> = summaries
        .iter()
        .map(|summary| summary.trace_id.as_str())
        .collect();
    let expected_refs: Vec<&str> = expected.iter().map(String::as_str).collect();
    if actual != expected_refs {
        return Err(format!(
            "{label} oracle: expected exact ordered IDs {expected_refs:?}, found {actual:?}"
        ));
    }
    for summary in summaries {
        let expected_summary = truth
            .get(&summary.trace_id)
            .ok_or_else(|| format!("{label} oracle: no summary truth for {}", summary.trace_id))?;
        if status_name(&summary.status) != expected_summary.status
            || summary.span_count != expected_summary.span_count as u64
        {
            return Err(format!(
                "{label} oracle: {} expected status={} span_count={}, found status={} span_count={}",
                summary.trace_id,
                expected_summary.status,
                expected_summary.span_count,
                status_name(&summary.status),
                summary.span_count
            ));
        }
    }
    Ok(())
}

async fn time_search_page(
    reader: &TraceLakeReader,
    kind: QueryKind,
    label: &str,
    oracle: &Oracle,
) -> Result<(Duration, usize), Box<dyn Error>> {
    let started = Instant::now();
    let response = reader.search_page(page_request(kind)).await?;
    let expected = &oracle.page(kind).page;
    verify_search_page(label, &response, expected, SEARCH_LIMIT, &oracle.summaries)?;
    Ok((started.elapsed(), response.traces.len()))
}

fn verify_search_page(
    label: &str,
    response: &SearchResponse,
    expected: &[String],
    limit: usize,
    truth: &BTreeMap<String, SummaryTruth>,
) -> Result<(), String> {
    let expected_total = expected
        .len()
        .min(tracelake_query::trace_search::response::TOTAL_CAP);
    let expected_capped = expected.len() > tracelake_query::trace_search::response::TOTAL_CAP;
    if response.total_capped != expected_capped || response.total != expected_total {
        return Err(format!(
            "{} oracle: expected total={} total_capped={}, found total={} total_capped={}",
            label, expected_total, expected_capped, response.total, response.total_capped
        ));
    }
    let expected_page = &expected[..expected.len().min(limit)];
    let actual: Vec<&str> = response
        .traces
        .iter()
        .map(|trace| trace.trace_id.as_str())
        .collect();
    let expected_refs: Vec<&str> = expected_page.iter().map(String::as_str).collect();
    if actual != expected_refs {
        return Err(format!(
            "{label} oracle: expected exact ordered IDs {expected_refs:?}, found {actual:?}"
        ));
    }
    for trace in &response.traces {
        let expected_summary = truth
            .get(&trace.trace_id)
            .ok_or_else(|| format!("{label} oracle: no summary truth for {}", trace.trace_id))?;
        if trace.status != expected_summary.status
            || trace.span_count != expected_summary.span_count as u32
        {
            return Err(format!(
                "{label} oracle: {} expected status={} span_count={}, found status={} span_count={}",
                trace.trace_id,
                expected_summary.status,
                expected_summary.span_count,
                trace.status,
                trace.span_count
            ));
        }
    }
    Ok(())
}

fn micros(elapsed: Duration, count: usize) -> f64 {
    elapsed.as_micros() as f64 / count.max(1) as f64
}

fn milliseconds(elapsed: Duration) -> String {
    format!("{:.1}", elapsed.as_secs_f64() * 1000.0)
}

fn rate(count: usize, elapsed: Duration) -> f64 {
    count as f64 / elapsed.as_secs_f64().max(f64::EPSILON)
}

struct BenchOptions {
    iterations: usize,
    concurrency: usize,
    store: StoreMode,
    scorecard: Option<PathBuf>,
    reuse: bool,
}

enum CliAction {
    Run(CorpusConfig, BenchOptions),
    Help,
}

fn apply_dataset(config: &mut CorpusConfig, name: &str) -> Result<(), String> {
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
        _ => {
            return Err(format!(
                "unknown dataset '{name}'; expected smoke, d1, d2, or d3"
            ));
        }
    }
    Ok(())
}

fn parse_positive(name: &str, value: &str) -> Result<usize, String> {
    let parsed = value
        .parse::<usize>()
        .map_err(|error| format!("invalid {name} value '{value}': {error}"))?;
    if parsed == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(parsed)
}

fn parse_args(args: &[String]) -> Result<CliAction, String> {
    let mut config = CorpusConfig::default();
    let mut options = BenchOptions {
        iterations: 20,
        concurrency: 4,
        store: StoreMode::Memory,
        scorecard: None,
        reuse: false,
    };
    let mut index = 0;

    while index < args.len() {
        let name = args[index].as_str();
        if name == "--help" || name == "-h" {
            if args.len() != 1 {
                return Err("--help cannot be combined with benchmark arguments".to_string());
            }
            return Ok(CliAction::Help);
        }
        if name == "--reuse" {
            options.reuse = true;
            index += 1;
            continue;
        }
        let value = args
            .get(index + 1)
            .ok_or_else(|| format!("missing value for {name}"))?;
        match name {
            "--dataset" => apply_dataset(&mut config, value)?,
            "--traces" => config.trace_count = parse_positive("--traces", value)?,
            "--spans" => config.spans_per_trace = parse_positive("--spans", value)?,
            "--payload" => config.payload_bytes = parse_positive("--payload", value)?,
            "--iterations" => options.iterations = parse_positive("--iterations", value)?,
            "--concurrency" => options.concurrency = parse_positive("--concurrency", value)?,
            "--store" => {
                options.store = match value.to_ascii_lowercase().as_str() {
                    "memory" => StoreMode::Memory,
                    "env" => StoreMode::Env,
                    _ => return Err(format!("unknown store '{value}'; expected memory or env")),
                }
            }
            "--scorecard" => options.scorecard = Some(PathBuf::from(value)),
            _ => return Err(format!("unknown argument '{name}'")),
        }
        index += 2;
    }

    Ok(CliAction::Run(config, options))
}

fn print_usage() {
    println!(
        "TraceLake benchmark\n\
         Usage: tracelake-bench [--dataset smoke|d1|d2|d3] [--traces N] [--spans N]\n\
         \x20      [--payload N] [--iterations N] [--concurrency N]\n\
         \x20      [--store memory|env] [--reuse] [--scorecard PATH]"
    );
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
    let commit =
        command_stdout("git", &["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".to_string());
    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| !output.stdout.is_empty())
        .unwrap_or(true);
    let cpu = cpu_model().unwrap_or_else(|| "unknown".to_string());
    let scorecard = json!({
        "commit": commit,
        "dirty": dirty,
        "timestamp_utc": chrono::Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        "build_profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "os": std::env::consts::OS,
        "os_version": command_stdout("uname", &["-sr"]),
        "arch": std::env::consts::ARCH,
        "host": command_stdout("hostname", &[]),
        "rustc": command_stdout("rustc", &["--version"]),
        "hardware": {
            "cpu": cpu,
            "memory_bytes": memory_bytes(),
            "logical_cpus": std::thread::available_parallelism().map(usize::from).ok(),
        },
        "dataset": {
            "traces": config.trace_count,
            "spans_per_trace": config.spans_per_trace,
            "spans": config.span_count(),
            "payload_bytes_per_field": config.payload_bytes,
        },
        "store": store_label,
        "options": {
            "iterations": options.iterations,
            "concurrency": options.concurrency,
            "reuse": options.reuse,
        },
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
    println!("| Workload | TraceLake run direct engine | SmithDB vendor | Brainstore vendor |");
    println!("|---|---|---|---|");
    println!("| trace tree load | fetch_cold_warm | P50 92 ms / P99 595 ms | not published |");
    println!("| runs filtering | search_page_cold | P50 82 ms / P99 434 ms | not published |");
    println!(
        "| full-text search | text_search_page_cold | P50 400 ms / P99 870 ms | 401 ms at 3.9M traces |"
    );
    println!(
        "| ingestion | direct put_spans | P50 630 ms / P99 1.47 s | 6,984 ms at 3.9M traces |"
    );

    Ok(path)
}

fn command_stdout(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn cpu_model() -> Option<String> {
    if cfg!(target_os = "macos") {
        command_stdout("sysctl", &["-n", "machdep.cpu.brand_string"])
    } else if cfg!(target_os = "linux") {
        std::fs::read_to_string("/proc/cpuinfo")
            .ok()?
            .lines()
            .find_map(|line| {
                line.strip_prefix("model name")
                    .and_then(|rest| rest.split_once(':'))
                    .map(|(_, model)| model.trim().to_string())
            })
    } else {
        None
    }
}

fn memory_bytes() -> Option<u64> {
    if cfg!(target_os = "macos") {
        command_stdout("sysctl", &["-n", "hw.memsize"])?
            .parse()
            .ok()
    } else if cfg!(target_os = "linux") {
        let kib = std::fs::read_to_string("/proc/meminfo")
            .ok()?
            .lines()
            .find_map(|line| {
                line.strip_prefix("MemTotal:")
                    .and_then(|rest| rest.split_whitespace().next())
                    .and_then(|value| value.parse::<u64>().ok())
            })?;
        kib.checked_mul(1_024)
    } else {
        None
    }
}

struct ConcurrentTiming {
    p50: Duration,
    p95: Duration,
    p99: Duration,
    max: Duration,
    traces_per_query: usize,
    iterations: usize,
}

/// Assigns exactly `iterations` searches to workers; the first workers receive
/// one extra query when the count is not divisible by the concurrency.
fn worker_iterations(iterations: usize, concurrency: usize, worker: usize) -> usize {
    iterations / concurrency + usize::from(worker < iterations % concurrency)
}

async fn concurrent_search(
    reader: &TraceLakeReader,
    search: &TraceSearch,
    options: &BenchOptions,
    oracle: &Oracle,
) -> Result<ConcurrentTiming, Box<dyn Error>> {
    let mut set = JoinSet::new();
    let expected = oracle.search(search).legacy.clone();
    let truth = Arc::new(oracle.summaries.clone());

    for worker in 0..options.concurrency {
        let iterations = worker_iterations(options.iterations, options.concurrency, worker);
        let reader = reader.clone();
        let search = search.clone();
        let expected = expected.clone();
        let truth = Arc::clone(&truth);
        set.spawn(async move {
            let mut durations = Vec::with_capacity(iterations);
            let mut traces = 0;
            for _ in 0..iterations {
                let started = Instant::now();
                let summaries = reader
                    .search_traces(TENANT, NAMESPACE, &search)
                    .await
                    .map_err(|error| error.to_string())?;
                verify_legacy_search(
                    "search_concurrent",
                    &summaries,
                    &expected,
                    search.limit,
                    &truth,
                )?;
                traces += summaries.len();
                durations.push(started.elapsed());
            }
            Ok::<_, String>((durations, traces))
        });
    }

    let mut durations = Vec::with_capacity(options.iterations);
    let mut traces = 0;
    while let Some(result) = set.join_next().await {
        let (worker_durations, worker_traces) = result.map_err(|error| error.to_string())??;
        durations.extend(worker_durations);
        traces += worker_traces;
    }
    if durations.len() != options.iterations {
        return Err(format!(
            "concurrent oracle: expected {} iterations, ran {}",
            options.iterations,
            durations.len()
        )
        .into());
    }
    durations.sort();
    let count = durations.len();
    let percentile = |percent: f64| durations[((count - 1) as f64 * percent).round() as usize];
    let max = *durations.last().unwrap_or(&Duration::ZERO);

    Ok(ConcurrentTiming {
        p50: percentile(0.50),
        p95: percentile(0.95),
        p99: percentile(0.99),
        max,
        traces_per_query: traces / count,
        iterations: durations.len(),
    })
}

async fn run_aggregates(
    reader: &TraceLakeReader,
    oracle: &Oracle,
    results: &mut Vec<ResultRow>,
) -> Result<(), Box<dyn Error>> {
    let grouped_metrics = vec![
        AggregateMetric::Count,
        AggregateMetric::P95 {
            field: "latency_ms".to_string(),
        },
        AggregateMetric::Sum {
            field: "cost_usd".to_string(),
        },
    ];
    let filtered = AggregateRequest {
        group_by: vec!["model".to_string()],
        metrics: grouped_metrics.clone(),
        filter: Some(path_search_filter()),
        limit: 100,
    };
    let grouped = AggregateRequest {
        group_by: vec!["model".to_string()],
        metrics: grouped_metrics,
        filter: None,
        limit: 100,
    };
    let unfiltered = AggregateRequest {
        group_by: Vec::new(),
        metrics: vec![
            AggregateMetric::Count,
            AggregateMetric::Sum {
                field: "cost_usd".to_string(),
            },
        ],
        filter: None,
        limit: 100,
    };

    for (phase, description, request, expected) in [
        (
            "aggregate_spans",
            "path-filtered group by model",
            filtered,
            &oracle.filtered_groups,
        ),
        (
            "aggregate_spans_unfiltered_grouped",
            "unfiltered group by model",
            grouped,
            &oracle.all_groups,
        ),
    ] {
        let started = Instant::now();
        let aggregate = reader.aggregate_spans(TENANT, NAMESPACE, &request).await?;
        let elapsed = started.elapsed();
        verify_aggregate(phase, &aggregate, expected, true)?;
        let count: i64 = expected.values().map(|truth| truth.count).sum();
        println!(
            "{phase} ({description}, count/p95/sum): {:?}, {} groups, {count} spans",
            elapsed,
            aggregate.rows.len()
        );
        results.push(ResultRow::new(
            phase,
            milliseconds(elapsed),
            "ms",
            format!("{} exact groups, {count} spans", aggregate.rows.len()),
        ));
    }

    let started = Instant::now();
    let aggregate = reader
        .aggregate_spans(TENANT, NAMESPACE, &unfiltered)
        .await?;
    let elapsed = started.elapsed();
    verify_aggregate(
        "aggregate_spans_unfiltered",
        &aggregate,
        &BTreeMap::from([(String::new(), oracle.total.clone())]),
        false,
    )?;
    println!(
        "aggregate_spans_unfiltered (count/sum): {:?}, {} spans",
        elapsed, oracle.total.count
    );
    results.push(ResultRow::new(
        "aggregate_spans_unfiltered",
        milliseconds(elapsed),
        "ms",
        format!("{} exact spans and cost", oracle.total.count),
    ));
    Ok(())
}

fn verify_aggregate(
    label: &str,
    result: &AggregateResult,
    expected: &BTreeMap<String, AggregateTruth>,
    grouped: bool,
) -> Result<(), String> {
    if result.rows.len() != expected.len() {
        return Err(format!(
            "{label} oracle: expected {} groups, found {}",
            expected.len(),
            result.rows.len()
        ));
    }
    for row in &result.rows {
        let model = if grouped {
            row.get("model")
                .and_then(Value::as_str)
                .unwrap_or("<none>")
                .to_string()
        } else {
            String::new()
        };
        let truth = expected
            .get(&model)
            .ok_or_else(|| format!("{label} oracle: unexpected group '{model}'"))?;
        let count = row
            .get("count")
            .and_then(Value::as_i64)
            .ok_or_else(|| format!("{label} oracle: missing count for '{model}'"))?;
        let cost = row
            .get("sum_cost_usd")
            .and_then(Value::as_f64)
            .ok_or_else(|| format!("{label} oracle: missing cost for '{model}'"))?;
        if count != truth.count
            || (cost - truth.cost).abs() > FLOAT_TOLERANCE * truth.cost.abs().max(1.0)
        {
            return Err(format!(
                "{label} oracle: group '{model}' expected count={} cost={}, found count={count} cost={cost}",
                truth.count, truth.cost
            ));
        }
        if grouped {
            let p95 = row.get("p95_latency_ms").and_then(Value::as_f64);
            let expected = truth.p95();
            let within_band = match (expected, p95) {
                (Some(expected), Some(found)) => {
                    let band = (expected.abs() * APPROXIMATE_PERCENTILE_TOLERANCE)
                        .max(APPROXIMATE_PERCENTILE_FLOOR_MS);
                    (found - expected).abs() <= band
                }
                (None, None) => true,
                _ => false,
            };
            if !within_band {
                return Err(format!(
                    "{label} oracle: group '{model}' expected approximate p95 around {expected:?}, found {p95:?}"
                ));
            }
        }
    }
    Ok(())
}

fn failed_search() -> TraceSearch {
    TraceSearch {
        status: Some(SpanStatus::Error),
        limit: SEARCH_LIMIT,
        ..TraceSearch::default()
    }
}

fn path_search() -> TraceSearch {
    TraceSearch {
        filter: Some(path_search_filter()),
        limit: SEARCH_LIMIT,
        ..TraceSearch::default()
    }
}

fn text_search() -> TraceSearch {
    TraceSearch {
        text_query: Some("timeout".to_string()),
        limit: SEARCH_LIMIT,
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

fn page_request(kind: QueryKind) -> SearchRequest {
    let mut request = SearchRequest {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        time_start: None,
        time_end: None,
        status: None,
        model: None,
        models: None,
        span_type: None,
        span_types: None,
        tag: None,
        tags: None,
        root_name_prefix: None,
        span_latency_ms: None,
        trace_latency_ms: None,
        span_cost_usd: None,
        trace_cost_usd: None,
        scores: Vec::new(),
        text_query: None,
        filter: None,
        sort: Some(SortSpec::default()),
        limit: Some(SEARCH_LIMIT),
        cursor: None,
    };
    match kind {
        QueryKind::Failed => request.status = Some(OneOrMany::One(SpanStatus::Error)),
        QueryKind::Path => request.filter = Some(path_search_filter()),
        QueryKind::Text => request.text_query = Some("timeout".to_string()),
    }
    request
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    fn parse(values: &[&str]) -> Result<(CorpusConfig, BenchOptions), String> {
        match parse_args(&args(values))? {
            CliAction::Run(config, options) => Ok((config, options)),
            CliAction::Help => Err("expected run arguments".to_string()),
        }
    }

    #[test]
    fn cli_is_strict_and_preserves_overrides() {
        let (config, options) = parse(&[
            "--dataset",
            "smoke",
            "--traces",
            "17",
            "--spans",
            "3",
            "--payload",
            "512",
            "--iterations",
            "5",
            "--concurrency",
            "2",
            "--store",
            "memory",
            "--reuse",
        ])
        .expect("valid arguments should parse");
        assert_eq!(
            (
                config.trace_count,
                config.spans_per_trace,
                config.payload_bytes
            ),
            (17_usize, 3_usize, 512_usize)
        );
        assert_eq!(
            (options.iterations, options.concurrency),
            (5_usize, 2_usize)
        );
        assert!(matches!(options.store, StoreMode::Memory));
        assert!(options.reuse);
    }

    #[test]
    fn cli_rejects_unknown_shapes_numbers_and_flags() {
        for invalid in [
            args(&["--dataset", "unknown"]),
            args(&["--store", "disk"]),
            args(&["--traces", "many"]),
            args(&["--spans", "0"]),
            args(&["--unknown", "1"]),
            args(&["--traces"]),
            args(&["odd"]),
        ] {
            assert!(parse_args(&invalid).is_err(), "accepted {invalid:?}");
        }
    }

    #[test]
    fn cli_supports_help_only_by_itself() {
        assert!(matches!(
            parse_args(&args(&["--help"])),
            Ok(CliAction::Help)
        ));
        assert!(parse_args(&args(&["--help", "--dataset", "smoke"])).is_err());
    }

    #[test]
    fn fetch_average_uses_the_actual_sample_count() {
        assert!((micros(Duration::from_micros(200), 4) - 50.0_f64).abs() < FLOAT_TOLERANCE);
        assert!(micros(Duration::ZERO, 0).abs() < FLOAT_TOLERANCE);
    }

    #[test]
    fn concurrent_work_is_distributed_without_overshoot() {
        for concurrency in 1..8 {
            let total: usize = (0..concurrency)
                .map(|worker| worker_iterations(5, concurrency, worker))
                .sum();
            assert_eq!(total, 5);
        }
        assert_eq!(
            (0..3)
                .map(|worker| worker_iterations(5, 3, worker))
                .collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
    }
}
