//! Process-local operational metrics exposed in Prometheus text format.

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use crate::AppState;

/// Path of the Prometheus text endpoint.
pub const METRICS_ROUTE: &str = "/metrics";

/// Content type of the Prometheus text exposition format.
pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Request operations with fixed, bounded cardinality.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Ingest,
    OtlpIngest,
    Compact,
    TraceFetch,
    Search,
    SpanPayload,
    SpanAggregate,
    PathSchemaGet,
    PathSchemaPut,
    TableList,
    TableSchemaGet,
    TableSchemaPut,
    RecordIngest,
    RecordGet,
    RecordDelete,
    RecordQuery,
    RecordAggregate,
    EvalIngest,
    TraceDelete,
    Retention,
    NamespaceList,
}

impl Operation {
    const COUNT: usize = 21;
    const ALL: [Self; Self::COUNT] = [
        Self::Ingest,
        Self::OtlpIngest,
        Self::Compact,
        Self::TraceFetch,
        Self::Search,
        Self::SpanPayload,
        Self::SpanAggregate,
        Self::PathSchemaGet,
        Self::PathSchemaPut,
        Self::TableList,
        Self::TableSchemaGet,
        Self::TableSchemaPut,
        Self::RecordIngest,
        Self::RecordGet,
        Self::RecordDelete,
        Self::RecordQuery,
        Self::RecordAggregate,
        Self::EvalIngest,
        Self::TraceDelete,
        Self::Retention,
        Self::NamespaceList,
    ];

    fn index(self) -> usize {
        self as usize
    }

    fn label(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::OtlpIngest => "otlp_ingest",
            Self::Compact => "compact",
            Self::TraceFetch => "trace_fetch",
            Self::Search => "search",
            Self::SpanPayload => "span_payload",
            Self::SpanAggregate => "span_aggregate",
            Self::PathSchemaGet => "path_schema_get",
            Self::PathSchemaPut => "path_schema_put",
            Self::TableList => "table_list",
            Self::TableSchemaGet => "table_schema_get",
            Self::TableSchemaPut => "table_schema_put",
            Self::RecordIngest => "record_ingest",
            Self::RecordGet => "record_get",
            Self::RecordDelete => "record_delete",
            Self::RecordQuery => "record_query",
            Self::RecordAggregate => "record_aggregate",
            Self::EvalIngest => "eval_ingest",
            Self::TraceDelete => "trace_delete",
            Self::Retention => "retention",
            Self::NamespaceList => "namespace_list",
        }
    }
}

/// HTTP outcome classes for request counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    ClientError,
    ServerError,
}

impl Outcome {
    const COUNT: usize = 3;
    const ALL: [Self; Self::COUNT] = [Self::Ok, Self::ClientError, Self::ServerError];

    fn index(self) -> usize {
        self as usize
    }

    fn from_status(status: StatusCode) -> Self {
        if status.is_server_error() {
            Self::ServerError
        } else if status.is_client_error() {
            Self::ClientError
        } else {
            Self::Ok
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::ClientError => "client_error",
            Self::ServerError => "server_error",
        }
    }
}

/// Compaction pass trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionTrigger {
    Manual,
    Background,
}

impl CompactionTrigger {
    const COUNT: usize = 2;
    const ALL: [Self; Self::COUNT] = [Self::Manual, Self::Background];

    fn index(self) -> usize {
        self as usize
    }

    fn label(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Background => "background",
        }
    }
}

/// Compaction pass outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionOutcome {
    Ok,
    Error,
}

impl CompactionOutcome {
    const COUNT: usize = 2;
    const ALL: [Self; Self::COUNT] = [Self::Ok, Self::Error];

    fn index(self) -> usize {
        self as usize
    }

    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
        }
    }
}

const REQUEST_SLOTS: usize = Operation::COUNT * Outcome::COUNT;
const COMPACTION_SLOTS: usize = CompactionTrigger::COUNT * CompactionOutcome::COUNT;

/// Server-owned counters for ingest, query, and compaction work. Every label
/// is a fixed enum variant, so cardinality does not grow with tenant,
/// namespace, or trace identifiers.
pub struct Metrics {
    requests: [AtomicU64; REQUEST_SLOTS],
    request_duration_ms: [AtomicU64; Operation::COUNT],
    ingest_spans_written: AtomicU64,
    compaction_passes: [AtomicU64; COMPACTION_SLOTS],
    compaction_duration_ms: [AtomicU64; CompactionTrigger::COUNT],
    compaction_spans: [AtomicU64; CompactionTrigger::COUNT],
    compaction_segments: [AtomicU64; CompactionTrigger::COUNT],
}

impl Metrics {
    /// Creates a zeroed registry.
    pub fn new() -> Self {
        Self {
            requests: [const { AtomicU64::new(0) }; REQUEST_SLOTS],
            request_duration_ms: [const { AtomicU64::new(0) }; Operation::COUNT],
            ingest_spans_written: AtomicU64::new(0),
            compaction_passes: [const { AtomicU64::new(0) }; COMPACTION_SLOTS],
            compaction_duration_ms: [const { AtomicU64::new(0) }; CompactionTrigger::COUNT],
            compaction_spans: [const { AtomicU64::new(0) }; CompactionTrigger::COUNT],
            compaction_segments: [const { AtomicU64::new(0) }; CompactionTrigger::COUNT],
        }
    }

    fn record_request(&self, operation: Operation, outcome: Outcome, duration_ms: u64) {
        let slot = operation.index() * Outcome::COUNT + outcome.index();
        add(&self.requests[slot], 1);
        add(&self.request_duration_ms[operation.index()], duration_ms);
    }

    /// Adds spans that an ingest endpoint wrote to the hot store.
    pub fn record_ingest_spans(&self, spans: usize) {
        let spans = u64::try_from(spans).unwrap_or(u64::MAX);
        add(&self.ingest_spans_written, spans);
    }

    /// Records one compaction pass. Spans and segments are kept only for
    /// passes that finish without an error.
    pub fn record_compaction(
        &self,
        trigger: CompactionTrigger,
        outcome: CompactionOutcome,
        duration_ms: u64,
        spans: u64,
        segments: u64,
    ) {
        let slot = trigger.index() * CompactionOutcome::COUNT + outcome.index();
        add(&self.compaction_passes[slot], 1);
        let index = trigger.index();
        add(&self.compaction_duration_ms[index], duration_ms);
        if outcome == CompactionOutcome::Ok {
            add(&self.compaction_spans[index], spans);
            add(&self.compaction_segments[index], segments);
        }
    }

    /// Renders every metric in Prometheus text exposition format.
    pub fn render(&self) -> String {
        let mut out = String::new();
        push_header(
            &mut out,
            "tracelake_requests_total",
            "HTTP requests handled by operation and outcome class.",
        );
        for operation in Operation::ALL {
            for outcome in Outcome::ALL {
                let slot = operation.index() * Outcome::COUNT + outcome.index();
                let value = self.requests[slot].load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "tracelake_requests_total{{operation=\"{}\",outcome=\"{}\"}} {value}",
                    operation.label(),
                    outcome.label()
                );
            }
        }
        push_header(
            &mut out,
            "tracelake_request_duration_ms_total",
            "Sum of HTTP request durations in milliseconds by operation.",
        );
        for operation in Operation::ALL {
            let value = self.request_duration_ms[operation.index()].load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "tracelake_request_duration_ms_total{{operation=\"{}\"}} {value}",
                operation.label()
            );
        }
        push_header(
            &mut out,
            "tracelake_ingest_spans_written_total",
            "Spans successfully written by ingest endpoints.",
        );
        let spans = self.ingest_spans_written.load(Ordering::Relaxed);
        let _ = writeln!(out, "tracelake_ingest_spans_written_total {spans}");
        push_header(
            &mut out,
            "tracelake_compaction_passes_total",
            "Compaction passes by trigger and outcome.",
        );
        for trigger in CompactionTrigger::ALL {
            for outcome in CompactionOutcome::ALL {
                let slot = trigger.index() * CompactionOutcome::COUNT + outcome.index();
                let value = self.compaction_passes[slot].load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "tracelake_compaction_passes_total{{trigger=\"{}\",outcome=\"{}\"}} {value}",
                    trigger.label(),
                    outcome.label()
                );
            }
        }
        push_header(
            &mut out,
            "tracelake_compaction_duration_ms_total",
            "Sum of compaction pass durations in milliseconds by trigger.",
        );
        for trigger in CompactionTrigger::ALL {
            let value = self.compaction_duration_ms[trigger.index()].load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "tracelake_compaction_duration_ms_total{{trigger=\"{}\"}} {value}",
                trigger.label()
            );
        }
        push_header(
            &mut out,
            "tracelake_compaction_spans_total",
            "Spans compacted into trace segments by trigger.",
        );
        for trigger in CompactionTrigger::ALL {
            let value = self.compaction_spans[trigger.index()].load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "tracelake_compaction_spans_total{{trigger=\"{}\"}} {value}",
                trigger.label()
            );
        }
        push_header(
            &mut out,
            "tracelake_compaction_segments_total",
            "Segment files published by compaction by trigger.",
        );
        for trigger in CompactionTrigger::ALL {
            let value = self.compaction_segments[trigger.index()].load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "tracelake_compaction_segments_total{{trigger=\"{}\"}} {value}",
                trigger.label()
            );
        }
        out
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

fn add(counter: &AtomicU64, value: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_add(value);
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

fn push_header(out: &mut String, name: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} counter");
}

/// `GET /metrics`: Prometheus text for scraping.
pub async fn get_metrics(State(state): State<AppState>) -> Response {
    (
        [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
        state.metrics.render(),
    )
        .into_response()
}

/// Counts each classified API request and its duration once the handler
/// answers. Runs inside the auth middleware, so refused credentials are not
/// counted as handler operations.
pub(crate) async fn record_request(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    let operation = classify_request(request.method(), request.uri().path());
    let started = Instant::now();
    let response = next.run(request).await;
    if let Some(operation) = operation {
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        metrics.record_request(
            operation,
            Outcome::from_status(response.status()),
            duration_ms,
        );
    }
    response
}

/// Maps a request to a fixed operation, or `None` for routes that are not
/// counted. The raw path only selects an enum variant; it never becomes a
/// label.
fn classify_request(method: &axum::http::Method, path: &str) -> Option<Operation> {
    let segments: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    match (method.as_str(), segments.as_slice()) {
        ("POST", ["v1", "spans"]) => Some(Operation::Ingest),
        ("POST", ["otlp", "v1", "traces"]) => Some(Operation::OtlpIngest),
        ("POST", ["v1", "compact"]) => Some(Operation::Compact),
        ("POST", ["v1", "traces", "search"]) => Some(Operation::Search),
        ("GET", ["v1", "traces", _, _, _]) => Some(Operation::TraceFetch),
        ("DELETE", ["v1", "traces", _, _, _]) => Some(Operation::TraceDelete),
        ("GET", ["v1", "traces", _, _, _, "spans", _, "payload"]) => Some(Operation::SpanPayload),
        ("POST", ["v1", "spans", "aggregate"]) => Some(Operation::SpanAggregate),
        ("GET", ["v1", "namespaces"]) => Some(Operation::NamespaceList),
        ("GET", ["v1", "namespaces", _, _, "schema"]) => Some(Operation::PathSchemaGet),
        ("PUT", ["v1", "namespaces", _, _, "schema"]) => Some(Operation::PathSchemaPut),
        ("GET", ["v1", "tables", _, _]) => Some(Operation::TableList),
        ("GET", ["v1", "tables", _, _, _, "schema"]) => Some(Operation::TableSchemaGet),
        ("PUT", ["v1", "tables", _, _, _, "schema"]) => Some(Operation::TableSchemaPut),
        ("POST", ["v1", "tables", _, _, _, "records"]) => Some(Operation::RecordIngest),
        ("GET", ["v1", "tables", _, _, _, "records", _]) => Some(Operation::RecordGet),
        ("DELETE", ["v1", "tables", _, _, _, "records", _]) => Some(Operation::RecordDelete),
        ("POST", ["v1", "tables", _, _, _, "query"]) => Some(Operation::RecordQuery),
        ("POST", ["v1", "tables", _, _, _, "aggregate"]) => Some(Operation::RecordAggregate),
        ("POST", ["v1", "evals"]) => Some(Operation::EvalIngest),
        ("POST", ["v1", "retention"]) => Some(Operation::Retention),
        _ => None,
    }
}
