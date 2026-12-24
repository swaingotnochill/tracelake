//! OTLP over HTTP: `POST /otlp/v1/traces` takes an
//! `ExportTraceServiceRequest` as protobuf or OTLP/JSON, optionally gzipped,
//! and stores its spans as TraceLake spans. `docs/otlp.md` describes the
//! mapping and the rules; this module wires them to HTTP.

mod attributes;
mod batch;
mod decode;
mod json;
mod mapping;

use axum::Extension;
use axum::body::{Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::header::{CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceResponse,
};
use prost::Message;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracelake_core::Span;
use tracelake_ingest::{IngestError, TraceLakeDb};
use tracelake_query::{QueryError, TraceLakeReader};

use crate::limits::SpanRateLimiter;
use crate::{AppState, CallerTenant, MAX_REQUEST_BYTES};
use batch::{MappedBatch, map_request, rejection_message};
use decode::{DecodeError, Encoding, decode_request, decompressed, request_encoding};

pub use attributes::MAX_ATTRIBUTE_BYTES;

/// The OTLP/HTTP traces path.
pub const TRACES_ROUTE: &str = "/otlp/v1/traces";

/// Retry-After, in seconds, while the server cannot write: its hot store is
/// still loading after a start, or it is read-only.
const UNAVAILABLE_RETRY_AFTER_SECS: u64 = 5;

/// Requests decompressed, decoded, and mapped at the same time. Each can
/// hold a 32 MiB body and what it decodes to; excess requests are rejected
/// so large or gzip-bomb requests cannot grow memory without bound.
const MAX_CONCURRENT_DECODES: usize = 4;

/// Distinct traces one export may read for duplicate suppression. Past this
/// budget, writing every span is safer than an unbounded dedupe pass.
const MAX_DEDUPE_TRACES: usize = 10_000;

/// Input spans one export may compare with their stored copies.
const MAX_DEDUPE_SPANS: usize = 100_000;
const _: () = assert!(MAX_DEDUPE_TRACES > 0);
const _: () = assert!(MAX_DEDUPE_SPANS > 0);

/// Settings of the OTLP endpoint.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OtlpSettings {
    /// Tenant of spans whose resource names none (`TRACELAKE_OTLP_TENANT`).
    pub default_tenant: Option<String>,
    /// Namespace of spans whose resource names none
    /// (`TRACELAKE_OTLP_NAMESPACE`).
    pub default_namespace: Option<String>,
    /// Spans per second each tenant may export, 0 for no limit
    /// (`TRACELAKE_OTLP_SPANS_PER_SECOND`).
    pub spans_per_second: u32,
    /// Spans a tenant may export at once, 0 for one second's worth
    /// (`TRACELAKE_OTLP_BURST_SPANS`).
    pub burst_spans: u32,
}

impl OtlpSettings {
    /// Reads the settings from the environment; unset or unreadable values
    /// keep their defaults.
    pub fn from_env() -> Self {
        Self::from_lookup(&|name| std::env::var(name).ok())
    }

    pub(crate) fn from_lookup(lookup: &impl Fn(&str) -> Option<String>) -> Self {
        let text = |name: &str| lookup(name).filter(|value| !value.is_empty());
        let number = |name: &str| text(name).and_then(|value| value.parse().ok()).unwrap_or(0);
        Self {
            default_tenant: text("TRACELAKE_OTLP_TENANT"),
            default_namespace: text("TRACELAKE_OTLP_NAMESPACE"),
            spans_per_second: number("TRACELAKE_OTLP_SPANS_PER_SECOND"),
            burst_spans: number("TRACELAKE_OTLP_BURST_SPANS"),
        }
    }
}

/// The endpoint's settings, its per-tenant span budgets, and the permits
/// of concurrent decodes.
pub struct OtlpState {
    settings: OtlpSettings,
    rate: SpanRateLimiter,
    decodes: Arc<Semaphore>,
}

impl OtlpState {
    /// State for these settings, with every tenant's span bucket full.
    pub fn new(settings: OtlpSettings) -> Self {
        let rate = SpanRateLimiter::new(settings.spans_per_second, settings.burst_spans);
        Self {
            settings,
            rate,
            decodes: Arc::new(Semaphore::new(MAX_CONCURRENT_DECODES)),
        }
    }
}

/// A request that stores nothing: its status, the message for the client,
/// and for 429 and 503 when to try again.
#[derive(Debug)]
struct Failure {
    status: StatusCode,
    message: String,
    retry_after: Option<Duration>,
}

impl Failure {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            retry_after: None,
        }
    }

    fn unavailable(message: impl Into<String>) -> Self {
        Self {
            retry_after: Some(Duration::from_secs(UNAVAILABLE_RETRY_AFTER_SECS)),
            ..Self::new(StatusCode::SERVICE_UNAVAILABLE, message)
        }
    }

    /// A server-side failure; the detail goes to stderr, not to the client.
    fn internal(error: &impl std::fmt::Display) -> Self {
        eprintln!("otlp export failed: {error}");
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
    }
}

impl From<DecodeError> for Failure {
    fn from(error: DecodeError) -> Self {
        match error {
            DecodeError::Unsupported(message) => {
                Self::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, message)
            }
            DecodeError::TooLarge { limit } => Self::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("body is larger than {limit} bytes once decompressed"),
            ),
            DecodeError::Malformed(message) => Self::new(StatusCode::BAD_REQUEST, message),
        }
    }
}

/// `POST /otlp/v1/traces`: stores the valid spans of an export request
/// and reports the rejected ones in `partial_success`. Answers in the
/// request's encoding.
pub async fn post_traces(
    State(state): State<AppState>,
    caller: Option<Extension<CallerTenant>>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    let encoding = match request_encoding(&headers) {
        Ok(encoding) => encoding,
        Err(error) => return failure_response(Encoding::Json, Failure::from(error)),
    };
    if let Err(failure) = check_writable(&state.db) {
        return failure_response(encoding, failure);
    }
    // Admission precedes body buffering, and there is no unbounded waiter
    // queue: four occupied decode slots reject another request immediately.
    let permit = match acquire_decode(&state.otlp) {
        Ok(permit) => permit,
        Err(failure) => return failure_response(encoding, failure),
    };
    let body = match to_bytes(body, MAX_REQUEST_BYTES).await {
        Ok(body) => body,
        Err(_) => {
            return failure_response(
                encoding,
                Failure::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    format!("body is larger than {MAX_REQUEST_BYTES} bytes"),
                ),
            );
        }
    };
    let caller = caller.map(|Extension(CallerTenant(tenant))| tenant);
    match export(&state, caller, headers, body, encoding, permit).await {
        Ok(batch) => export_response(encoding, &batch),
        Err(failure) => failure_response(encoding, failure),
    }
}

/// Takes one decode slot without queueing behind earlier requests.
fn acquire_decode(otlp: &Arc<OtlpState>) -> Result<OwnedSemaphorePermit, Failure> {
    Arc::clone(&otlp.decodes)
        .try_acquire_owned()
        .map_err(|_| Failure::unavailable("all OTLP decode slots are occupied; retry shortly"))
}

async fn export(
    state: &AppState,
    caller: Option<String>,
    headers: HeaderMap,
    body: Bytes,
    encoding: Encoding,
    permit: OwnedSemaphorePermit,
) -> Result<MappedBatch, Failure> {
    let mut batch = read_batch(&state.otlp, caller, headers, body, encoding, permit).await?;
    take_rate(&state.otlp.rate, &batch.spans)?;
    let changed = changed_spans(state, std::mem::take(&mut batch.spans)).await?;
    store(state, &changed).await?;
    Ok(batch)
}

/// Decompresses, decodes, and maps a body on a blocking thread, at most
/// [`MAX_CONCURRENT_DECODES`] at a time, so large bodies neither stall the
/// async workers nor pile up in memory.
async fn read_batch(
    otlp: &Arc<OtlpState>,
    caller: Option<String>,
    headers: HeaderMap,
    body: Bytes,
    encoding: Encoding,
    permit: OwnedSemaphorePermit,
) -> Result<MappedBatch, Failure> {
    let otlp = Arc::clone(otlp);
    spawn_decode(permit, move || -> Result<MappedBatch, Failure> {
        let bytes = decompressed(&headers, &body, MAX_REQUEST_BYTES)?;
        let decoded = decode_request(encoding, &bytes)?;
        Ok(map_request(
            &decoded.request,
            decoded.rejected,
            caller.as_deref(),
            &otlp.settings,
        ))
    })
    .await
    .map_err(|error| Failure::internal(&error))?
}

/// Runs blocking work while owning its admission permit. Dropping the
/// returned join handle detaches the work but cannot release the permit early.
fn spawn_decode<T, F>(
    permit: OwnedSemaphorePermit,
    work: F,
) -> tokio::task::JoinHandle<Result<T, Failure>>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, Failure> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
}

/// The answer while the hot store cannot take writes until a restart: a
/// 500, which exporters do not retry. The reason is in the server log.
const LOAD_FAILED: &str = "the hot store failed to load when the server started (see the server log); writes fail until it is restarted";

fn check_writable(db: &TraceLakeDb) -> Result<(), Failure> {
    if db.is_read_only() {
        return Err(Failure::unavailable("this server is read-only"));
    }
    if db.hot_load_failure().is_some() {
        return Err(Failure::new(StatusCode::INTERNAL_SERVER_ERROR, LOAD_FAILED));
    }
    if !db.hot_ready() {
        return Err(Failure::unavailable(
            "the hot store is not loaded yet after a start; retry shortly",
        ));
    }
    Ok(())
}

/// Takes the valid spans from their tenants' budgets, all or none.
fn take_rate(rate: &SpanRateLimiter, spans: &[Span]) -> Result<(), Failure> {
    let mut by_tenant: BTreeMap<&str, usize> = BTreeMap::new();
    for span in spans {
        *by_tenant.entry(span.tenant_id.as_str()).or_default() += 1;
    }
    let wanted: Vec<(&str, usize)> = by_tenant.into_iter().collect();
    rate.take(&wanted).map_err(|wait| Failure {
        retry_after: Some(wait),
        ..Failure::new(
            StatusCode::TOO_MANY_REQUESTS,
            "the tenant's OTLP span rate is exceeded; nothing was stored",
        )
    })
}

/// (tenant, namespace) to the distinct trace ids an export touches.
type TraceSets<'a> = BTreeMap<(&'a str, &'a str), BTreeSet<String>>;

/// (tenant, namespace, trace id, span id) of a span.
type SpanIdentity = (String, String, String, String);

fn identity(span: &Span) -> SpanIdentity {
    (
        span.tenant_id.clone(),
        span.namespace.clone(),
        span.trace_id.clone(),
        span.span_id.clone(),
    )
}

/// Drops every span identical to the copy already stored, hot or
/// compacted, so exporting the same batch again writes nothing.
///
/// The pass has a deadline and fixed trace/span budgets. A timeout or an
/// over-budget batch writes every span, preserving no-loss export semantics.
/// When stored copies cannot be read from the segment store (a file is
/// damaged or missing, or compaction kept overtaking the read), no span is
/// dropped either: a span stored twice is read once. A failure of the hot
/// store stays a failure because the replacement write could not be stored.
async fn changed_spans(state: &AppState, spans: Vec<Span>) -> Result<Vec<Span>, Failure> {
    let mut traces = TraceSets::new();
    for span in &spans {
        traces
            .entry((span.tenant_id.as_str(), span.namespace.as_str()))
            .or_default()
            .insert(span.trace_id.clone());
    }
    let trace_count = traces.values().map(BTreeSet::len).sum::<usize>();
    if spans.len() > MAX_DEDUPE_SPANS || trace_count > MAX_DEDUPE_TRACES {
        eprintln!(
            "otlp export: dedupe budget exceeded by {} spans in {trace_count} traces, so every span is written",
            spans.len()
        );
        return Ok(spans);
    }
    let deadline = state.limits.limits().query_timeout;
    let stored = match tokio::time::timeout(deadline, stored_spans(&state.reader, traces)).await {
        Ok(result) => result?,
        Err(_) => {
            eprintln!("otlp export: dedupe exceeded {deadline:?}, so every span is written");
            return Ok(spans);
        }
    };
    let Some(stored) = stored else {
        return Ok(spans);
    };
    Ok(spans
        .into_iter()
        .filter(|span| stored.get(&identity(span)) != Some(span))
        .collect())
}

/// Reads stored copies for the export's trace sets. `None` means an
/// unreadable segment store, for which the caller writes all input spans.
async fn stored_spans(
    reader: &TraceLakeReader,
    traces: TraceSets<'_>,
) -> Result<Option<HashMap<SpanIdentity, Span>>, Failure> {
    let mut stored = HashMap::new();
    for ((tenant_id, namespace), trace_ids) in traces {
        let trace_ids: Vec<String> = trace_ids.into_iter().collect();
        match reader.get_traces(tenant_id, namespace, &trace_ids).await {
            Ok(found) => {
                for span in found.into_values().flatten() {
                    stored.insert(identity(&span), span);
                }
            }
            Err(QueryError::Hot(error)) => return Err(ingest_failure(&error)),
            Err(error) => {
                eprintln!(
                    "otlp export: the stored copies could not be read, so every span is written: {error}"
                );
                return Ok(None);
            }
        }
    }
    Ok(Some(stored))
}

async fn store(state: &AppState, spans: &[Span]) -> Result<(), Failure> {
    if spans.is_empty() {
        return Ok(());
    }
    state
        .db
        .put_spans_replacing(spans)
        .await
        .map_err(|error| ingest_failure(&error))?;
    state.metrics.record_ingest_spans(spans.len());
    // As for POST /v1/spans: the schema is derived metadata, and a stored
    // batch is not reported as failed because it could not be updated.
    if let Err(error) = state.schemas.observe_spans(spans).await {
        eprintln!("path schema observation failed: {error}");
    }
    Ok(())
}

fn ingest_failure(error: &IngestError) -> Failure {
    match error {
        IngestError::ReadOnly | IngestError::Starting => Failure::unavailable(error.to_string()),
        IngestError::LoadFailed(_) => Failure::new(StatusCode::INTERNAL_SERVER_ERROR, LOAD_FAILED),
        _ => Failure::internal(error),
    }
}

/// 200 with an `ExportTraceServiceResponse`: empty when every span was
/// accepted, with `partial_success` when some were rejected.
fn export_response(encoding: Encoding, batch: &MappedBatch) -> Response {
    let partial = (!batch.rejected.is_empty()).then(|| ExportTracePartialSuccess {
        rejected_spans: batch.rejected.len() as i64,
        error_message: rejection_message(&batch.rejected, batch.received),
    });
    let body = match encoding {
        Encoding::Protobuf => ExportTraceServiceResponse {
            partial_success: partial,
        }
        .encode_to_vec(),
        // Written by hand for the protobuf JSON mapping: an int64 is a string.
        Encoding::Json => match partial {
            Some(partial) => json!({"partialSuccess": {
                "rejectedSpans": partial.rejected_spans.to_string(),
                "errorMessage": partial.error_message,
            }}),
            None => json!({}),
        }
        .to_string()
        .into_bytes(),
    };
    (
        StatusCode::OK,
        [(CONTENT_TYPE, encoding.content_type())],
        body,
    )
        .into_response()
}

/// `google.rpc.Status`, the body OTLP gives a failed protobuf request.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

/// The gRPC code closest to an HTTP status, for `google.rpc.Status`.
fn rpc_code(status: StatusCode) -> i32 {
    match status {
        StatusCode::BAD_REQUEST
        | StatusCode::PAYLOAD_TOO_LARGE
        | StatusCode::UNSUPPORTED_MEDIA_TYPE => 3, // INVALID_ARGUMENT
        StatusCode::FORBIDDEN => 7,            // PERMISSION_DENIED
        StatusCode::TOO_MANY_REQUESTS => 8,    // RESOURCE_EXHAUSTED
        StatusCode::SERVICE_UNAVAILABLE => 14, // UNAVAILABLE
        _ => 13,                               // INTERNAL
    }
}

/// A failure as `{"error": ...}` for JSON requests or a `google.rpc.Status`
/// for protobuf ones, with Retry-After in whole seconds, at least 1.
fn failure_response(encoding: Encoding, failure: Failure) -> Response {
    let body = match encoding {
        Encoding::Protobuf => RpcStatus {
            code: rpc_code(failure.status),
            message: failure.message,
        }
        .encode_to_vec(),
        Encoding::Json => json!({"error": failure.message}).to_string().into_bytes(),
    };
    let mut response = (
        failure.status,
        [(CONTENT_TYPE, encoding.content_type())],
        body,
    )
        .into_response();
    if let Some(wait) = failure.retry_after {
        let seconds = wait.as_secs_f64().ceil().max(1.0) as u64;
        response
            .headers_mut()
            .insert(RETRY_AFTER, HeaderValue::from(seconds));
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{mpsc, oneshot};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_decodes_hold_every_permit_until_blocking_work_ends() {
        let otlp = Arc::new(OtlpState::new(OtlpSettings::default()));
        let permits: Vec<_> = (0..MAX_CONCURRENT_DECODES)
            .map(|_| acquire_decode(&otlp).expect("a decode slot"))
            .collect();
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (finished_tx, mut finished_rx) = mpsc::unbounded_channel();
        let mut releases = Vec::new();
        let mut tasks = Vec::new();
        for permit in permits {
            let (release_tx, release_rx) = oneshot::channel();
            releases.push(release_tx);
            let (started_tx, finished_tx) = (started_tx.clone(), finished_tx.clone());
            tasks.push(spawn_decode(permit, move || {
                started_tx
                    .send(())
                    .map_err(|error| Failure::internal(&error))?;
                release_rx
                    .blocking_recv()
                    .map_err(|error| Failure::internal(&error))?;
                finished_tx
                    .send(())
                    .map_err(|error| Failure::internal(&error))?;
                Ok(())
            }));
        }
        for _ in 0..MAX_CONCURRENT_DECODES {
            tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
                .await
                .expect("blocking work starts")
                .expect("started sender remains open");
        }

        // Dropping every JoinHandle models client disconnects. It detaches
        // blocking work; it must not admit a fifth decode.
        drop(tasks);
        assert_eq!(otlp.decodes.available_permits(), 0);
        let busy = acquire_decode(&otlp).expect_err("the fifth is rejected");
        assert_eq!(busy.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            busy.retry_after,
            Some(Duration::from_secs(UNAVAILABLE_RETRY_AFTER_SECS))
        );

        for release in releases {
            release.send(()).expect("blocking work is still running");
        }
        for _ in 0..MAX_CONCURRENT_DECODES {
            tokio::time::timeout(Duration::from_secs(5), finished_rx.recv())
                .await
                .expect("blocking work finishes")
                .expect("finished sender remains open");
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while otlp.decodes.available_permits() < MAX_CONCURRENT_DECODES {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all permits return after blocking work");
        assert!(acquire_decode(&otlp).is_ok());
    }
}
