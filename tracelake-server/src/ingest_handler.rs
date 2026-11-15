//! Write-path endpoints: span ingest and compaction.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::json;
use tracelake_core::Span;
use tracelake_ingest::IngestError;

use crate::AppState;
use crate::query_handler::limit_response;

/// Body of `POST /v1/spans`.
#[derive(Debug, Deserialize)]
pub struct SpansBody {
    pub spans: Vec<Span>,
}

/// Acknowledgement of `POST /v1/spans`.
#[derive(Debug, serde::Serialize)]
pub struct WrittenBody {
    pub written: usize,
}

/// Error body for every failing endpoint.
#[derive(Debug, serde::Serialize)]
pub struct ErrorBody {
    pub error: String,
}

/// Ingests a batch of spans into the hot store.
pub async fn post_spans(
    State(state): State<AppState>,
    Json(body): Json<SpansBody>,
) -> Result<(StatusCode, Json<WrittenBody>), (StatusCode, Json<ErrorBody>)> {
    let mut tenants: Vec<&str> = body
        .spans
        .iter()
        .map(|span| span.tenant_id.as_str())
        .collect();
    tenants.sort_unstable();
    tenants.dedup();
    for tenant in tenants {
        state.limits.check_rate(tenant).map_err(limit_response)?;
    }

    state
        .db
        .put_spans(&body.spans)
        .await
        .map_err(|error| ingest_error_response(&error))?;

    // Schema inference is derived metadata. A durable span write must not be
    // reported as failed because its schema could not be updated.
    if let Err(error) = state.schemas.observe_spans(&body.spans).await {
        eprintln!("path schema observation failed: {error}");
    }

    Ok((
        StatusCode::OK,
        Json(WrittenBody {
            written: body.spans.len(),
        }),
    ))
}

/// Deletes one trace and writes a tombstone that masks compacted copies.
pub async fn delete_trace(
    State(state): State<AppState>,
    Path((tenant_id, namespace, trace_id)): Path<(String, String, String)>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    let deleted_spans = state
        .db
        .delete_trace(&tenant_id, &namespace, &trace_id)
        .await
        .map_err(|error| ingest_error_response(&error))?;

    Ok((
        StatusCode::OK,
        Json(json!({ "deleted_spans": deleted_spans })),
    ))
}

/// Body of `POST /v1/retention`.
#[derive(Debug, Deserialize)]
pub struct RetentionBody {
    pub tenant_id: String,
    pub namespace: String,
    /// Traces whose latest span starts before this instant are deleted.
    pub before: chrono::DateTime<chrono::Utc>,
}

/// Deletes every trace that ends before a cutoff.
pub async fn post_retention(
    State(state): State<AppState>,
    Json(body): Json<RetentionBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    let deleted_traces = state
        .db
        .delete_traces_before(&body.tenant_id, &body.namespace, body.before)
        .await
        .map_err(|error| ingest_error_response(&error))?;

    Ok((
        StatusCode::OK,
        Json(json!({ "deleted_traces": deleted_traces })),
    ))
}

/// Compacts the hot store into segments on the segment store. Runs one
/// compaction per (tenant, namespace) present in the hot store.
pub async fn post_compact(
    State(state): State<AppState>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorBody>)> {
    if state.db.is_read_only() {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorBody {
                error: "database is read-only".to_string(),
            }),
        ));
    }
    let (segments, record_segments) = state
        .compact_once()
        .await
        .map_err(|error| error_response(&error))?;

    Ok((
        StatusCode::OK,
        Json(json!({ "segments": segments, "record_segments": record_segments })),
    ))
}

/// Maps ingest failures to status codes: invalid spans are client errors,
/// everything else is a server failure.
fn ingest_error_response(error: &IngestError) -> (StatusCode, Json<ErrorBody>) {
    let status = match error {
        IngestError::Key(_) => StatusCode::BAD_REQUEST,
        IngestError::ReadOnly => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };

    (
        status,
        Json(ErrorBody {
            error: error.to_string(),
        }),
    )
}

/// Maps any other failure to a 500. The detail goes to stderr, not the client,
/// because it can name object store paths and internal identifiers.
fn error_response(error: &impl std::fmt::Display) -> (StatusCode, Json<ErrorBody>) {
    eprintln!("internal error: {error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ErrorBody {
            error: "internal error".to_string(),
        }),
    )
}
