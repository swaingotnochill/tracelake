//! Write-path endpoints: span ingest and compaction.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::http::header::RETRY_AFTER;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tracelake_core::Span;
use tracelake_ingest::IngestError;

use crate::AppState;
use crate::query_handler::limit_response;

/// Uniform error returned by the JSON API handlers.
pub(crate) type ApiError = (StatusCode, Json<ErrorBody>);

/// Refuses every mutation before it can touch either the hot or segment store.
pub(crate) fn check_writable(state: &AppState) -> Result<(), ApiError> {
    if state.db.is_read_only() {
        return Err(ingest_error_response(&IngestError::ReadOnly));
    }
    Ok(())
}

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
) -> Result<(StatusCode, Json<WrittenBody>), ApiError> {
    check_writable(&state)?;
    let mut tenants: Vec<&str> = body
        .spans
        .iter()
        .map(|span| span.tenant_id.as_str())
        .collect();
    tenants.sort_unstable();
    tenants.dedup();
    state
        .limits
        .run_write(&tenants, state.db.put_spans(&body.spans))
        .await
        .map_err(limit_response)?
        .map_err(|error| ingest_error_response(&error))?;
    state.metrics.record_ingest_spans(body.spans.len());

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
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    check_writable(&state)?;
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

/// Deletes every trace whose latest span, hot or compacted, starts before a
/// cutoff.
pub async fn post_retention(
    State(state): State<AppState>,
    Json(body): Json<RetentionBody>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    check_writable(&state)?;
    // Held from the read of the segments to the write in the hot store. A
    // compaction pass in between could move a trace's newest span out of the
    // hot store after the segments were read, and the trace would look
    // expired. The hot store checks for that itself and would refuse the
    // delete; holding the gate means it never has to.
    let _guard = state.compact_lock.lock().await;
    let compacted = tracelake_compact::compacted_traces(
        &state.store,
        &state.base_path,
        &state.db,
        &body.tenant_id,
        &body.namespace,
    )
    .await
    .map_err(|error| match error {
        tracelake_compact::CompactError::Key(error) => {
            ingest_error_response(&IngestError::Key(error))
        }
        error => error_response(&error),
    })?;
    let deleted_traces = state
        .db
        .delete_traces_before(&body.tenant_id, &body.namespace, body.before, &compacted)
        .await
        .map_err(|error| ingest_error_response(&error))?;

    Ok((
        StatusCode::OK,
        Json(json!({ "deleted_traces": deleted_traces })),
    ))
}

/// Compacts the hot store into segments on the segment store. Runs one
/// compaction per (tenant, namespace) present in the hot store.
pub async fn post_compact(State(state): State<AppState>) -> Response {
    if let Err(error) = check_writable(&state) {
        return error.into_response();
    }
    // The pass runs in a tracked task so a disconnect cannot stop it halfway.
    // Shutdown refuses new passes and joins this task before closing the DB.
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let background = Arc::clone(&state.background);
    let spawned = background.spawn(async move {
        let result = state.compact_once().await;
        result_tx.send(result).ok();
    });
    if !spawned {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorBody {
                error: "server is shutting down".to_string(),
            }),
        )
            .into_response();
    }
    match result_rx.await {
        Ok(Ok((segments, record_segments))) => (
            StatusCode::OK,
            Json(json!({ "segments": segments, "record_segments": record_segments })),
        )
            .into_response(),
        Ok(Err(error)) => compact_error_response(&error),
        Err(error) => error_response(&error).into_response(),
    }
}

/// Maps ingest failures to status codes: invalid spans are client errors,
/// everything else is a server failure.
fn ingest_error_response(error: &IngestError) -> (StatusCode, Json<ErrorBody>) {
    let status = match error {
        IngestError::Key(_) | IngestError::Summary(_) => StatusCode::BAD_REQUEST,
        IngestError::ReadOnly | IngestError::Starting | IngestError::SegmentsChanged => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };

    if status == StatusCode::INTERNAL_SERVER_ERROR {
        eprintln!("internal error: {error}");
        return (
            status,
            Json(ErrorBody {
                error: "internal error".to_string(),
            }),
        );
    }

    (
        status,
        Json(ErrorBody {
            error: error.to_string(),
        }),
    )
}

/// Maps a compaction failure: 503 while the hot store is still loading after a
/// restart; 503 with a `Retry-After` header while another compactor holds a
/// manifest's lock file, which after a kill lasts until the killed server's
/// lease runs out; otherwise a 500.
pub(crate) fn compact_error_response(error: &tracelake_compact::CompactError) -> Response {
    let unavailable = || {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorBody {
                error: error.to_string(),
            }),
        )
    };
    match error {
        tracelake_compact::CompactError::Scan(IngestError::Starting) => {
            unavailable().into_response()
        }
        tracelake_compact::CompactError::ManifestLocked { remaining_ms, .. } => (
            [(RETRY_AFTER, retry_after_seconds(*remaining_ms).to_string())],
            unavailable(),
        )
            .into_response(),
        _ => error_response(error).into_response(),
    }
}

/// Whole seconds to wait for a lease with `remaining_ms` left, rounded up
/// and at least one.
pub(crate) fn retry_after_seconds(remaining_ms: u64) -> u64 {
    remaining_ms.div_ceil(1_000).max(1)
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
