//! Read-path endpoints: trace fetch and search.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;
use std::collections::BTreeMap;
use tracelake_core::{NamespaceSchema, PathDeclaration, Trace};
use tracelake_query::{AggregateRequest, AggregateResult, QueryError, TraceSearch, TraceSummary};

use crate::limits::LimitError;

use crate::AppState;
use crate::ingest_handler::ErrorBody;

/// Body of `POST /v1/traces/search`: routing ids plus the filters.
#[derive(Debug, Deserialize)]
pub struct SearchBody {
    pub tenant_id: String,
    pub namespace: String,
    #[serde(flatten)]
    pub search: TraceSearch,
}

/// Fetches one full trace: hot spans merged with compacted segments.
pub async fn get_trace(
    State(state): State<AppState>,
    Path((tenant_id, namespace, trace_id)): Path<(String, String, String)>,
) -> Result<(StatusCode, Json<Trace>), (StatusCode, Json<ErrorBody>)> {
    let trace = state
        .limits
        .run(
            &tenant_id,
            state.reader.get_trace(&tenant_id, &namespace, &trace_id),
        )
        .await
        .map_err(limit_response)?
        .map_err(|error| query_error_response(&error))?;

    match trace {
        Some(trace) => Ok((StatusCode::OK, Json(trace))),
        None => Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("trace {trace_id} not found"),
            }),
        )),
    }
}

/// Searches traces by span status, model, and time range.
pub async fn post_search(
    State(state): State<AppState>,
    Json(body): Json<SearchBody>,
) -> Result<(StatusCode, Json<Vec<TraceSummary>>), (StatusCode, Json<ErrorBody>)> {
    let summaries = state
        .limits
        .run(
            &body.tenant_id,
            state
                .reader
                .search_traces(&body.tenant_id, &body.namespace, &body.search),
        )
        .await
        .map_err(limit_response)?
        .map_err(|error| query_error_response(&error))?;

    Ok((StatusCode::OK, Json(summaries)))
}

/// Body of `POST /v1/spans/aggregate`: routing ids plus the aggregate request.
#[derive(Debug, Deserialize)]
pub struct SpanAggregateBody {
    pub tenant_id: String,
    pub namespace: String,
    #[serde(flatten)]
    pub request: AggregateRequest,
}

/// Groups and aggregates the span column files.
pub async fn post_span_aggregate(
    State(state): State<AppState>,
    Json(body): Json<SpanAggregateBody>,
) -> Result<(StatusCode, Json<AggregateResult>), (StatusCode, Json<ErrorBody>)> {
    let result = state
        .limits
        .run(
            &body.tenant_id,
            state
                .reader
                .aggregate_spans(&body.tenant_id, &body.namespace, &body.request),
        )
        .await
        .map_err(limit_response)?
        .map_err(|error| query_error_response(&error))?;

    Ok((StatusCode::OK, Json(result)))
}

#[derive(Debug, Deserialize)]
/// Body of `PUT /v1/namespaces/{tenant}/{namespace}/schema`.
pub struct PathSchemaBody {
    pub paths: BTreeMap<String, PathDeclaration>,
}

/// Declares or updates custom paths for one namespace.
pub async fn put_path_schema(
    State(state): State<AppState>,
    Path((tenant_id, namespace)): Path<(String, String)>,
    Json(body): Json<PathSchemaBody>,
) -> Result<(StatusCode, Json<NamespaceSchema>), (StatusCode, Json<ErrorBody>)> {
    validate_namespace(&tenant_id, &namespace)?;
    if body.paths.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorBody {
                error: "at least one path declaration is required".to_string(),
            }),
        ));
    }

    let schema = state
        .schemas
        .declare_paths(&tenant_id, &namespace, &body.paths)
        .await
        .map_err(|error| {
            let status = match &error {
                tracelake_compact::CompactError::PathSchema(_) => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            if status == StatusCode::INTERNAL_SERVER_ERROR {
                eprintln!("internal error: {error}");
            }
            (
                status,
                Json(ErrorBody {
                    error: if status == StatusCode::BAD_REQUEST {
                        error.to_string()
                    } else {
                        "internal error".to_string()
                    },
                }),
            )
        })?;

    Ok((StatusCode::OK, Json(schema)))
}

/// Reads the inferred path schema for one namespace.
pub async fn get_path_schema(
    State(state): State<AppState>,
    Path((tenant_id, namespace)): Path<(String, String)>,
) -> Result<(StatusCode, Json<NamespaceSchema>), (StatusCode, Json<ErrorBody>)> {
    validate_namespace(&tenant_id, &namespace)?;

    match state.schemas.read_schema(&tenant_id, &namespace).await {
        Ok(Some(schema)) => Ok((StatusCode::OK, Json(schema))),
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("no path schema for {tenant_id}/{namespace}"),
            }),
        )),
        Err(error) => {
            eprintln!("internal error: {error}");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorBody {
                    error: "internal error".to_string(),
                }),
            ))
        }
    }
}

fn validate_namespace(
    tenant_id: &str,
    namespace: &str,
) -> Result<(), (StatusCode, Json<ErrorBody>)> {
    tracelake_core::validate_path_segment("tenant_id", tenant_id)
        .and_then(|_| tracelake_core::validate_path_segment("namespace", namespace))
        .map_err(|error| {
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorBody {
                    error: error.to_string(),
                }),
            )
        })
}

/// Maps a rejected request: too many in flight, or the timeout elapsed.
pub(crate) fn limit_response(error: LimitError) -> (StatusCode, Json<ErrorBody>) {
    match error {
        LimitError::Timeout => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(ErrorBody {
                error: "query timed out".to_string(),
            }),
        ),
        LimitError::Busy => (
            StatusCode::TOO_MANY_REQUESTS,
            Json(ErrorBody {
                error: "too many concurrent queries for tenant".to_string(),
            }),
        ),
        LimitError::RateLimited => (
            StatusCode::TOO_MANY_REQUESTS,
            Json(ErrorBody {
                error: "tenant read rate exceeded".to_string(),
            }),
        ),
    }
}

/// Maps query failures to status codes: invalid arguments are client
/// errors, storage failures are server errors.
fn query_error_response(error: &QueryError) -> (StatusCode, Json<ErrorBody>) {
    let status = match error {
        QueryError::Key(_) | QueryError::Aggregate { .. } | QueryError::Record(_) => {
            StatusCode::BAD_REQUEST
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
