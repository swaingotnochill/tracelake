//! Read-path endpoints: trace fetch and search.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header::CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tracelake_core::{NamespaceSchema, PathDeclaration, Trace};
use tracelake_ingest::IngestError;
use tracelake_query::trace_search::{NamespaceValues, SearchRequest, SearchResponse, SpanPayload};
use tracelake_query::{AggregateRequest, AggregateResult, QueryError};

use crate::limits::LimitError;

use crate::ingest_handler::{ErrorBody, check_writable};
use crate::{AppState, MAX_RESULT_LIMIT};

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

/// Searches traces: filters, sort, and one keyset page. The body is parsed
/// here rather than by an extractor so that every malformed body, including
/// an unknown field, is a 400 with the parser's message.
pub async fn post_search(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<(StatusCode, Json<SearchResponse>), (StatusCode, Json<ErrorBody>)> {
    let is_json = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !is_json {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(ErrorBody {
                error: "content-type must be application/json".to_string(),
            }),
        ));
    }
    let request = SearchRequest::from_json(&body).map_err(|error| query_error_response(&error))?;
    let tenant_id = request.tenant_id.clone();
    let response = state
        .limits
        .run(&tenant_id, state.reader.search_page(request))
        .await
        .map_err(limit_response)?
        .map_err(|error| query_error_response(&error))?;

    Ok((StatusCode::OK, Json(response)))
}

/// Returns one span's full input and output.
pub async fn get_span_payload(
    State(state): State<AppState>,
    Path((tenant_id, namespace, trace_id, span_id)): Path<(String, String, String, String)>,
) -> Result<(StatusCode, Json<SpanPayload>), (StatusCode, Json<ErrorBody>)> {
    let payload = state
        .limits
        .run(
            &tenant_id,
            state
                .reader
                .get_span_payload(&tenant_id, &namespace, &trace_id, &span_id),
        )
        .await
        .map_err(limit_response)?
        .map_err(|error| query_error_response(&error))?;

    match payload {
        Some(payload) => Ok((StatusCode::OK, Json(payload))),
        None => Err((
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("span {span_id} of trace {trace_id} not found"),
            }),
        )),
    }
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
    validate_result_limit(body.request.limit)?;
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
    check_writable(&state)?;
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

/// Body of `GET /v1/namespaces/{tenant}/{namespace}/schema`: the inferred
/// path schema plus the values the search filters can pick from.
#[derive(Debug, Serialize)]
pub struct SchemaResponse {
    #[serde(flatten)]
    pub schema: NamespaceSchema,
    #[serde(flatten)]
    pub values: NamespaceValues,
}

/// Reads the inferred path schema for one namespace, with its models, tags,
/// span types and score names. A namespace with spans but no attribute
/// paths has an empty `paths`; only a namespace with no data is a 404.
pub async fn get_path_schema(
    State(state): State<AppState>,
    Path((tenant_id, namespace)): Path<(String, String)>,
) -> Result<(StatusCode, Json<SchemaResponse>), (StatusCode, Json<ErrorBody>)> {
    validate_namespace(&tenant_id, &namespace)?;

    let schema = state
        .schemas
        .read_schema(&tenant_id, &namespace)
        .await
        .map_err(|error| {
            eprintln!("internal error: {error}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorBody {
                    error: "internal error".to_string(),
                }),
            )
        })?;
    let values = state
        .limits
        .run(
            &tenant_id,
            state.reader.namespace_values(&tenant_id, &namespace),
        )
        .await
        .map_err(limit_response)?
        .map_err(|error| query_error_response(&error))?;
    let schema = match schema {
        Some(schema) => schema,
        None if values.has_spans => NamespaceSchema::new(&tenant_id, &namespace, "spans"),
        None => {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ErrorBody {
                    error: format!("no data in {tenant_id}/{namespace}"),
                }),
            ));
        }
    };
    Ok((StatusCode::OK, Json(SchemaResponse { schema, values })))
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

/// Refuses a result limit above the server's hard maximum.
pub(crate) fn validate_result_limit(limit: usize) -> Result<(), (StatusCode, Json<ErrorBody>)> {
    if limit > MAX_RESULT_LIMIT {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorBody {
                error: format!("limit must be at most {MAX_RESULT_LIMIT}"),
            }),
        ));
    }
    Ok(())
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
        QueryError::Key(_)
        | QueryError::Aggregate { .. }
        | QueryError::Record(_)
        | QueryError::InvalidQuery { .. } => StatusCode::BAD_REQUEST,
        QueryError::Hot(IngestError::Starting) | QueryError::Overtaken { .. } => {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_that_compaction_kept_overtaking_answers_503_and_says_to_try_again() {
        let (status, body) = query_error_response(&QueryError::Overtaken { attempts: 5 });
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.0.error.contains("try again"), "{}", body.0.error);
    }
}
