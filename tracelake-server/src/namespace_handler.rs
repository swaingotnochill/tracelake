//! Namespace listing: every (tenant, namespace) that holds data.

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use slatedb::object_store::ObjectStore;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use tokio::task::JoinSet;
use tracelake_compact::{list_namespace_dirs, read_manifest};
use tracelake_core::NamespaceStats;

use crate::ingest_handler::ErrorBody;
use crate::query_handler::limit_response;
use crate::{AppState, CallerTenant};

/// Segment manifests read at the same time while counting compacted spans.
/// Each read is one object fetch and one JSON parse.
const MANIFEST_READS_IN_FLIGHT: usize = 16;

/// Limiter key for a listing across every tenant. No tenant can be named
/// with an empty id, so this never shares a budget with a real tenant.
const ALL_TENANTS_LIMIT_KEY: &str = "";

/// Query string of `GET /v1/namespaces`.
#[derive(Debug, Default, Deserialize)]
pub struct NamespacesQuery {
    /// Lists only this tenant's namespaces.
    pub tenant_id: Option<String>,
}

/// One (tenant, namespace) pair in the listing.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct NamespaceEntry {
    pub tenant_id: String,
    pub namespace: String,
    /// Spans the namespace holds: its hot span keys plus the spans of its
    /// compacted segments.
    pub span_count: u64,
    /// Server clock at the last write the namespace accepted, as RFC 3339 UTC
    /// with milliseconds. `None` when no write has been recorded.
    pub last_write_time: Option<String>,
}

/// Response of `GET /v1/namespaces`, sorted by tenant then namespace.
#[derive(Debug, Serialize)]
pub struct NamespaceList {
    pub namespaces: Vec<NamespaceEntry>,
}

type ErrorResponse = (StatusCode, Json<ErrorBody>);

/// Lists every (tenant, namespace) with spans, records, tombstones, segments,
/// table schemas, or path schemas, each with its span count and last write
/// time. A tenant-scoped token only ever sees its own tenant; `?tenant_id=`
/// narrows an open or admin listing to one tenant.
pub async fn get_namespaces(
    State(state): State<AppState>,
    caller: Option<Extension<CallerTenant>>,
    Query(query): Query<NamespacesQuery>,
) -> Result<(StatusCode, Json<NamespaceList>), ErrorResponse> {
    let tenant = match caller {
        Some(Extension(CallerTenant(tenant))) => Some(tenant),
        None => query.tenant_id,
    };
    if let Some(tenant) = &tenant {
        tracelake_core::validate_path_segment("tenant_id", tenant).map_err(|error| {
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorBody {
                    error: error.to_string(),
                }),
            )
        })?;
    }

    let limit_key = tenant.as_deref().unwrap_or(ALL_TENANTS_LIMIT_KEY);
    let namespaces = state
        .limits
        .run(limit_key, list_namespaces(&state, tenant.as_deref()))
        .await
        .map_err(limit_response)??;

    Ok((StatusCode::OK, Json(NamespaceList { namespaces })))
}

/// Merges the hot store and the segment store. The hot store is read first:
/// compaction writes segments before it deletes hot keys, so a namespace
/// being compacted is seen in at least one of the two, and its spans are
/// counted at least once.
///
/// The hot side comes from the namespace statistics, one small key per
/// namespace. Only a store that no writer of this version has opened lacks
/// them; there the hot keys themselves are scanned.
async fn list_namespaces(
    state: &AppState,
    tenant: Option<&str>,
) -> Result<Vec<NamespaceEntry>, ErrorResponse> {
    let db = &state.db;
    let stats = db
        .namespace_stats(tenant)
        .await
        .map_err(|error| internal_error(&error))?;
    let complete = db
        .namespace_stats_complete()
        .await
        .map_err(|error| internal_error(&error))?;
    let mut found: BTreeSet<(String, String)> = stats.keys().cloned().collect();
    if !complete {
        let hot = db.list_namespaces(tenant).await;
        found.extend(hot.map_err(|error| internal_error(&error))?);
    }
    let compacted = list_namespace_dirs(&state.store, &state.base_path, tenant)
        .await
        .map_err(|error| internal_error(&error))?;
    found.extend(compacted.iter().cloned());
    let compacted_spans = compacted_span_counts(state, compacted).await?;

    let mut entries = Vec::with_capacity(found.len());
    for name in found {
        let hot_spans = hot_span_count(state, &name, stats.get(&name), complete).await?;
        let compacted_spans = compacted_spans.get(&name).copied().unwrap_or(0);
        let last_write_time = stats.get(&name).and_then(format_write_time);
        entries.push(NamespaceEntry {
            tenant_id: name.0,
            namespace: name.1,
            span_count: hot_spans.saturating_add(compacted_spans),
            last_write_time,
        });
    }
    Ok(entries)
}

/// Hot span keys of one namespace: the recorded count when the statistics
/// cover the store, a scan of the keys otherwise. A recorded count can be
/// negative for a moment when deletes race; it is shown as zero.
async fn hot_span_count(
    state: &AppState,
    name: &(String, String),
    recorded: Option<&NamespaceStats>,
    complete: bool,
) -> Result<u64, ErrorResponse> {
    if complete {
        let hot_spans = recorded.map_or(0, |stats| stats.hot_spans);
        return Ok(u64::try_from(hot_spans).unwrap_or(0));
    }
    state
        .db
        .count_namespace_spans(&name.0, &name.1)
        .await
        .map_err(|error| internal_error(&error))
}

/// Compacted span count of every namespace that has a segment directory. The
/// manifests are read [`MANIFEST_READS_IN_FLIGHT`] at a time, so the wait
/// grows with the number of namespaces divided by that, not with their sum.
async fn compacted_span_counts(
    state: &AppState,
    names: BTreeSet<(String, String)>,
) -> Result<HashMap<(String, String), u64>, ErrorResponse> {
    let mut counts = HashMap::with_capacity(names.len());
    let mut names = names.into_iter();
    let mut reads = JoinSet::new();

    loop {
        while reads.len() < MANIFEST_READS_IN_FLIGHT
            && let Some(name) = names.next()
        {
            let store = Arc::clone(&state.store);
            let base_path = state.base_path.clone();
            reads.spawn(async move {
                let count = compacted_span_count(&store, &base_path, &name).await;
                (name, count)
            });
        }
        let Some(read) = reads.join_next().await else {
            return Ok(counts);
        };
        let (name, count) = read.map_err(|error| internal_error(&error))?;
        counts.insert(name, count.map_err(|error| internal_error(&error))?);
    }
}

/// Spans in one namespace's compacted segments, summed from its manifest.
async fn compacted_span_count(
    store: &Arc<dyn ObjectStore>,
    base_path: &str,
    name: &(String, String),
) -> Result<u64, tracelake_compact::CompactError> {
    let manifest = read_manifest(store, base_path, &name.0, &name.1).await?;
    Ok(manifest.map_or(0, |manifest| {
        manifest
            .segments
            .iter()
            .map(|segment| segment.span_count)
            .sum()
    }))
}

/// Formats a recorded write time as RFC 3339 UTC with milliseconds.
fn format_write_time(stats: &NamespaceStats) -> Option<String> {
    let written = DateTime::<Utc>::from_timestamp_millis(stats.last_write_ms?)?;
    Some(written.to_rfc3339_opts(SecondsFormat::Millis, true))
}

/// A 500 whose detail goes to stderr, not the client.
fn internal_error(error: &impl std::fmt::Display) -> ErrorResponse {
    eprintln!("internal error: {error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ErrorBody {
            error: "internal error".to_string(),
        }),
    )
}
