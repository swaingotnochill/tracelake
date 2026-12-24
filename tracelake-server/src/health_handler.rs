//! Liveness and readiness endpoints for deployment probes.

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::Serialize;

use crate::AppState;
use std::sync::atomic::Ordering;

/// Health response returned by `/health` and `/health/live`.
#[derive(Debug, Serialize)]
pub struct HealthBody {
    pub status: &'static str,
    pub version: &'static str,
    pub read_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
}

/// Readiness probe: 200 once the hot store has finished loading, 503 while
/// it is still loading, after its load failed, or after another writer fenced it.
pub async fn get_health(State(state): State<AppState>) -> (StatusCode, Json<HealthBody>) {
    let body = |status, reason| HealthBody {
        status,
        version: env!("CARGO_PKG_VERSION"),
        read_only: state.db.is_read_only(),
        reason,
    };
    if state.fenced.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(body("unavailable", Some("fenced by another writer"))),
        );
    }
    if state.db.hot_ready() {
        return (StatusCode::OK, Json(body("ok", None)));
    }
    if state.db.hot_load_failure().is_some() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(body("unavailable", Some("hot store failed to load"))),
        );
    }
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(body("starting", Some("hot store is still loading"))),
    )
}

/// Liveness probe: 200 while the HTTP process answers requests.
pub async fn get_live(State(state): State<AppState>) -> (StatusCode, Json<HealthBody>) {
    (
        StatusCode::OK,
        Json(HealthBody {
            status: "ok",
            version: env!("CARGO_PKG_VERSION"),
            read_only: state.db.is_read_only(),
            reason: None,
        }),
    )
}
