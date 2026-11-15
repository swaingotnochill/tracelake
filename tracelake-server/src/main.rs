//! TraceLake HTTP server entry point.

use std::sync::Arc;
use std::time::Duration;
use tracelake_ingest::TraceLakeDb;
use tracelake_server::limits::Limits;
use tracelake_server::store::StoreSettings;
use tracelake_server::{AppState, build_router};

/// Address the server binds when `TRACELAKE_ADDR` is unset. Loopback is the
/// safe default because the alpha has no authentication.
const DEFAULT_ADDR: &str = "127.0.0.1:8080";

#[tokio::main]
async fn main() {
    let addr: std::net::SocketAddr = std::env::var("TRACELAKE_ADDR")
        .unwrap_or_else(|_| DEFAULT_ADDR.to_string())
        .parse()
        .expect("TRACELAKE_ADDR must be a valid socket address");

    let settings = StoreSettings::from_env().expect("store settings should be valid");
    let store = settings.open().expect("object store should open");

    let read_only = env_bool("TRACELAKE_READ_ONLY", false);
    let db = if read_only {
        TraceLakeDb::open_read_only(Arc::clone(&store), &settings.hot_path())
            .await
            .expect("read-only hot store should open")
    } else {
        TraceLakeDb::open(Arc::clone(&store), &settings.hot_path())
            .await
            .expect("hot store should open")
    };

    let limits = Limits {
        query_timeout: Duration::from_millis(env_u64("TRACELAKE_QUERY_TIMEOUT_MS", 30_000)),
        max_concurrent_per_tenant: env_u64("TRACELAKE_TENANT_CONCURRENCY", 16) as usize,
        max_reads_per_second: env_u64("TRACELAKE_TENANT_RATE", 0) as u32,
    };
    let mut state = AppState::with_limits(db, store, &settings.segment_path(), limits)
        .with_api_token(std::env::var("TRACELAKE_API_TOKEN").ok());
    if let Ok(spec) = std::env::var("TRACELAKE_TENANT_TOKENS") {
        state = state.with_tenant_tokens(&spec);
    }
    let compact_interval_ms = env_u64("TRACELAKE_COMPACT_INTERVAL_MS", 30_000);
    if !read_only && compact_interval_ms > 0 {
        let background = state.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(compact_interval_ms)).await;
                if let Err(error) = background.compact_once().await {
                    eprintln!("background compaction failed: {error}");
                }
            }
        });
    }
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("server address should bind");

    println!("tracelake listening on http://{addr}");
    println!("store: {}", settings.describe());
    println!(
        "limits: query timeout {} ms, {} concurrent reads per tenant",
        limits.query_timeout.as_millis(),
        limits.max_concurrent_per_tenant
    );
    println!(
        "read only: {read_only}; background compaction interval: {compact_interval_ms} ms (0 disables)"
    );
    println!("endpoints:");
    println!("  POST /v1/spans                                  ingest a batch of spans");
    println!("  POST /v1/compact                                compact the hot store");
    println!("  GET  /v1/traces/{{tenant_id}}/{{namespace}}/{{trace_id}}   fetch one full trace");
    println!("  POST /v1/traces/search                          search by status/model/time");

    axum::serve(listener, app)
        .await
        .expect("server should serve");
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_bool(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .map(|value| matches!(value.as_str(), "1" | "true" | "TRUE" | "yes"))
        .unwrap_or(default)
}
