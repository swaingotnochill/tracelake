//! Starts the HTTP server from its environment variables. The
//! `tracelake-server` binary calls this, and so does the chaos test harness
//! (`tracelake-chaos`), which runs the server as a child process of itself.

use crate::limits::Limits;
use crate::store::StoreSettings;
use crate::{AppState, build_router};
use std::sync::Arc;
use std::time::Duration;
use tracelake_compact::LocalManifests;
use tracelake_ingest::TraceLakeDb;

/// Address the server binds when `TRACELAKE_ADDR` is unset. Loopback is the
/// safe default because the alpha has no authentication.
const DEFAULT_ADDR: &str = "127.0.0.1:8080";

/// Opens the stores named by the environment, starts the background work,
/// and serves until the process ends. Panics when the configuration is not
/// usable, like the binary always did.
pub async fn serve_from_env() {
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
    let ui_dir = std::env::var("TRACELAKE_UI_DIR")
        .unwrap_or_else(|_| crate::ui_handler::DEFAULT_UI_DIR.to_string());
    let mut state = AppState::with_limits(db, store, &settings.segment_path(), limits)
        .with_ui_dir(&ui_dir)
        .with_api_token(std::env::var("TRACELAKE_API_TOKEN").ok())
        .with_otlp(crate::otlp::OtlpSettings::from_env());
    if let Ok(spec) = std::env::var("TRACELAKE_TENANT_TOKENS") {
        state = state.with_tenant_tokens(&spec);
    }
    if let Some(root) = settings.local_root() {
        let lease = Duration::from_millis(env_u64("TRACELAKE_MANIFEST_LEASE_MS", 30_000));
        let local = LocalManifests::new(root, tracelake_compact::process_owner());
        state = state
            .with_local_manifests(local.with_lease(lease))
            .with_orphan_grace(Duration::from_millis(env_u64(
                "TRACELAKE_ORPHAN_GRACE_MS",
                900_000,
            )));
    }
    if !read_only {
        let background = state.clone();
        tokio::spawn(async move { background.start_up_maintenance().await });
        let fenced = state.clone();
        tokio::spawn(async move { fenced.give_up_manifest_locks_when_fenced().await });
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

    if tracelake_compact::failpoint::compiled() {
        eprintln!(
            "WARNING: this build contains test crash points (cargo feature `failpoints`):              {} can make the server kill itself. Do not serve real data with it; build              the server alone with `cargo build -p tracelake-server` to leave them out.",
            tracelake_compact::failpoint::ENV
        );
    }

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
    println!(
        "  POST /otlp/v1/traces                            OTLP/HTTP trace export (protobuf or JSON)"
    );
    println!("  POST /v1/compact                                compact the hot store");
    println!("  GET  /v1/traces/{{tenant_id}}/{{namespace}}/{{trace_id}}   fetch one full trace");
    println!("  POST /v1/traces/search                          search, sort, and page traces");
    println!(
        "  GET  /v1/traces/{{tenant_id}}/{{namespace}}/{{trace_id}}/spans/{{span_id}}/payload   one span's input and output"
    );
    println!(
        "  GET  /v1/namespaces/{{tenant_id}}/{{namespace}}/schema   paths, models, tags, span types, score names"
    );
    println!("  GET  /v1/namespaces[?tenant_id=...]             list namespaces that hold data");
    println!("  GET  /ui                                        web viewer, served from {ui_dir}");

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
