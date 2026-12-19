//! Starts the HTTP server from its environment variables. The
//! `tracelake-server` binary calls this, and so does the chaos test harness
//! (`tracelake-chaos`), which runs the server as a child process of itself.

use crate::limits::Limits;
use crate::otlp::OtlpSettings;
use crate::store::StoreSettings;
use crate::{AppState, DEFAULT_COMPACT_MAX_SEGMENTS, DEFAULT_COMPACT_MAX_SPANS, build_router};
use slatedb::object_store::ObjectStore;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracelake_compact::LocalManifests;
use tracelake_core::SegmentTier;
use tracelake_ingest::TraceLakeDb;

/// Address the server binds when `TRACELAKE_ADDR` is unset. Loopback is the
/// safe default because the alpha has no authentication.
pub const DEFAULT_ADDR: &str = "127.0.0.1:8080";

/// Defaults for the environment settings read once at startup.
const DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_TENANT_CONCURRENCY: usize = 16;
const DEFAULT_TENANT_RATE_PER_SECOND: u32 = 0;
const DEFAULT_MANIFEST_LEASE_MS: u64 = 30_000;
const DEFAULT_ORPHAN_GRACE_MS: u64 = 900_000;
const DEFAULT_COMPACT_INTERVAL_MS: u64 = 30_000;

/// Startup configuration read once from the environment. Every background task
/// and hot path takes its limits from here, so changing or removing an
/// environment variable while the server runs cannot change behavior.
#[derive(Debug, Clone)]
struct ServerConfig {
    addr: SocketAddr,
    read_only: bool,
    limits: Limits,
    ui_dir: PathBuf,
    api_token: Option<String>,
    tenant_tokens: Option<String>,
    manifest_lease: Duration,
    orphan_grace: Duration,
    compact_interval: Duration,
    compact_max_spans: usize,
    compact_max_segments: usize,
    segment_tier: SegmentTier,
    otlp: OtlpSettings,
}

impl ServerConfig {
    /// Reads the process environment.
    fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads settings through an injected lookup, so startup parsing is
    /// deterministic and can be tested without mutating the process
    /// environment. Unreadable or out-of-range values keep their defaults.
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let addr = lookup("TRACELAKE_ADDR")
            .unwrap_or_else(|| DEFAULT_ADDR.to_string())
            .parse()
            .expect("TRACELAKE_ADDR must be a valid socket address");
        let otlp = OtlpSettings::from_lookup(&lookup);
        Self {
            addr,
            read_only: env_bool(&lookup, "TRACELAKE_READ_ONLY", false),
            limits: Limits {
                query_timeout: Duration::from_millis(env_u64(
                    &lookup,
                    "TRACELAKE_QUERY_TIMEOUT_MS",
                    DEFAULT_QUERY_TIMEOUT_MS,
                )),
                max_concurrent_per_tenant: env_usize(
                    &lookup,
                    "TRACELAKE_TENANT_CONCURRENCY",
                    DEFAULT_TENANT_CONCURRENCY,
                ),
                max_reads_per_second: env_u32(
                    &lookup,
                    "TRACELAKE_TENANT_RATE",
                    DEFAULT_TENANT_RATE_PER_SECOND,
                ),
            },
            ui_dir: lookup("TRACELAKE_UI_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(crate::ui_handler::DEFAULT_UI_DIR)),
            api_token: lookup("TRACELAKE_API_TOKEN"),
            tenant_tokens: lookup("TRACELAKE_TENANT_TOKENS"),
            manifest_lease: Duration::from_millis(env_u64(
                &lookup,
                "TRACELAKE_MANIFEST_LEASE_MS",
                DEFAULT_MANIFEST_LEASE_MS,
            )),
            orphan_grace: Duration::from_millis(env_u64(
                &lookup,
                "TRACELAKE_ORPHAN_GRACE_MS",
                DEFAULT_ORPHAN_GRACE_MS,
            )),
            compact_interval: Duration::from_millis(env_u64(
                &lookup,
                "TRACELAKE_COMPACT_INTERVAL_MS",
                DEFAULT_COMPACT_INTERVAL_MS,
            )),
            compact_max_spans: env_usize(
                &lookup,
                "TRACELAKE_COMPACT_MAX_SPANS",
                DEFAULT_COMPACT_MAX_SPANS,
            ),
            compact_max_segments: env_usize(
                &lookup,
                "TRACELAKE_COMPACT_MAX_SEGMENTS",
                DEFAULT_COMPACT_MAX_SEGMENTS,
            ),
            segment_tier: segment_tier(&lookup),
            otlp,
        }
    }
}

fn env_u64(lookup: &impl Fn(&str) -> Option<String>, name: &str, default: u64) -> u64 {
    lookup(name)
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u32(lookup: &impl Fn(&str) -> Option<String>, name: &str, default: u32) -> u32 {
    lookup(name)
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_usize(lookup: &impl Fn(&str) -> Option<String>, name: &str, default: usize) -> usize {
    lookup(name)
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_bool(lookup: &impl Fn(&str) -> Option<String>, name: &str, default: bool) -> bool {
    lookup(name)
        .map(|value| matches!(value.as_str(), "1" | "true" | "TRUE" | "yes"))
        .unwrap_or(default)
}

fn segment_tier(lookup: &impl Fn(&str) -> Option<String>) -> SegmentTier {
    match lookup("TRACELAKE_SEGMENT_TIER")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "warm" => SegmentTier::Warm,
        "cold" => SegmentTier::Cold,
        _ => SegmentTier::Hot,
    }
}

/// Opens the stores named by the environment, starts the background work,
/// and serves until the process ends. Panics when the configuration is not
/// usable, like the binary always did.
pub async fn serve_from_env() {
    serve(ServerConfig::from_env()).await;
}

async fn serve(config: ServerConfig) {
    let settings = StoreSettings::from_env().expect("store settings should be valid");
    let store = settings.open().expect("object store should open");
    let state = build_state(&config, &settings, store).await;
    spawn_background_tasks(&state, &config);

    if tracelake_compact::failpoint::compiled() {
        eprintln!(
            "WARNING: this build contains test crash points (cargo feature `failpoints`): {} can make the server kill itself. Do not serve real data with it; build the server alone with `cargo build -p tracelake-server` to leave them out.",
            tracelake_compact::failpoint::ENV
        );
    }

    let listener = tokio::net::TcpListener::bind(config.addr)
        .await
        .expect("server address should bind");
    print_banner(&config, &settings);
    let router = build_router(state.clone());
    if let Err(error) = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
    {
        eprintln!("server stopped with error: {error}");
    }
    if let Err(error) = state.db.close().await {
        eprintln!("closing hot store failed: {error}");
    }
}

/// Resolves on Ctrl-C or SIGTERM so orchestrators can drain requests and
/// close the hot store before the process exits.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Ctrl-C handler should install");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler should install")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    eprintln!("shutdown signal received; draining requests and closing the hot store");
}

async fn build_state(
    config: &ServerConfig,
    settings: &StoreSettings,
    store: Arc<dyn ObjectStore>,
) -> AppState {
    let db = open_database(config.read_only, Arc::clone(&store), &settings.hot_path()).await;
    let mut state = AppState::with_limits(db, store, &settings.segment_path(), config.limits)
        .with_ui_dir(&config.ui_dir)
        .with_api_token(config.api_token.clone())
        .with_otlp(config.otlp.clone())
        .with_compaction_settings(
            config.compact_max_spans,
            config.compact_max_segments,
            config.segment_tier,
        );
    if let Some(spec) = &config.tenant_tokens {
        state = state.with_tenant_tokens(spec);
    }
    if let Some(root) = settings.local_root() {
        let local = LocalManifests::new(root, tracelake_compact::process_owner())
            .with_lease(config.manifest_lease);
        state = state
            .with_local_manifests(local)
            .with_orphan_grace(config.orphan_grace);
    }
    state
}

async fn open_database(
    read_only: bool,
    store: Arc<dyn ObjectStore>,
    hot_path: &str,
) -> TraceLakeDb {
    if read_only {
        TraceLakeDb::open_read_only(store, hot_path)
            .await
            .expect("read-only hot store should open")
    } else {
        TraceLakeDb::open(store, hot_path)
            .await
            .expect("hot store should open")
    }
}

fn spawn_background_tasks(state: &AppState, config: &ServerConfig) {
    if config.read_only {
        return;
    }
    let background = state.clone();
    tokio::spawn(async move { background.start_up_maintenance().await });
    let fenced = state.clone();
    tokio::spawn(async move { fenced.give_up_manifest_locks_when_fenced().await });
    if !config.compact_interval.is_zero() {
        let background = state.clone();
        let interval = config.compact_interval;
        tokio::spawn(async move { run_compaction_loop(background, interval).await });
    }
}

/// Runs one background compaction pass per tick until the process ends.
async fn run_compaction_loop(state: AppState, interval: Duration) {
    assert!(
        !interval.is_zero(),
        "background compaction needs a positive interval"
    );
    loop {
        tokio::time::sleep(interval).await;
        if let Err(error) = state.compact_once_background().await {
            eprintln!("background compaction failed: {error}");
        }
    }
}

fn print_banner(config: &ServerConfig, settings: &StoreSettings) {
    println!("tracelake listening on http://{}", config.addr);
    println!("store: {}", settings.describe());
    println!(
        "limits: query timeout {} ms, {} concurrent reads per tenant",
        config.limits.query_timeout.as_millis(),
        config.limits.max_concurrent_per_tenant
    );
    println!(
        "read only: {}; background compaction interval: {} ms (0 disables)",
        config.read_only,
        config.compact_interval.as_millis()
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
    println!("  GET  /health                                    readiness probe (200 when ready)");
    println!("  GET  /health/live                               liveness probe");
    println!(
        "  GET  /metrics                                   operational metrics (Prometheus text)"
    );
    println!(
        "  GET  /ui                                        web viewer, served from {}",
        config.ui_dir.display()
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn config(values: &[(&str, &str)]) -> ServerConfig {
        let values: HashMap<&str, &str> = values.iter().copied().collect();
        ServerConfig::from_lookup(|name| values.get(name).map(|value| value.to_string()))
    }

    #[test]
    fn defaults_are_loopback_and_bounded() {
        let config = config(&[]);
        assert_eq!(config.addr, DEFAULT_ADDR.parse().expect("default address"));
        assert!(!config.read_only);
        assert_eq!(
            config.limits.query_timeout,
            Duration::from_millis(DEFAULT_QUERY_TIMEOUT_MS)
        );
        assert_eq!(
            config.limits.max_concurrent_per_tenant,
            DEFAULT_TENANT_CONCURRENCY
        );
        assert_eq!(config.limits.max_reads_per_second, 0);
        assert_eq!(config.compact_max_spans, DEFAULT_COMPACT_MAX_SPANS);
        assert_eq!(config.compact_max_segments, DEFAULT_COMPACT_MAX_SEGMENTS);
        assert_eq!(config.segment_tier, SegmentTier::Hot);
        assert_eq!(config.compact_interval, Duration::from_secs(30));
    }

    #[test]
    fn environment_values_are_parsed_once() {
        let config = config(&[
            ("TRACELAKE_ADDR", "127.0.0.1:9090"),
            ("TRACELAKE_READ_ONLY", "yes"),
            ("TRACELAKE_QUERY_TIMEOUT_MS", "1234"),
            ("TRACELAKE_TENANT_CONCURRENCY", "7"),
            ("TRACELAKE_TENANT_RATE", "9"),
            ("TRACELAKE_UI_DIR", "/srv/ui"),
            ("TRACELAKE_API_TOKEN", "admin"),
            ("TRACELAKE_TENANT_TOKENS", "acme:reader:read"),
            ("TRACELAKE_MANIFEST_LEASE_MS", "400"),
            ("TRACELAKE_ORPHAN_GRACE_MS", "50"),
            ("TRACELAKE_COMPACT_INTERVAL_MS", "0"),
            ("TRACELAKE_COMPACT_MAX_SPANS", "12"),
            ("TRACELAKE_COMPACT_MAX_SEGMENTS", "3"),
            ("TRACELAKE_SEGMENT_TIER", "COLD"),
            ("TRACELAKE_OTLP_TENANT", "env-tenant"),
            ("TRACELAKE_OTLP_NAMESPACE", "env-namespace"),
            ("TRACELAKE_OTLP_SPANS_PER_SECOND", "100"),
            ("TRACELAKE_OTLP_BURST_SPANS", "200"),
        ]);
        assert_eq!(config.addr, "127.0.0.1:9090".parse().unwrap());
        assert!(config.read_only);
        assert_eq!(config.limits.query_timeout, Duration::from_millis(1234));
        assert_eq!(config.limits.max_concurrent_per_tenant, 7);
        assert_eq!(config.limits.max_reads_per_second, 9);
        assert_eq!(config.ui_dir, PathBuf::from("/srv/ui"));
        assert_eq!(config.api_token.as_deref(), Some("admin"));
        assert_eq!(config.tenant_tokens.as_deref(), Some("acme:reader:read"));
        assert_eq!(config.manifest_lease, Duration::from_millis(400));
        assert_eq!(config.orphan_grace, Duration::from_millis(50));
        assert!(config.compact_interval.is_zero());
        assert_eq!(config.compact_max_spans, 12);
        assert_eq!(config.compact_max_segments, 3);
        assert_eq!(config.segment_tier, SegmentTier::Cold);
        assert_eq!(config.otlp.default_tenant.as_deref(), Some("env-tenant"));
        assert_eq!(
            config.otlp.default_namespace.as_deref(),
            Some("env-namespace")
        );
        assert_eq!(config.otlp.spans_per_second, 100);
        assert_eq!(config.otlp.burst_spans, 200);
    }

    #[test]
    fn unreadable_values_keep_their_defaults() {
        let config = config(&[
            ("TRACELAKE_READ_ONLY", "maybe"),
            ("TRACELAKE_QUERY_TIMEOUT_MS", "soon"),
            ("TRACELAKE_TENANT_CONCURRENCY", "-1"),
            ("TRACELAKE_TENANT_RATE", "999999999999999999999999"),
            ("TRACELAKE_COMPACT_INTERVAL_MS", "never"),
            ("TRACELAKE_SEGMENT_TIER", "tepid"),
            ("TRACELAKE_OTLP_TENANT", ""),
        ]);
        assert!(!config.read_only);
        assert_eq!(
            config.limits.query_timeout,
            Duration::from_millis(DEFAULT_QUERY_TIMEOUT_MS)
        );
        assert_eq!(
            config.limits.max_concurrent_per_tenant,
            DEFAULT_TENANT_CONCURRENCY
        );
        assert_eq!(config.limits.max_reads_per_second, 0);
        assert_eq!(config.compact_interval, Duration::from_secs(30));
        assert_eq!(config.segment_tier, SegmentTier::Hot);
        assert_eq!(config.otlp.default_tenant, None);
    }
}
