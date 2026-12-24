//! Starts the HTTP server from its environment variables. The
//! `tracelake-server` binary calls this, and so does the chaos test harness
//! (`tracelake-chaos`), which runs the server as a child process of itself.

use crate::limits::{DEFAULT_MAX_CONCURRENT_TOTAL, Limits};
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
    max_concurrent_requests: usize,
    otlp: OtlpSettings,
}

impl ServerConfig {
    /// Reads and strictly validates the process environment.
    fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads settings through an injected lookup. Unset values keep their
    /// defaults; present but malformed or out-of-range values fail startup.
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let addr = lookup("TRACELAKE_ADDR")
            .unwrap_or_else(|| DEFAULT_ADDR.to_string())
            .parse()
            .map_err(|error| format!("TRACELAKE_ADDR must be a valid socket address: {error}"))?;
        let query_timeout = env_number(
            &lookup,
            "TRACELAKE_QUERY_TIMEOUT_MS",
            DEFAULT_QUERY_TIMEOUT_MS,
        )?;
        let max_concurrent_per_tenant = nonzero(
            "TRACELAKE_TENANT_CONCURRENCY",
            env_number(
                &lookup,
                "TRACELAKE_TENANT_CONCURRENCY",
                DEFAULT_TENANT_CONCURRENCY,
            )?,
        )?;
        let max_concurrent_requests = nonzero(
            "TRACELAKE_MAX_CONCURRENT_REQUESTS",
            env_number(
                &lookup,
                "TRACELAKE_MAX_CONCURRENT_REQUESTS",
                DEFAULT_MAX_CONCURRENT_TOTAL,
            )?,
        )?;
        if query_timeout == 0 {
            return Err("TRACELAKE_QUERY_TIMEOUT_MS must be greater than zero".to_string());
        }
        let manifest_lease = nonzero(
            "TRACELAKE_MANIFEST_LEASE_MS",
            env_number(
                &lookup,
                "TRACELAKE_MANIFEST_LEASE_MS",
                DEFAULT_MANIFEST_LEASE_MS,
            )?,
        )?;
        // The OTLP parser is lenient for library callers. Validate its numeric
        // environment values here so server startup remains fail-closed.
        for name in [
            "TRACELAKE_OTLP_SPANS_PER_SECOND",
            "TRACELAKE_OTLP_BURST_SPANS",
        ] {
            let _: u32 = env_number(&lookup, name, 0)?;
        }
        let api_token = lookup("TRACELAKE_API_TOKEN");
        let tenant_tokens = lookup("TRACELAKE_TENANT_TOKENS");
        crate::validate_auth_config(api_token.as_deref(), tenant_tokens.as_deref())?;
        Ok(Self {
            addr,
            read_only: env_bool(&lookup, "TRACELAKE_READ_ONLY", false)?,
            limits: Limits {
                query_timeout: Duration::from_millis(query_timeout),
                max_concurrent_per_tenant,
                max_reads_per_second: env_number(
                    &lookup,
                    "TRACELAKE_TENANT_RATE",
                    DEFAULT_TENANT_RATE_PER_SECOND,
                )?,
            },
            ui_dir: lookup("TRACELAKE_UI_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(crate::ui_handler::DEFAULT_UI_DIR)),
            api_token,
            tenant_tokens,
            manifest_lease: Duration::from_millis(manifest_lease),
            orphan_grace: Duration::from_millis(env_number(
                &lookup,
                "TRACELAKE_ORPHAN_GRACE_MS",
                DEFAULT_ORPHAN_GRACE_MS,
            )?),
            compact_interval: Duration::from_millis(env_number(
                &lookup,
                "TRACELAKE_COMPACT_INTERVAL_MS",
                DEFAULT_COMPACT_INTERVAL_MS,
            )?),
            compact_max_spans: env_number(
                &lookup,
                "TRACELAKE_COMPACT_MAX_SPANS",
                DEFAULT_COMPACT_MAX_SPANS,
            )?,
            compact_max_segments: env_number(
                &lookup,
                "TRACELAKE_COMPACT_MAX_SEGMENTS",
                DEFAULT_COMPACT_MAX_SEGMENTS,
            )?,
            segment_tier: segment_tier(&lookup)?,
            max_concurrent_requests,
            otlp: OtlpSettings::from_lookup(&lookup),
        })
    }
}

fn env_number<T>(
    lookup: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: T,
) -> Result<T, String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    match lookup(name) {
        Some(value) => value
            .parse()
            .map_err(|error| format!("{name} has invalid value '{value}': {error}")),
        None => Ok(default),
    }
}

fn nonzero<T>(name: &str, value: T) -> Result<T, String>
where
    T: PartialEq + From<u8>,
{
    if value == T::from(0) {
        Err(format!("{name} must be greater than zero"))
    } else {
        Ok(value)
    }
}

fn env_bool(
    lookup: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: bool,
) -> Result<bool, String> {
    let Some(value) = lookup(name) else {
        return Ok(default);
    };
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        _ => Err(format!(
            "{name} must be one of 1, true, yes, 0, false, no; got '{value}'"
        )),
    }
}

fn segment_tier(lookup: &impl Fn(&str) -> Option<String>) -> Result<SegmentTier, String> {
    let Some(value) = lookup("TRACELAKE_SEGMENT_TIER") else {
        return Ok(SegmentTier::Hot);
    };
    match value.to_ascii_lowercase().as_str() {
        "hot" => Ok(SegmentTier::Hot),
        "warm" => Ok(SegmentTier::Warm),
        "cold" => Ok(SegmentTier::Cold),
        _ => Err(format!(
            "TRACELAKE_SEGMENT_TIER must be hot, warm, or cold; got '{value}'"
        )),
    }
}

/// Opens the configured stores and serves until shutdown. Configuration,
/// serving, background-drain, and close failures are printed and exit with 2.
pub async fn serve_from_env() {
    if let Err(error) = try_serve_from_env().await {
        eprintln!("tracelake-server: {error}");
        std::process::exit(2);
    }
}

/// Fallible form of [`serve_from_env`] for embedders that choose their own
/// exit-code handling.
pub async fn try_serve_from_env() -> Result<(), String> {
    serve(ServerConfig::from_env()?).await
}

async fn serve(config: ServerConfig) -> Result<(), String> {
    let settings = StoreSettings::from_env().map_err(|error| error.to_string())?;
    let store = settings.open().map_err(|error| error.to_string())?;
    let listener = tokio::net::TcpListener::bind(config.addr)
        .await
        .map_err(|error| format!("server address {} should bind: {error}", config.addr))?;
    let state = build_state(&config, &settings, store).await?;
    spawn_background_tasks(&state, &config);
    warn_about_failpoints();
    print_banner(&config, &settings, &state);

    let http_result = axum::serve(listener, build_router(state.clone()))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|error| format!("server stopped with error: {error}"));
    finish_shutdown(&state, http_result).await
}

async fn finish_shutdown(state: &AppState, http_result: Result<(), String>) -> Result<(), String> {
    let mut errors = Vec::new();
    if let Err(error) = http_result {
        errors.push(error);
    }
    if let Err(error) = state.background.shutdown().await {
        errors.push(error);
    }
    if let Err(error) = state.db.close().await {
        errors.push(format!("closing hot store failed: {error}"));
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

fn warn_about_failpoints() {
    if tracelake_compact::failpoint::compiled() {
        eprintln!(
            "WARNING: this build contains test crash points (cargo feature `failpoints`): {} can make the server kill itself. Do not serve real data with it; build the server alone with `cargo build -p tracelake-server` to leave them out.",
            tracelake_compact::failpoint::ENV
        );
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
) -> Result<AppState, String> {
    let db = open_database(config.read_only, Arc::clone(&store), &settings.hot_path()).await?;
    let mut state = AppState::with_limits(db, store, &settings.segment_path(), config.limits)
        .with_max_concurrent_requests(config.max_concurrent_requests)
        .with_ui_dir(&config.ui_dir)
        .try_with_api_token(config.api_token.clone())?
        .with_otlp(config.otlp.clone())
        .with_compaction_settings(
            config.compact_max_spans,
            config.compact_max_segments,
            config.segment_tier,
        );
    if let Some(spec) = &config.tenant_tokens {
        state = state.try_with_tenant_tokens(spec)?;
    }
    if let Some(root) = settings.local_root() {
        let local = LocalManifests::new(root, tracelake_compact::process_owner())
            .with_lease(config.manifest_lease);
        state = state
            .with_local_manifests(local)
            .with_orphan_grace(config.orphan_grace);
    }
    Ok(state)
}

async fn open_database(
    read_only: bool,
    store: Arc<dyn ObjectStore>,
    hot_path: &str,
) -> Result<TraceLakeDb, String> {
    let opened = if read_only {
        TraceLakeDb::open_read_only(store, hot_path).await
    } else {
        TraceLakeDb::open(store, hot_path).await
    };
    opened.map_err(|error| format!("hot store should open: {error}"))
}

fn spawn_background_tasks(state: &AppState, config: &ServerConfig) {
    if config.read_only {
        return;
    }
    let maintenance = state.clone();
    let mut maintenance_cancel = state.background.subscribe();
    state.background.spawn(async move {
        tokio::select! {
            _ = maintenance.start_up_maintenance() => {}
            _ = crate::background::cancelled(&mut maintenance_cancel) => {}
        }
    });
    let fenced = state.clone();
    let mut fenced_cancel = state.background.subscribe();
    state.background.spawn(async move {
        tokio::select! {
            _ = fenced.give_up_manifest_locks_when_fenced() => {}
            _ = crate::background::cancelled(&mut fenced_cancel) => {}
        }
    });
    if !config.compact_interval.is_zero() {
        let background = state.clone();
        let cancellation = state.background.subscribe();
        state.background.spawn(run_compaction_loop(
            background,
            config.compact_interval,
            cancellation,
        ));
    }
}

/// Runs one background compaction pass per tick until shutdown is signaled.
async fn run_compaction_loop(
    state: AppState,
    interval: Duration,
    mut cancellation: tokio::sync::watch::Receiver<bool>,
) {
    if interval.is_zero() {
        return;
    }
    loop {
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = crate::background::cancelled(&mut cancellation) => return,
        }
        if let Err(error) = state.compact_once_background().await {
            eprintln!("background compaction failed: {error}");
        }
        if *cancellation.borrow() {
            return;
        }
    }
}

fn print_banner(config: &ServerConfig, settings: &StoreSettings, state: &AppState) {
    println!("tracelake listening on http://{}", config.addr);
    println!("store: {}", settings.describe());
    let auth_mode = match &state.auth {
        None => "off",
        Some(auth) if auth.admin.is_some() && !auth.by_token.is_empty() => "admin+tenant",
        Some(auth) if auth.admin.is_some() => "admin",
        Some(_) => "tenant",
    };
    println!("auth: {auth_mode}");
    println!(
        "limits: query timeout {} ms, {} concurrent reads per tenant, {} total requests",
        config.limits.query_timeout.as_millis(),
        config.limits.max_concurrent_per_tenant,
        config.max_concurrent_requests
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

    fn try_config(values: &[(&str, &str)]) -> Result<ServerConfig, String> {
        let values: HashMap<&str, &str> = values.iter().copied().collect();
        ServerConfig::from_lookup(|name| values.get(name).map(|value| value.to_string()))
    }

    fn config(values: &[(&str, &str)]) -> ServerConfig {
        try_config(values).expect("configuration is valid")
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
        assert_eq!(config.max_concurrent_requests, DEFAULT_MAX_CONCURRENT_TOTAL);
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
            ("TRACELAKE_MAX_CONCURRENT_REQUESTS", "64"),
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
        assert_eq!(config.max_concurrent_requests, 64);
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
    fn invalid_values_fail_startup_instead_of_silently_defaulting() {
        for (name, value) in [
            ("TRACELAKE_ADDR", "not-a-socket"),
            ("TRACELAKE_READ_ONLY", "maybe"),
            ("TRACELAKE_READ_ONLY", "tru"),
            ("TRACELAKE_QUERY_TIMEOUT_MS", "soon"),
            ("TRACELAKE_QUERY_TIMEOUT_MS", "0"),
            ("TRACELAKE_TENANT_CONCURRENCY", "-1"),
            ("TRACELAKE_TENANT_CONCURRENCY", "0"),
            ("TRACELAKE_MAX_CONCURRENT_REQUESTS", "0"),
            ("TRACELAKE_TENANT_RATE", "999999999999999999999999"),
            ("TRACELAKE_COMPACT_INTERVAL_MS", "never"),
            ("TRACELAKE_MANIFEST_LEASE_MS", "0"),
            ("TRACELAKE_SEGMENT_TIER", "tepid"),
            ("TRACELAKE_SEGMENT_TIER", ""),
            ("TRACELAKE_OTLP_SPANS_PER_SECOND", "often"),
            ("TRACELAKE_API_TOKEN", ""),
            ("TRACELAKE_TENANT_TOKENS", "tenant:token:admin"),
        ] {
            let error = try_config(&[(name, value)]).expect_err("invalid input must fail");
            assert!(error.contains(name), "{name}: {error}");
        }
    }

    #[test]
    fn documented_boolean_forms_are_strictly_parsed() {
        for (value, expected) in [
            ("1", true),
            ("TRUE", true),
            ("Yes", true),
            ("0", false),
            ("FALSE", false),
            ("No", false),
        ] {
            assert_eq!(
                config(&[("TRACELAKE_READ_ONLY", value)]).read_only,
                expected
            );
        }
    }
}
