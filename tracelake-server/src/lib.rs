//! HTTP API: ingest, compaction, trace fetch, and search endpoints.

mod background;
pub mod cli;
pub mod health_handler;
pub mod ingest_handler;
pub mod limits;
pub mod metrics;
pub mod namespace_handler;
pub mod openapi;
pub mod otlp;
pub mod query_handler;
pub mod serve;
pub mod store;
pub mod table_handler;
pub mod ui_handler;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use background::BackgroundTasks;
use limits::{Limits, TenantLimiter};
use slatedb::object_store::ObjectStore;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tracelake_compact::{Compactor, LocalManifests, PathSchemaCatalog, RecordCompactor};
use tracelake_core::SegmentTier;
use tracelake_ingest::TraceLakeDb;
use tracelake_query::TraceLakeReader;

/// Largest accepted JSON request body. Spans and eval logs are batched, but a
/// single request must not be able to exhaust memory.
pub const MAX_REQUEST_BYTES: usize = 32 * 1024 * 1024;

/// Default spans per segment for the server's compaction passes.
pub const DEFAULT_COMPACT_MAX_SPANS: usize = 100_000;

/// Default segments per compaction pass.
pub const DEFAULT_COMPACT_MAX_SEGMENTS: usize = 8;

/// Hard upper bound on aggregate and record query result limits.
pub const MAX_RESULT_LIMIT: usize = 1_000;

/// Shared server state: the hot store, the segment store, and the reader
/// that merges them. Cloned per request; every clone shares the same
/// underlying handles.
#[derive(Clone)]
pub struct AppState {
    pub db: TraceLakeDb,
    pub store: Arc<dyn ObjectStore>,
    pub reader: TraceLakeReader,
    pub schemas: Arc<PathSchemaCatalog>,
    pub base_path: String,
    pub limits: Arc<TenantLimiter>,
    pub metrics: Arc<metrics::Metrics>,
    pub compact_lock: Arc<tokio::sync::Mutex<()>>,
    pub(crate) fenced: Arc<AtomicBool>,
    compact_max_spans: usize,
    compact_max_segments: usize,
    segment_tier: SegmentTier,
    /// Set when the segment store is a local filesystem: the lock files
    /// manifests are published through, under this server's owner id.
    local_manifests: Option<LocalManifests>,
    /// How long a file that no manifest names is left alone before the
    /// orphan cleaner deletes it.
    orphan_grace: Duration,
    otlp: Arc<otlp::OtlpState>,
    auth: Option<Arc<AuthConfig>>,
    ui_dir: Arc<PathBuf>,
    pub(crate) background: Arc<BackgroundTasks>,
}

struct CompactPass {
    segments: Vec<String>,
    record_segments: Vec<String>,
    spans: u64,
}

/// What a bearer token may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Read,
    Write,
}

/// Token configuration. A global admin token is optional; tenant tokens are
/// authorized against the tenant named by the request path or body.
#[derive(Default, Clone)]
struct AuthConfig {
    admin: Option<String>,
    by_token: HashMap<String, (String, Role)>,
}

impl AuthConfig {
    fn insert_admin(&mut self, token: String) -> Result<(), String> {
        if token.trim().is_empty() {
            return Err("TRACELAKE_API_TOKEN must not be empty or blank".to_string());
        }
        if self.by_token.contains_key(&token) {
            return Err("admin token also appears in TRACELAKE_TENANT_TOKENS".to_string());
        }
        self.admin = Some(token);
        Ok(())
    }

    fn insert_tenant(&mut self, tenant: String, token: String, role: Role) -> Result<(), String> {
        if self.admin.as_deref() == Some(token.as_str()) || self.by_token.contains_key(&token) {
            return Err(format!("duplicate bearer token for tenant '{tenant}'"));
        }
        self.by_token.insert(token, (tenant, role));
        Ok(())
    }
}

/// Parses and validates `tenant:token[:read|write]` entries separated by commas.
fn parse_tenant_tokens(spec: &str) -> Result<AuthConfig, String> {
    if spec.trim().is_empty() {
        return Err("TRACELAKE_TENANT_TOKENS must not be empty or blank".to_string());
    }
    let mut config = AuthConfig::default();
    for (index, entry) in spec.split(',').enumerate() {
        let entry = entry.trim();
        if entry.is_empty() {
            return Err(format!(
                "TRACELAKE_TENANT_TOKENS entry {} is empty",
                index + 1
            ));
        }
        let parts: Vec<&str> = entry.split(':').map(str::trim).collect();
        if !(2..=3).contains(&parts.len()) || parts[..2].iter().any(|part| part.is_empty()) {
            return Err(format!(
                "TRACELAKE_TENANT_TOKENS entry '{entry}' must be tenant:token[:read|write]"
            ));
        }
        let tenant = parts[0];
        tracelake_core::validate_path_segment("tenant_id", tenant)
            .map_err(|error| format!("invalid tenant in TRACELAKE_TENANT_TOKENS: {error}"))?;
        let token = parts[1].to_string();
        let role = match parts.get(2).copied() {
            None | Some("write") => Role::Write,
            Some("read") => Role::Read,
            Some(role) => {
                return Err(format!(
                    "TRACELAKE_TENANT_TOKENS: unknown role '{role}' for tenant '{tenant}'; expected read or write"
                ));
            }
        };
        config.insert_tenant(tenant.to_string(), token, role)?;
    }
    Ok(config)
}

fn validate_auth_config(
    api_token: Option<&str>,
    tenant_tokens: Option<&str>,
) -> Result<(), String> {
    let mut config = AuthConfig::default();
    if let Some(token) = api_token {
        config.insert_admin(token.to_string())?;
    }
    if let Some(spec) = tenant_tokens {
        for (token, (tenant, role)) in parse_tenant_tokens(spec)?.by_token {
            config.insert_tenant(tenant, token, role)?;
        }
    }
    Ok(())
}

impl AppState {
    /// Builds state over one hot store and one segment store; `base_path`
    /// must match the compactor's, e.g. `tracelake/segments`.
    pub fn new(db: TraceLakeDb, store: Arc<dyn ObjectStore>, base_path: &str) -> Self {
        Self::with_limits(db, store, base_path, Limits::default())
    }

    /// Builds state with explicit read limits.
    pub fn with_limits(
        db: TraceLakeDb,
        store: Arc<dyn ObjectStore>,
        base_path: &str,
        limits: Limits,
    ) -> Self {
        let mut reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), base_path);
        if let Ok(dir) = std::env::var("TRACELAKE_PACK_CACHE")
            && !dir.is_empty()
        {
            reader = reader.with_pack_cache(dir);
        }
        let schemas = Arc::new(PathSchemaCatalog::new(Arc::clone(&store), base_path));
        let state = Self {
            db,
            store,
            reader,
            schemas,
            base_path: base_path.to_string(),
            limits: Arc::new(TenantLimiter::new(limits)),
            metrics: Arc::new(metrics::Metrics::new()),
            compact_lock: Arc::new(tokio::sync::Mutex::new(())),
            fenced: Arc::new(AtomicBool::new(false)),
            compact_max_spans: DEFAULT_COMPACT_MAX_SPANS,
            compact_max_segments: DEFAULT_COMPACT_MAX_SEGMENTS,
            segment_tier: SegmentTier::Hot,
            local_manifests: None,
            orphan_grace: tracelake_compact::DEFAULT_ORPHAN_GRACE,
            otlp: Arc::new(otlp::OtlpState::new(otlp::OtlpSettings::default())),
            auth: None,
            ui_dir: Arc::new(PathBuf::from(ui_handler::DEFAULT_UI_DIR)),
            background: BackgroundTasks::new(),
        };
        warm_search(&state.reader, &state.background);
        state
    }

    /// Sets the process-wide request admission limit.
    pub(crate) fn with_max_concurrent_requests(mut self, maximum: usize) -> Self {
        self.limits = Arc::new(TenantLimiter::with_max_concurrent_total(
            self.limits.limits(),
            maximum,
        ));
        self
    }

    /// Sets the compaction limits used by every background and manual pass.
    /// Zero keeps the compactor's "unbounded" meaning for the corresponding
    /// limit.
    pub fn with_compaction_settings(
        mut self,
        max_spans_per_segment: usize,
        max_segments_per_pass: usize,
        tier: SegmentTier,
    ) -> Self {
        self.compact_max_spans = max_spans_per_segment;
        self.compact_max_segments = max_segments_per_pass;
        self.segment_tier = tier;
        self
    }

    /// Tells the server that its segment store is the local filesystem
    /// `local` is rooted at. Compaction, table migration and the summary
    /// backfill then publish manifests through each directory's lock file,
    /// as `local`'s owner; see `docs/durability.md`.
    pub fn with_local_manifests(mut self, local: LocalManifests) -> Self {
        self.local_manifests = Some(local);
        self
    }

    /// Sets how long a file that no manifest names is left alone before the
    /// orphan cleaner deletes it. The cleaner runs only over a local store.
    pub fn with_orphan_grace(mut self, grace: Duration) -> Self {
        self.orphan_grace = grace;
        self
    }

    /// The lock files of a local segment store, when the store is one.
    pub fn local_manifests(&self) -> Option<&LocalManifests> {
        self.local_manifests.as_ref()
    }

    /// Serves the web viewer at `/ui` from this directory instead of
    /// [`ui_handler::DEFAULT_UI_DIR`]. The directory may be missing; `/ui`
    /// then answers 404 with a note on how to build the viewer.
    pub fn with_ui_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.ui_dir = Arc::new(dir.into());
        self
    }

    /// Configures `POST /otlp/v1/traces`: default tenant and namespace, and
    /// the per-tenant span rate.
    pub fn with_otlp(mut self, settings: otlp::OtlpSettings) -> Self {
        self.otlp = Arc::new(otlp::OtlpState::new(settings));
        self
    }

    /// Requires a bearer token on every route when configured, except the
    /// web viewer's static files under `/ui`. The token is an admin
    /// credential: it may read and write every tenant.
    pub fn with_api_token(self, token: Option<String>) -> Self {
        self.try_with_api_token(token)
            .expect("invalid API token configuration")
    }

    /// Validates and configures the optional global admin bearer token.
    pub fn try_with_api_token(mut self, token: Option<String>) -> Result<Self, String> {
        let Some(token) = token else {
            return Ok(self);
        };
        let mut config = self
            .auth
            .take()
            .map(|auth| (*auth).clone())
            .unwrap_or_default();
        config.insert_admin(token)?;
        self.auth = Some(Arc::new(config));
        Ok(self)
    }

    /// Adds tenant-scoped tokens from a validated `tenant:token[:read]`
    /// comma-separated spec. Panics on invalid input; use
    /// [`Self::try_with_tenant_tokens`] for environment or other untrusted input.
    pub fn with_tenant_tokens(self, spec: &str) -> Self {
        self.try_with_tenant_tokens(spec)
            .expect("invalid tenant token configuration")
    }

    /// Validates and adds tenant-scoped tokens without silently disabling auth.
    /// A token without a role may read and write its tenant; `read` is limited
    /// to query routes. Empty entries, invalid tenants or roles, and duplicate
    /// admin or tenant tokens are errors.
    pub fn try_with_tenant_tokens(mut self, spec: &str) -> Result<Self, String> {
        let mut config = self
            .auth
            .take()
            .map(|auth| (*auth).clone())
            .unwrap_or_default();
        for (token, (tenant, role)) in parse_tenant_tokens(spec)?.by_token {
            config.insert_tenant(tenant, token, role)?;
        }
        self.auth = Some(Arc::new(config));
        Ok(self)
    }

    /// Runs one compaction pass under the shared gate. Manual and background
    /// callers cannot compact the same hot store at the same time.
    pub async fn compact_once(
        &self,
    ) -> Result<(Vec<String>, Vec<String>), tracelake_compact::CompactError> {
        self.compact_once_with_trigger(metrics::CompactionTrigger::Manual)
            .await
    }

    /// Runs one background compaction pass under the shared gate, counted
    /// under the background trigger.
    pub async fn compact_once_background(
        &self,
    ) -> Result<(Vec<String>, Vec<String>), tracelake_compact::CompactError> {
        self.compact_once_with_trigger(metrics::CompactionTrigger::Background)
            .await
    }

    async fn compact_once_with_trigger(
        &self,
        trigger: metrics::CompactionTrigger,
    ) -> Result<(Vec<String>, Vec<String>), tracelake_compact::CompactError> {
        if self.db.is_read_only() {
            self.metrics
                .record_compaction(trigger, metrics::CompactionOutcome::Error, 0, 0, 0);
            return Err(tracelake_compact::CompactError::ReadOnly);
        }
        let _guard = self.compact_lock.lock().await;
        let started = Instant::now();
        let result = self.compact_pass().await;
        // Still under the gate, so that no pass writes segment files while
        // the cleaner decides which files no manifest names. The cleaner
        // runs whatever the pass returned: a pass that failed is the one
        // that leaves files behind. What the cleaner could not do is left
        // to the next one.
        self.clean_orphans().await;
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match result {
            Ok(pass) => {
                let segments = u64::try_from(pass.segments.len() + pass.record_segments.len())
                    .unwrap_or(u64::MAX);
                self.metrics.record_compaction(
                    trigger,
                    metrics::CompactionOutcome::Ok,
                    duration_ms,
                    pass.spans,
                    segments,
                );
                Ok((pass.segments, pass.record_segments))
            }
            Err(error) => {
                self.metrics.record_compaction(
                    trigger,
                    metrics::CompactionOutcome::Error,
                    duration_ms,
                    0,
                    0,
                );
                Err(error)
            }
        }
    }

    /// The pass of [`Self::compact_once`]: spans, then records, then the
    /// recount of hot spans. The caller holds the compaction gate.
    async fn compact_pass(&self) -> Result<CompactPass, tracelake_compact::CompactError> {
        // A pass that another compactor's lock file kept out of a namespace
        // or table has done everything else and says so with the lock
        // error. The rest of the pass still runs; the error is returned at
        // the end, so the caller knows the pass is not complete.
        let mut locked = None;
        type Pass = Result<Vec<tracelake_core::SegmentEntry>, tracelake_compact::CompactError>;
        let mut unless_locked = |result: Pass| match result {
            Ok(entries) => Ok(entries),
            Err(error @ tracelake_compact::CompactError::ManifestLocked { .. }) => {
                locked.get_or_insert(error);
                Ok(Vec::new())
            }
            Err(error) => Err(error),
        };
        let entries = unless_locked(
            self.compactor()
                .with_max_spans_per_segment(self.compact_max_spans)
                .with_max_segments_per_pass(self.compact_max_segments)
                .with_tier(self.segment_tier)
                .compact(&self.db)
                .await,
        )?;
        let mut records = RecordCompactor::new(Arc::clone(&self.store), self.base_path.clone());
        if let Some(local) = &self.local_manifests {
            records = records.with_local_manifests(local.clone());
        }
        let record_entries = unless_locked(records.compact(&self.db).await)?;
        // Ingest counts every span key it writes, including one that was
        // already hot. Recounting after the pass makes the counts exact again.
        // The pass itself is done and published by now, so a recount that
        // fails is reported and left to the next pass: the counts stay as
        // they were and the span ceiling stays high, which only costs a scan.
        if let Err(error) = self.db.recount_hot_spans().await {
            eprintln!("hot span recount failed after compaction: {error}");
        }
        if let Some(error) = locked {
            return Err(error);
        }

        let spans = entries.iter().map(|entry| entry.span_count).sum();
        Ok(CompactPass {
            segments: entries.into_iter().map(|entry| entry.segment_id).collect(),
            record_segments: record_entries
                .into_iter()
                .map(|entry| entry.segment_id)
                .collect(),
            spans,
        })
    }

    /// Deletes the files of a local segment store that no manifest names and
    /// that are older than the grace period, and reports on stderr what it
    /// deleted or could not examine. The caller holds the compaction gate.
    /// Returns the lock that kept the cleaner out of a directory, if one
    /// did: its owner and the milliseconds its lease still runs.
    async fn clean_orphans(&self) -> Option<(String, u64)> {
        let local = self.local_manifests.as_ref()?;
        let report =
            match tracelake_compact::clean_orphans(local, &self.base_path, self.orphan_grace).await
            {
                Ok(report) => report,
                Err(error) => {
                    eprintln!("orphan cleaner failed: {error}");
                    return None;
                }
            };
        if !report.deleted.is_empty() {
            let examples: Vec<String> = report
                .deleted
                .iter()
                .take(ORPHAN_LOG_EXAMPLES)
                .map(|path| path.display().to_string())
                .collect();
            eprintln!(
                "orphan cleaner deleted {} files no manifest names, among them {}",
                report.deleted.len(),
                examples.join(", ")
            );
        }
        for (directory, reason) in &report.failed {
            eprintln!(
                "orphan cleaner left {} alone: {reason}",
                directory.display()
            );
        }
        report
            .locked
            .into_iter()
            .max_by_key(|locked| locked.remaining_ms)
            .map(|locked| (locked.owner, locked.remaining_ms))
    }

    /// A span compactor over this server's segment store.
    fn compactor(&self) -> Compactor {
        let compactor = Compactor::new(Arc::clone(&self.store), self.base_path.clone());
        match &self.local_manifests {
            Some(local) => compactor.with_local_manifests(local.clone()),
            None => compactor,
        }
    }
}

impl AppState {
    /// Writes the missing summary file of every trace segment compacted
    /// before summaries existed, under the compaction gate, so searches stop
    /// rebuilding those summaries from trace packs after each start. Returns
    /// the number of segments given a summary.
    pub async fn backfill_summaries(&self) -> Result<usize, tracelake_compact::CompactError> {
        if self.db.is_read_only() {
            return Err(tracelake_compact::CompactError::ReadOnly);
        }
        let _guard = self.compact_lock.lock().await;
        self.compactor().backfill_summaries().await
    }

    /// Waits until the hot store reports that another process has opened it
    /// as a writer, and then gives up this server's manifest locks for good.
    ///
    /// SlateDB allows one writer and fences the older one: this server can
    /// then no longer write to the hot store, so it cannot finish a
    /// compaction either. If it went on renewing its manifest locks, the
    /// process that took its place, the only one that can still compact,
    /// would be refused for as long as this one runs. After this the locks
    /// run out within one lease; the server still answers reads. It says so
    /// in one line on stderr. A read-only server, and one without a local
    /// segment store, holds no manifest locks and never returns from here.
    pub async fn give_up_manifest_locks_when_fenced(&self) {
        self.db.fenced().await;
        self.fenced.store(true, Ordering::Release);
        if let Some(local) = &self.local_manifests {
            local.retire();
            eprintln!(
                "another process has opened the hot store as a writer, so this server can write no \
                 more: it stops renewing its manifest locks, which run out within {} ms, and will \
                 not compact again. Stop this server.",
                local.lease().as_millis()
            );
        } else {
            eprintln!(
                "another process has fenced this server's hot-store writer; readiness now fails. \
                 Stop this server."
            );
        }
    }

    /// The work a writer does once after it starts, in the background: the
    /// summary backfill, then the orphan cleaner. After a kill -9 the
    /// directories the killed server held stay locked until its lease runs
    /// out, and the restarted server is a new owner; the work then waits
    /// for the lease and tries again, with one line on stderr when the wait
    /// begins. Any other failure is reported and not retried, as before.
    /// A read-only server has no such work.
    pub async fn start_up_maintenance(&self) {
        if self.db.is_read_only() {
            return;
        }
        let mut waiting = false;
        let mut backfilled = false;
        loop {
            let mut locked = None;
            if !backfilled {
                match self.backfill_summaries().await {
                    Ok(0) => backfilled = true,
                    Ok(count) => {
                        eprintln!("wrote summaries for {count} older segments");
                        backfilled = true;
                    }
                    Err(tracelake_compact::CompactError::ManifestLocked {
                        owner,
                        remaining_ms,
                    }) => locked = Some((owner, remaining_ms)),
                    Err(error) => {
                        eprintln!("summary backfill failed: {error}");
                        backfilled = true;
                    }
                }
            }
            if locked.is_none() {
                let _guard = self.compact_lock.lock().await;
                locked = self.clean_orphans().await;
            }
            let Some((owner, remaining_ms)) = locked else {
                return;
            };
            if !waiting {
                eprintln!("start-up maintenance waits for the manifest lock of {owner}");
                waiting = true;
            }
            tokio::time::sleep(LOCK_RETRY_MARGIN + Duration::from_millis(remaining_ms)).await;
        }
    }
}

/// How many deleted files one log line of the orphan cleaner names.
const ORPHAN_LOG_EXAMPLES: usize = 3;

/// Added to a lease's remaining time before work that found a directory
/// locked tries again, so the retry falls after the lease has run out.
const LOCK_RETRY_MARGIN: Duration = Duration::from_millis(50);

/// Builds the search structures of every namespace with hot data in the
/// background once the hot store has loaded, so the first searches after a
/// start do not pay for them. Nothing happens outside a Tokio runtime.
fn warm_search(reader: &TraceLakeReader, background: &Arc<BackgroundTasks>) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let reader = reader.clone();
    let mut cancellation = background.subscribe();
    background.spawn(async move {
        tokio::select! {
            result = reader.warm_hot_namespaces() => {
                if let Err(error) = result {
                    eprintln!("search warm-up failed: {error}");
                }
            }
            _ = background::cancelled(&mut cancellation) => {}
        }
    });
}

/// Tenant of the tenant-scoped token that authorized a request. Absent when
/// auth is off or an admin token was used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerTenant(pub String);

/// Principal authenticated by the bearer-token middleware.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerAuth {
    /// Authentication is disabled for this server.
    None,
    /// The global admin token authorized this request.
    Admin,
    /// A tenant-scoped token authorized this request.
    Tenant {
        /// Tenant named by the token.
        tenant_id: String,
        /// Whether the token's role permits mutations.
        can_write: bool,
    },
}

/// Where a request names the tenant it touches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TenantSource {
    /// The tenant is in the request path.
    Path,
    /// The tenant is in the JSON body.
    Body,
    /// The operation spans tenants, so only an admin token may run it.
    Global,
    /// The tenant is an optional `tenant_id` query parameter; a tenant token
    /// is limited to its own tenant by the handler.
    Query,
    /// No tenant restriction here. The OTLP route is one: its tenants are
    /// in a protobuf or JSON body, and its handler holds a tenant token to
    /// the token's tenant.
    None,
}

/// Tenant-scoped routes that carry `tenant_id` in the body instead of the path.
const BODY_TENANT_ROUTES: &[&str] = &[
    "/v1/spans",
    "/v1/traces/search",
    "/v1/spans/aggregate",
    "/v1/retention",
    "/v1/evals",
];

/// Lists namespaces across tenants; scoped by the `tenant_id` query parameter.
const NAMESPACE_LIST_ROUTE: &str = "/v1/namespaces";

/// Root of the web viewer. Its files are public: the viewer asks the user for
/// a token and sends it on its own `/v1` calls.
const UI_ROUTE: &str = "/ui";
/// Readiness probe for orchestrators; public so probes need no token.
const HEALTH_ROUTE: &str = "/health";
/// Liveness probe for orchestrators; public so probes need no token.
const HEALTH_LIVE_ROUTE: &str = "/health/live";
/// Tells a client what its token may do; it names no tenant, so any valid token may ask.
const WHOAMI_ROUTE: &str = "/v1/whoami";

/// Whether a request path belongs to the web viewer: `/ui` itself or a path
/// below `/ui/`. Every such path is routed to the static file handler and to
/// nothing else, so this is the only path that skips the token check;
/// `/uix` and `/v1/ui` do not match.
fn is_ui_path(path: &str) -> bool {
    path.strip_prefix(UI_ROUTE)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Whether a path skips the bearer token check: the viewer, the two health
/// probes, and the metrics endpoint.
fn is_public_path(path: &str) -> bool {
    is_ui_path(path)
        || path == HEALTH_ROUTE
        || path == HEALTH_LIVE_ROUTE
        || path == metrics::METRICS_ROUTE
        || path == openapi::ROUTE
}

/// Read-shaped POST routes. Every other non-GET request needs a write grant.
fn is_write(method: &Method, path: &str) -> bool {
    match *method {
        Method::GET | Method::HEAD | Method::OPTIONS => false,
        Method::POST => {
            !matches!(path, "/v1/traces/search")
                && !path.ends_with("/aggregate")
                && !path.ends_with("/query")
        }
        _ => true,
    }
}

fn tenant_source(path: &str) -> TenantSource {
    if BODY_TENANT_ROUTES.contains(&path) {
        TenantSource::Body
    } else if path == "/v1/compact" {
        TenantSource::Global
    } else if path == NAMESPACE_LIST_ROUTE {
        TenantSource::Query
    } else if path_tenant(path).is_some() {
        TenantSource::Path
    } else {
        TenantSource::None
    }
}

fn path_tenant(path: &str) -> Option<&str> {
    for prefix in ["/v1/traces/", "/v1/namespaces/", "/v1/tables/"] {
        if let Some(rest) = path.strip_prefix(prefix) {
            return rest.split('/').next().filter(|tenant| !tenant.is_empty());
        }
    }
    None
}

/// Tenant named by an ingest, search, aggregate, retention, or eval body.
fn body_tenant(path: &str, bytes: &[u8]) -> Result<Option<String>, StatusCode> {
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| StatusCode::BAD_REQUEST)?;

    if path == "/v1/spans" {
        let spans = value
            .get("spans")
            .and_then(|value| value.as_array())
            .ok_or(StatusCode::BAD_REQUEST)?;
        let mut tenant: Option<String> = None;
        for span in spans {
            let current = span
                .get("tenant_id")
                .and_then(|value| value.as_str())
                .ok_or(StatusCode::BAD_REQUEST)?;
            match &tenant {
                Some(existing) if existing != current => return Err(StatusCode::FORBIDDEN),
                Some(_) => {}
                None => tenant = Some(current.to_string()),
            }
        }
        return Ok(tenant);
    }

    Ok(value
        .get("tenant_id")
        .and_then(|value| value.as_str())
        .map(str::to_string))
}

type AuthError = (StatusCode, axum::Json<ingest_handler::ErrorBody>);

fn auth_error(status: StatusCode) -> AuthError {
    let error = match status {
        StatusCode::UNAUTHORIZED => "unauthorized".to_string(),
        StatusCode::FORBIDDEN => "forbidden".to_string(),
        _ => status
            .canonical_reason()
            .map_or_else(|| "request rejected".to_string(), str::to_ascii_lowercase),
    };
    (status, axum::Json(ingest_handler::ErrorBody { error }))
}

async fn require_token(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Result<Response, AuthError> {
    let Some(auth) = &state.auth else {
        request.extensions_mut().insert(CallerAuth::None);
        return Ok(next.run(request).await);
    };
    if is_public_path(request.uri().path()) {
        return Ok(next.run(request).await);
    }

    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let Some(provided) = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_string)
    else {
        return Err(auth_error(StatusCode::UNAUTHORIZED));
    };

    let is_admin = auth
        .admin
        .as_deref()
        .is_some_and(|admin| tokens_equal(provided.as_bytes(), admin.as_bytes()));
    if is_admin {
        request.extensions_mut().insert(CallerAuth::Admin);
        return Ok(next.run(request).await);
    }

    let Some((tenant, role)) = auth.by_token.get(&provided) else {
        return Err(auth_error(StatusCode::UNAUTHORIZED));
    };
    if is_write(&method, &path) && *role == Role::Read {
        return Err(auth_error(StatusCode::FORBIDDEN));
    }

    match tenant_source(&path) {
        TenantSource::None => {}
        TenantSource::Global => return Err(auth_error(StatusCode::FORBIDDEN)),
        TenantSource::Query => check_query_tenant(request.uri(), tenant).map_err(auth_error)?,
        TenantSource::Path => {
            let actual = path_tenant(&path).ok_or_else(|| auth_error(StatusCode::FORBIDDEN))?;
            if actual != tenant {
                return Err(auth_error(StatusCode::FORBIDDEN));
            }
        }
        TenantSource::Body => {
            let (parts, body) = request.into_parts();
            let bytes = axum::body::to_bytes(body, MAX_REQUEST_BYTES)
                .await
                .map_err(|_| auth_error(StatusCode::PAYLOAD_TOO_LARGE))?;
            let actual = body_tenant(&path, &bytes).map_err(auth_error)?;
            if actual.as_deref().is_some_and(|actual| actual != tenant) {
                return Err(auth_error(StatusCode::FORBIDDEN));
            }
            request = Request::from_parts(parts, Body::from(bytes));
        }
    }

    request.extensions_mut().insert(CallerAuth::Tenant {
        tenant_id: tenant.clone(),
        can_write: *role == Role::Write,
    });
    request
        .extensions_mut()
        .insert(CallerTenant(tenant.clone()));
    Ok(next.run(request).await)
}

/// Refuses a `tenant_id` query parameter that names another tenant. Without
/// one, the handler limits the answer to the caller's tenant.
fn check_query_tenant(uri: &axum::http::Uri, tenant: &str) -> Result<(), StatusCode> {
    let axum::extract::Query(query) =
        axum::extract::Query::<namespace_handler::NamespacesQuery>::try_from_uri(uri)
            .map_err(|_| StatusCode::BAD_REQUEST)?;
    if query.tenant_id.is_some_and(|asked| asked != tenant) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(())
}

fn tokens_equal(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in left.iter().zip(right) {
        difference |= left ^ right;
    }
    difference == 0
}

/// What the presented token may do, for clients that show or hide write
/// actions: `{"auth":"none"|"admin"|"tenant","tenant_id":..,"can_write":..}`.
/// `auth` is `none` on a server without tokens (everything is allowed). The
/// token check has already refused a missing or unknown token with 401.
async fn get_whoami(caller: Option<axum::Extension<CallerAuth>>) -> axum::Json<serde_json::Value> {
    match caller.map(|axum::Extension(caller)| caller) {
        Some(CallerAuth::Admin) => axum::Json(serde_json::json!({
            "auth": "admin", "tenant_id": null, "can_write": true
        })),
        Some(CallerAuth::Tenant {
            tenant_id,
            can_write,
        }) => axum::Json(serde_json::json!({
            "auth": "tenant", "tenant_id": tenant_id, "can_write": can_write
        })),
        Some(CallerAuth::None) | None => axum::Json(serde_json::json!({
            "auth": "none", "tenant_id": null, "can_write": true
        })),
    }
}

/// Builds the full API router.
pub fn build_router(state: AppState) -> axum::Router {
    let auth_state = state.clone();
    let metrics_state = Arc::clone(&state.metrics);
    axum::Router::new()
        .route("/v1/spans", axum::routing::post(ingest_handler::post_spans))
        .route(otlp::TRACES_ROUTE, axum::routing::post(otlp::post_traces))
        .route(
            "/v1/compact",
            axum::routing::post(ingest_handler::post_compact),
        )
        .route(
            "/v1/traces/{tenant_id}/{namespace}/{trace_id}",
            axum::routing::get(query_handler::get_trace),
        )
        .route(
            "/v1/traces/search",
            axum::routing::post(query_handler::post_search),
        )
        .route(
            "/v1/traces/{tenant_id}/{namespace}/{trace_id}/spans/{span_id}/payload",
            axum::routing::get(query_handler::get_span_payload),
        )
        .route(
            "/v1/traces/{tenant_id}/{namespace}/{trace_id}",
            axum::routing::delete(ingest_handler::delete_trace),
        )
        .route(
            "/v1/retention",
            axum::routing::post(ingest_handler::post_retention),
        )
        .route(
            "/v1/namespaces/{tenant_id}/{namespace}/schema",
            axum::routing::get(query_handler::get_path_schema).put(query_handler::put_path_schema),
        )
        .route(
            "/v1/tables/{tenant_id}/{namespace}",
            axum::routing::get(table_handler::list_tables),
        )
        .route(
            "/v1/tables/{tenant_id}/{namespace}/{table}/schema",
            axum::routing::put(table_handler::put_table_schema)
                .get(table_handler::get_table_schema),
        )
        .route(
            "/v1/tables/{tenant_id}/{namespace}/{table}/records",
            axum::routing::post(table_handler::post_records),
        )
        .route(
            "/v1/tables/{tenant_id}/{namespace}/{table}/records/{record_id}",
            axum::routing::get(table_handler::get_record).delete(table_handler::delete_record),
        )
        .route(
            "/v1/tables/{tenant_id}/{namespace}/{table}/query",
            axum::routing::post(table_handler::post_record_query),
        )
        .route(
            "/v1/tables/{tenant_id}/{namespace}/{table}/aggregate",
            axum::routing::post(table_handler::post_record_aggregate),
        )
        .route(
            "/v1/spans/aggregate",
            axum::routing::post(query_handler::post_span_aggregate),
        )
        .route("/v1/evals", axum::routing::post(table_handler::post_evals))
        .route(
            NAMESPACE_LIST_ROUTE,
            axum::routing::get(namespace_handler::get_namespaces),
        )
        .route(HEALTH_ROUTE, axum::routing::get(health_handler::get_health))
        .route(
            HEALTH_LIVE_ROUTE,
            axum::routing::get(health_handler::get_live),
        )
        .route(WHOAMI_ROUTE, axum::routing::get(get_whoami))
        .route(
            metrics::METRICS_ROUTE,
            axum::routing::get(metrics::get_metrics),
        )
        .route(openapi::ROUTE, axum::routing::get(openapi::get_openapi))
        .route(UI_ROUTE, axum::routing::get(ui_handler::get_ui_index))
        .route("/ui/", axum::routing::get(ui_handler::get_ui_index))
        .route("/ui/{*path}", axum::routing::get(ui_handler::get_ui_file))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .layer(axum::middleware::from_fn_with_state(
            metrics_state,
            metrics::record_request,
        ))
        .layer(axum::middleware::from_fn_with_state(
            auth_state,
            require_token,
        ))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use chrono::{TimeZone, Utc};
    use http_body_util::BodyExt;
    use serde_json::{Value, json};
    use slatedb::object_store::memory::InMemory;
    use tower::ServiceExt;
    use tracelake_core::{Span, SpanStatus, SpanType};

    const BASE_PATH: &str = "tracelake/segments";

    fn example_span(trace_id: &str, span_id: &str, nanos: i64) -> Span {
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
                + chrono::Duration::nanoseconds(nanos),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
            input: Some(json!({ "prompt": "hello" })),
            output: None,
            tokens: None,
            cost_usd: None,
            model: Some("gpt-4o".to_string()),
            provider: None,
            error: None,
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }

    async fn test_state() -> AppState {
        test_state_with_limits(crate::limits::Limits::default()).await
    }

    async fn test_state_with_limits(limits: crate::limits::Limits) -> AppState {
        let db = tracelake_ingest::TraceLakeDb::open_in_memory("/server-test")
            .await
            .expect("db should open");
        AppState::with_limits(db, Arc::new(InMemory::new()), BASE_PATH, limits)
    }

    async fn call(
        app: axum::Router,
        method: &str,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(
                body.map(|value| value.to_string()).unwrap_or_default(),
            ))
            .expect("request should build");

        let response = app.oneshot(request).await.expect("request should complete");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body should read")
            .to_bytes();
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).expect("body should be json")
        };

        (status, value)
    }

    async fn call_auth(
        app: axum::Router,
        method: &str,
        uri: &str,
        body: Option<Value>,
        token: &str,
    ) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(Body::from(
                body.map(|value| value.to_string()).unwrap_or_default(),
            ))
            .expect("request should build");

        let response = app.oneshot(request).await.expect("request should complete");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body should read")
            .to_bytes();
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).expect("body should be json")
        };

        (status, value)
    }

    #[tokio::test]
    async fn end_to_end_ingest_fetch_search_compact_fetch() {
        let app = build_router(test_state().await);

        let mut failed = example_span("trace-1", "span-a", 1);
        failed.status = SpanStatus::Error;
        failed.error = Some("model timeout".to_string());
        let ok_later = example_span("trace-1", "span-b", 2);
        let other_trace = example_span("trace-2", "span-a", 3);

        // 1. Ingest.
        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [failed, ok_later, other_trace] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({ "written": 3 }));

        // 2. Fetch before compaction: hot only.
        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["trace_id"], "trace-1");
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(2));
        assert_eq!(body["spans"][0]["span_id"], "span-a");

        // 3. Missing trace: 404.
        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-absent",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // 4. Search for failed traces before compaction.
        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "status": "error"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["traces"][0]["trace_id"], "trace-1");
        assert_eq!(body["traces"][0]["first_error"]["message"], "model timeout");

        // 5. Text search before compaction uses the hot-store index.
        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "text_query": "timeout"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["traces"][0]["trace_id"], "trace-1");

        // 6. Compact: spans move to a segment (hot copies remain; the gap
        // known from Step 4).
        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["segments"], json!(["segment-000001"]));

        // 7. Fetch after compaction: hot + segment merge must dedup to the
        // same trace.
        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(2));

        // 8. Search after compaction: same answer through the merge path.
        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "status": "error"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["traces"][0]["span_count"], 2);

        // 9. Text search after compaction reads the segment index.
        let (status, body) = call(
            app,
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "text_query": "timeout"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["traces"][0]["trace_id"], "trace-1");
    }

    #[tokio::test]
    async fn ingested_attributes_are_exposed_as_a_path_schema() {
        let app = build_router(test_state().await);
        let mut span = example_span("trace-1", "span-a", 1);
        span.attributes = json!({
            "user_id": "u1",
            "experiment": { "variant": 2 },
            "score": 0.5,
            "tags": ["a", "b"]
        });

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [span] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/namespaces/tenantid-1/default/schema",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["paths"]["attributes.user_id"]["field_type"], "string");
        assert_eq!(
            body["paths"]["attributes.experiment.variant"]["field_type"],
            "i64"
        );
        assert_eq!(body["paths"]["attributes.score"]["field_type"], "f64");
        assert_eq!(body["paths"]["attributes.tags"]["field_type"], "[]string");

        let (status, _) = call(app, "GET", "/v1/namespaces/tenantid-1/absent/schema", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn path_schema_declarations_are_stored_and_reported() {
        let app = build_router(test_state().await);

        let (status, body) = call(
            app.clone(),
            "PUT",
            "/v1/namespaces/tenantid-1/default/schema",
            Some(json!({
                "paths": {
                    "attributes.user_id": {
                        "field_type": "string",
                        "filterable": true,
                        "strict": true
                    }
                }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["paths"]["attributes.user_id"]["field_type"], "string");
        assert_eq!(body["paths"]["attributes.user_id"]["declared"], true);
        assert_eq!(body["paths"]["attributes.user_id"]["strict"], true);

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/namespaces/tenantid-1/default/schema",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["paths"]["attributes.user_id"]["field_type"], "string");

        let (status, _) = call(
            app,
            "PUT",
            "/v1/namespaces/tenantid-1/default/schema",
            Some(json!({ "paths": { "not-a-root.user_id": { "field_type": "string" } } })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn path_filters_and_projection_work_over_http() {
        let app = build_router(test_state().await);

        let mut root = example_span("trace-1", "span-a", 1);
        root.attributes = json!({ "user_id": "u1" });
        let mut child = example_span("trace-1", "span-b", 2);
        child.attributes = json!({ "tool": "search" });
        let mut other = example_span("trace-2", "span-a", 3);
        other.attributes = json!({ "user_id": "u2" });

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [root, child, other] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let filter = json!({
            "predicate": {
                "scope": "any",
                "path": "attributes.user_id",
                "op": "eq",
                "value": "u1"
            }
        });
        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "filter": filter
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["traces"][0]["trace_id"], "trace-1");

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "include_paths": ["attributes.user_id"]
            })),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "include_paths is not a search field"
        );

        let (status, body) = call(
            app,
            "POST",
            "/v1/spans/aggregate",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "group_by": ["model"],
                "metrics": ["count"],
                "filter": filter
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rows"][0]["count"], 2);
    }

    #[tokio::test]
    async fn the_ingest_rate_cap_rejects_the_next_batch() {
        let app = build_router(
            test_state_with_limits(crate::limits::Limits {
                query_timeout: std::time::Duration::from_secs(5),
                max_concurrent_per_tenant: 16,
                max_reads_per_second: 1,
            })
            .await,
        );
        let span = example_span("trace-1", "span-a", 1);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [span.clone()] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(app, "POST", "/v1/spans", Some(json!({ "spans": [span] }))).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn summary_backfill_runs_only_on_a_writer() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let state = AppState::with_limits(
            writer.clone(),
            Arc::clone(&store),
            BASE_PATH,
            crate::limits::Limits::default(),
        );
        writer
            .put_spans(&[example_span("trace-1", "span-a", 1)])
            .await
            .expect("span should write");
        state.compact_once().await.expect("compaction should run");
        assert_eq!(state.backfill_summaries().await.expect("backfill runs"), 0);
        writer.flush().await.expect("writer should flush");
        drop((state, writer));

        let reader = tracelake_ingest::TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        let state =
            AppState::with_limits(reader, store, BASE_PATH, crate::limits::Limits::default());
        assert!(matches!(
            state.backfill_summaries().await,
            Err(tracelake_compact::CompactError::ReadOnly)
        ));
    }

    /// A lock file as another server would have written it, with `lease_ms`
    /// of its lease left (none when negative).
    fn write_foreign_lock(directory: &std::path::Path, owner: &str, lease_ms: i64) {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock is past 1970")
            .as_millis() as i64;
        std::fs::create_dir_all(directory).expect("directory should create");
        std::fs::write(
            directory.join("manifest.lock"),
            json!({ "owner": owner, "lease_expires_unix_ms": now_ms + lease_ms }).to_string(),
        )
        .expect("lock file should write");
    }

    #[tokio::test]
    async fn a_server_whose_hot_store_another_took_over_gives_up_its_manifest_locks() {
        let root = tempfile::tempdir().expect("temp dir");
        let segments = || -> Arc<dyn ObjectStore> {
            Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(root.path())
                    .expect("local store should open"),
            )
        };
        let hot: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let lease = Duration::from_millis(1_000);
        let directory = root.path().join("segments/tenantid-1/default");
        let lock_file = || std::fs::read(directory.join("manifest.lock")).expect("lock file");
        let lock_owner = || {
            serde_json::from_slice::<Value>(&lock_file()).expect("lock file should be json")["owner"]
                .clone()
        };
        let span = |trace: &str| Some(json!({ "spans": [example_span(trace, "span-a", 1)] }));

        // The old server compacts, and so holds the namespace's lock.
        let old_db = tracelake_ingest::TraceLakeDb::open(Arc::clone(&hot), "hot")
            .await
            .expect("db should open");
        let old_local = LocalManifests::new(root.path(), "old-server").with_lease(lease);
        let old =
            AppState::new(old_db, segments(), "segments").with_local_manifests(old_local.clone());
        let old_app = build_router(old.clone());
        let (status, _) = call(old_app.clone(), "POST", "/v1/spans", span("trace-1")).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(old_app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(lock_owner(), "old-server");

        // A new server opens the same hot store as a writer while the old
        // one still runs. The old one learns of it at its next write at the
        // latest, and gives up its locks.
        let new_db = tracelake_ingest::TraceLakeDb::open(Arc::clone(&hot), "hot")
            .await
            .expect("db should open");
        let new = AppState::new(new_db, segments(), "segments")
            .with_local_manifests(LocalManifests::new(root.path(), "new-server").with_lease(lease));
        let new_app = build_router(new.clone());
        let _ = call(old_app.clone(), "POST", "/v1/spans", span("trace-2")).await;
        tokio::time::timeout(
            Duration::from_secs(30),
            old.give_up_manifest_locks_when_fenced(),
        )
        .await
        .expect("the old server should learn that it was fenced");
        let (status, _, body) = call_raw(old_app.clone(), "GET", "/health", None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let health: Value = serde_json::from_slice(&body).expect("health is JSON");
        assert_eq!(health["reason"], "fenced by another writer");
        let (status, _, _) = call_raw(old_app.clone(), "GET", "/health/live", None).await;
        assert_eq!(status, StatusCode::OK);

        // The old server compacts no more and renews nothing.
        let lock_before = lock_file();
        let (status, _) = call(old_app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        old_local.renew_held();
        assert_eq!(lock_file(), lock_before);

        // The new one compacts as soon as the old lease is over, with the
        // old server still running.
        let (status, _) = call(new_app.clone(), "POST", "/v1/spans", span("trace-3")).await;
        assert_eq!(status, StatusCode::OK);
        tokio::time::sleep(lease * 2).await;
        let (status, body) = call(new_app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(lock_owner(), "new-server");
        let (status, body) = call(
            new_app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(1));
    }

    #[tokio::test]
    async fn compaction_answers_503_with_retry_after_while_another_owner_holds_the_lock() {
        let root = tempfile::tempdir().expect("temp dir");
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(root.path())
                .expect("local store should open"),
        );
        let db = tracelake_ingest::TraceLakeDb::open_in_memory("/server-lock-test")
            .await
            .expect("db should open");
        let state = AppState::new(db, store, "segments")
            .with_local_manifests(LocalManifests::new(root.path(), "this-server"));
        let app = build_router(state.clone());
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [example_span("trace-1", "span-a", 1)] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // What a server killed a moment ago leaves: its lock file, with two
        // and a half seconds of its lease to run.
        let directory = root.path().join("segments/tenantid-1/default");
        write_foreign_lock(&directory, "killed-server", 2_500);

        let (status, headers, body) = call_raw(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(header(&headers, "retry-after"), "3");
        let body: Value = serde_json::from_slice(&body).expect("body should be json");
        let message = body["error"].as_str().expect("error message");
        assert!(message.contains("killed-server"), "{message}");
        assert!(!directory.join("manifest.json").exists());
        // Nothing was lost or hidden by the refusal.
        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(1));
        // The start-up work waits for such a lock instead of failing; with
        // nothing to backfill it has nothing to wait for.
        state.start_up_maintenance().await;

        // The lease has run out: the next pass takes the namespace over.
        write_foreign_lock(&directory, "killed-server", -1);
        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["segments"], json!(["segment-000001"]));
        let lock: Value = serde_json::from_slice(
            &std::fs::read(directory.join("manifest.lock")).expect("lock file should read"),
        )
        .expect("lock file should be json");
        assert_eq!(lock["owner"], "this-server");
    }

    #[tokio::test]
    async fn orphan_files_are_deleted_at_start_and_after_a_compaction_pass() {
        let root = tempfile::tempdir().expect("temp dir");
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(root.path())
                .expect("local store should open"),
        );
        let db = tracelake_ingest::TraceLakeDb::open_in_memory("/server-orphan-test")
            .await
            .expect("db should open");
        let state = AppState::new(db, store, "segments")
            .with_local_manifests(LocalManifests::new(root.path(), "this-server"))
            .with_orphan_grace(Duration::ZERO);
        let app = build_router(state.clone());
        let directory = root.path().join("segments/tenantid-1/default");

        // At start, after a kill in the namespace's first pass: a file of
        // segment 1 that no manifest names, in a directory the killed
        // server's lock still covers for a moment. The start-up work waits
        // for the lease and then deletes the file.
        let first = directory.join("segment-000001.tracepack");
        let started = std::time::Instant::now();
        write_foreign_lock(&directory, "killed-server", 300);
        std::fs::write(&first, b"left by a crash").expect("file should write");
        state.start_up_maintenance().await;
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert!(!first.exists());

        // After a pass: the pass's own files stay, a leftover of a later
        // segment goes.
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [example_span("trace-1", "span-a", 1)] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["segments"], json!(["segment-000001"]));
        let leftover = directory.join("segment-000002.tracepack");
        std::fs::write(&leftover, b"left by a crash").expect("file should write");
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!leftover.exists());

        // After a pass that failed, too. This one cannot write the lock
        // file of a namespace: a directory has the name of the temporary
        // file it is written through.
        std::fs::create_dir_all(
            root.path()
                .join("segments/tenantid-1/blocked/manifest.lock.tmp"),
        )
        .expect("directory should be created");
        let blocked = Span {
            namespace: "blocked".to_string(),
            ..example_span("trace-2", "span-b", 2)
        };
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [blocked] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        std::fs::write(&leftover, b"left by a crash").expect("file should write");
        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert!(status.is_server_error(), "{status} {body}");
        assert_ne!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert!(!leftover.exists());

        let manifest =
            tracelake_compact::read_manifest(&state.store, "segments", "tenantid-1", "default")
                .await
                .expect("manifest should read")
                .expect("manifest should exist");
        for file in &manifest.segments[0].files {
            assert!(root.path().join(&file.path).is_file(), "{}", file.path);
        }
        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(1));
    }

    #[tokio::test]
    async fn a_compaction_whose_client_went_away_still_runs_to_its_end() {
        let state = test_state().await;
        let app = build_router(state.clone());
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [example_span("trace-1", "span-a", 1)] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // The pass waits at the compaction gate while its client gives up,
        // which drops the request's handler.
        let gate = Arc::clone(&state.compact_lock).lock_owned().await;
        let request = Request::builder()
            .method("POST")
            .uri("/v1/compact")
            .body(Body::empty())
            .expect("request should build");
        let abandoned =
            tokio::time::timeout(Duration::from_millis(100), app.clone().oneshot(request)).await;
        assert!(abandoned.is_err(), "the client left before the answer");
        drop(gate);

        let mut manifest = None;
        for _ in 0..500 {
            manifest =
                tracelake_compact::read_manifest(&state.store, BASE_PATH, "tenantid-1", "default")
                    .await
                    .expect("manifest should read")
                    .filter(|manifest| manifest.hot_deletes_pending.is_empty());
            if manifest.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let manifest = manifest.expect("the pass ran without its client");
        assert_eq!(manifest.segments.len(), 1);
        assert!(state.db.scan_all_spans().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_migration_answers_503_with_retry_after_while_another_owner_holds_the_table() {
        let root = tempfile::tempdir().expect("temp dir");
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(root.path())
                .expect("local store should open"),
        );
        let db = tracelake_ingest::TraceLakeDb::open_in_memory("/server-migration-lock-test")
            .await
            .expect("db should open");
        let state = AppState::new(db, store, "segments")
            .with_local_manifests(LocalManifests::new(root.path(), "this-server"));
        let app = build_router(state);
        let schema = |confidence: &str| {
            json!({
                "version": 1,
                "table": "findings",
                "primary_key": "finding_id",
                "fields": [
                    { "name": "finding_id", "field_type": "string", "required": true },
                    { "name": "confidence", "field_type": confidence, "required": true }
                ]
            })
        };
        let uri = "/v1/tables/tenantid-1/default/findings/schema";
        let (status, _) = call(app.clone(), "PUT", uri, Some(schema("string"))).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [{ "finding_id": "f-1", "confidence": "0.25" }] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        // Another compactor holds the table's directory: the type change,
        // which has to rewrite the table's segment, is refused for now.
        let directory = root
            .path()
            .join("segments/tenantid-1/default/tables/findings");
        write_foreign_lock(&directory, "other-server", 1_500);
        let request = Request::builder()
            .method("PUT")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(schema("f64").to_string()))
            .expect("request should build");
        let response = app.clone().oneshot(request).await.expect("request");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(header(response.headers(), "retry-after"), "2");
        let (status, body) = call(app.clone(), "GET", uri, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["version"], 1, "the schema is unchanged");

        write_foreign_lock(&directory, "other-server", -1);
        let (status, body) = call(app.clone(), "PUT", uri, Some(schema("f64"))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["version"], 2);
    }

    #[test]
    fn retry_after_rounds_a_lease_up_to_whole_seconds() {
        use crate::ingest_handler::retry_after_seconds;
        assert_eq!(retry_after_seconds(0), 1);
        assert_eq!(retry_after_seconds(1), 1);
        assert_eq!(retry_after_seconds(1_000), 1);
        assert_eq!(retry_after_seconds(1_001), 2);
        assert_eq!(retry_after_seconds(30_000), 30);
    }

    #[tokio::test]
    async fn a_read_only_server_serves_reads_and_rejects_writes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let span = example_span("trace-1", "span-a", 1);
        writer
            .put_spans(std::slice::from_ref(&span))
            .await
            .expect("span should write");
        writer.flush().await.expect("writer should flush");
        drop(writer);

        let reader = tracelake_ingest::TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        let app = build_router(AppState::with_limits(
            reader,
            store,
            BASE_PATH,
            crate::limits::Limits::default(),
        ));

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(1));

        let (status, _) = call(app, "POST", "/v1/spans", Some(json!({ "spans": [span] }))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[test]
    fn malformed_or_ambiguous_tenant_token_specs_are_rejected() {
        for spec in [
            "",
            "   ",
            "tenant",
            ":token",
            "tenant:",
            "tenant:   ",
            "tenant:token,",
            "tenant:token,,other:token2",
            "tenant:token:admin",
            "tenant:token:read:extra",
            "../tenant:token",
            "tenant:same,other:same:read",
        ] {
            assert!(
                parse_tenant_tokens(spec).is_err(),
                "{spec:?} must not disable or weaken authentication"
            );
        }
        assert!(validate_auth_config(Some("same"), Some("tenant:same")).is_err());
        assert!(validate_auth_config(Some(" "), None).is_err());
    }

    #[tokio::test]
    async fn every_non_otlp_mutation_is_read_only_and_changes_no_store_object() {
        let root = tempfile::tempdir().expect("temp store");
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(root.path())
                .expect("local store opens"),
        );
        let writer = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer opens");
        let state = AppState::new(writer.clone(), Arc::clone(&store), BASE_PATH);
        let app = build_router(state.clone());
        let span = example_span("trace-1", "span-a", 1);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [span.clone()] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let schema = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "id",
            "fields": [{ "name": "id", "field_type": "string", "required": true }]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(schema),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        writer.close().await.expect("writer closes");
        drop((app, state, writer));

        let reader = tracelake_ingest::TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader opens");
        let app = build_router(AppState::new(reader, Arc::clone(&store), BASE_PATH));
        // Opening SlateDB's read-only reader writes its checkpoint manifest;
        // snapshot after the reader is open so this checks only the routes.
        let before = snapshot_files(root.path());
        let changed_schema = json!({
            "version": 2,
            "table": "findings",
            "primary_key": "id",
            "fields": [{ "name": "id", "field_type": "i64", "required": true }]
        });
        let writes = [
            (
                "POST",
                "/v1/spans".to_string(),
                Some(json!({ "spans": [span] })),
            ),
            (
                "DELETE",
                "/v1/traces/tenantid-1/default/trace-1".to_string(),
                None,
            ),
            (
                "POST",
                "/v1/retention".to_string(),
                Some(
                    json!({ "tenant_id": "tenantid-1", "namespace": "default", "before": "2030-01-01T00:00:00Z" }),
                ),
            ),
            (
                "PUT",
                "/v1/namespaces/tenantid-1/default/schema".to_string(),
                Some(json!({ "paths": { "attributes.user": { "field_type": "string" } } })),
            ),
            (
                "PUT",
                "/v1/tables/tenantid-1/default/findings/schema".to_string(),
                Some(changed_schema),
            ),
            (
                "POST",
                "/v1/tables/tenantid-1/default/findings/records".to_string(),
                Some(json!({ "records": [{ "id": "record-1" }] })),
            ),
            (
                "DELETE",
                "/v1/tables/tenantid-1/default/findings/records/record-1".to_string(),
                None,
            ),
            (
                "POST",
                "/v1/evals".to_string(),
                Some(
                    json!({ "tenant_id": "tenantid-1", "namespace": "evals", "log": eval_log_fixture() }),
                ),
            ),
            ("POST", "/v1/compact".to_string(), None),
        ];
        for (method, uri, body) in writes {
            let (status, body) = call(app.clone(), method, &uri, body).await;
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "{method} {uri}: {body}"
            );
            assert_eq!(
                body["error"], "hot store is read-only in this process",
                "{method} {uri}"
            );
        }
        let after = snapshot_files(root.path());
        let changed: Vec<_> = after
            .keys()
            .filter(|key| before.get(*key) != after.get(*key))
            .chain(before.keys().filter(|key| !after.contains_key(*key)))
            .map(|key| key.display().to_string())
            .collect();
        assert_eq!(
            after, before,
            "no object changed; changed paths: {changed:?}"
        );
        let (status, _) = call(app, "GET", "/v1/traces/tenantid-1/default/trace-1", None).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "the original trace remains readable"
        );
    }

    fn snapshot_files(
        root: &std::path::Path,
    ) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
        fn visit(
            root: &std::path::Path,
            directory: &std::path::Path,
            files: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
        ) {
            for entry in std::fs::read_dir(directory).expect("store directory reads") {
                let path = entry.expect("directory entry reads").path();
                if path.is_dir() {
                    visit(root, &path, files);
                } else {
                    files.insert(
                        path.strip_prefix(root)
                            .expect("path is under store root")
                            .into(),
                        std::fs::read(path).expect("store file reads"),
                    );
                }
            }
        }
        let mut files = std::collections::BTreeMap::new();
        visit(root, root, &mut files);
        files
    }

    #[tokio::test]
    async fn bearer_token_is_required_when_configured() {
        let state = test_state()
            .await
            .with_api_token(Some("secret".to_string()));
        let app = build_router(state);

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/missing",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let request = Request::builder()
            .method("GET")
            .uri("/v1/traces/tenantid-1/default/missing")
            .header("authorization", "Bearer secret")
            .body(Body::empty())
            .expect("request should build");
        let response = app.oneshot(request).await.expect("request should complete");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn auth_failures_use_the_json_error_envelope() {
        let app = build_router(
            test_state()
                .await
                .with_tenant_tokens("tenantid-1:reader:read"),
        );
        let (status, headers, body) = call_raw(app.clone(), "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(header(&headers, "content-type"), "application/json");
        assert_eq!(
            serde_json::from_slice::<Value>(&body).expect("error is JSON"),
            json!({ "error": "unauthorized" })
        );
        let (status, headers, body) = call_raw(app, "POST", "/v1/spans", Some("reader")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(header(&headers, "content-type"), "application/json");
        assert_eq!(
            serde_json::from_slice::<Value>(&body).expect("error is JSON"),
            json!({ "error": "forbidden" })
        );
    }

    #[tokio::test]
    async fn invalid_span_is_rejected_with_400() {
        let app = build_router(test_state().await);

        let mut invalid = example_span("trace-1", "span-a", 1);
        invalid.tenant_id = String::new();

        let (status, body) = call(
            app,
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [invalid] })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("tenant_id"));
    }

    #[tokio::test]
    async fn unsafe_identifiers_are_rejected_before_touching_storage() {
        let app = build_router(test_state().await);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/evals",
            Some(json!({
                "tenant_id": "..",
                "namespace": "default",
                "log": { "eval": {}, "samples": [] }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("tenant_id"));

        let (status, _) = call(
            app,
            "GET",
            "/v1/tables/%2E%2E/default/findings/schema",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn tenants_and_namespaces_are_isolated() {
        let app = build_router(test_state().await);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [example_span("trace-isolated", "span-a", 1)] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-2/default/trace-isolated",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({ "tenant_id": "tenantid-2", "namespace": "default" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(0));

        let schema = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(schema),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [{ "finding_id": "f-1" }] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/tables/tenantid-2/default/findings/schema",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = call(
            app,
            "POST",
            "/v1/tables/tenantid-2/default/findings/query",
            Some(json!({ "limit": 10 })),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn over_limit_queries_are_rejected_with_429() {
        let app = build_router(
            test_state_with_limits(crate::limits::Limits {
                query_timeout: std::time::Duration::from_secs(5),
                max_concurrent_per_tenant: 0,
                max_reads_per_second: 0,
            })
            .await,
        );

        for (method, uri, body) in [
            ("GET", "/v1/traces/tenantid-1/default/trace-1", None),
            (
                "POST",
                "/v1/spans/aggregate",
                Some(json!({
                    "tenant_id": "tenantid-1",
                    "namespace": "default",
                    "metrics": ["count"]
                })),
            ),
            (
                "POST",
                "/v1/tables/tenantid-1/default/findings/query",
                Some(json!({ "limit": 10 })),
            ),
        ] {
            let (status, _) = call(app.clone(), method, uri, body).await;
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{method} {uri}");
        }

        let (status, _) = call(
            build_router(test_state().await),
            "GET",
            "/v1/traces/tenantid-1/default/trace-absent",
            None,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "a normal request still reaches the database"
        );
    }

    #[tokio::test]
    async fn malformed_body_is_rejected_with_400() {
        let app = build_router(test_state().await);

        let request = Request::builder()
            .method("POST")
            .uri("/v1/spans")
            .header("content-type", "application/json")
            .body(Body::from("{not json"))
            .expect("request should build");

        let response = app.oneshot(request).await.expect("request should complete");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    fn eval_log_fixture() -> Value {
        json!({
            "eval": {
                "eval_id": "eval-1",
                "task": "gsm8k",
                "model": "openai/gpt-4o",
                "status": "success"
            },
            "samples": [
                {
                    "id": "1",
                    "epoch": 1,
                    "input": "What is 2 + 2?",
                    "target": "4",
                    "output": { "completion": "4" },
                    "scores": { "accuracy": { "value": 1.0 } },
                    "metadata": { "trace_id": "trace-1" },
                    "model_usage": { "openai/gpt-4o": { "total_tokens": 15 } },
                    "total_time": 1.5,
                    "completed_at": "2026-10-01T12:00:02+00:00"
                },
                {
                    "id": "2",
                    "epoch": 1,
                    "input": "What is 9 * 9?",
                    "target": "81",
                    "scores": { "accuracy": { "value": 0.0 } },
                    "error": "model timeout"
                }
            ]
        })
    }

    #[tokio::test]
    async fn invalid_eval_samples_do_not_publish_their_schema() {
        let app = build_router(test_state().await);
        let mut log = eval_log_fixture();
        log["samples"][0]["id"] = json!({ "not": "a scalar id" });
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/evals",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "invalid-evals",
                "log": log
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = call(
            app,
            "GET",
            "/v1/tables/tenantid-1/invalid-evals/inspect_ai_samples/schema",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn eval_logs_are_stored_and_queried_through_custom_schemas() {
        let app = build_router(test_state().await);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/evals",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "evals",
                "log": eval_log_fixture()
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["written"], 2);
        assert_eq!(body["table"], "inspect_ai_samples");

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/tables/tenantid-1/evals/inspect_ai_samples/schema",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["primary_key"], "sample_id");

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/evals/inspect_ai_samples/query",
            Some(json!({
                "filter": { "ge": { "field": "score", "value": 0.5 } },
                "projection": ["sample_label", "task", "score", "trace_id"]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["records"][0]["sample_id"], "eval-1:1@1");
        assert_eq!(body["records"][0]["sample_label"], "1@1");
        assert_eq!(body["records"][0]["score"], 1.0);
        assert_eq!(body["records"][0]["trace_id"], "trace-1");
        assert!(body["records"][0].get("input").is_none());

        let (status, body) = call(app.clone(), "GET", "/v1/tables/tenantid-1/evals", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["tables"], json!(["inspect_ai_samples"]));

        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["record_segments"], json!(["segment-000001"]));

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/evals/inspect_ai_samples/query",
            Some(json!({
                "filter": { "eq": { "field": "task", "value": "gsm8k" } },
                "projection": ["score"],
                "limit": 10
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(2));
        assert_eq!(body["scanned_segments"], 1);

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/tables/tenantid-1/evals/inspect_ai_samples/records/eval-1:2@1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "error");
        assert_eq!(body["error"], "model timeout");
    }

    #[tokio::test]
    async fn empty_eval_logs_are_accepted_with_zero_rows() {
        let app = build_router(test_state().await);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/evals",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "evals-empty",
                "log": {
                    "eval": {
                        "eval_id": "eval-empty",
                        "task": "gsm8k",
                        "model": "openai/gpt-4o",
                        "status": "cancelled"
                    },
                    "samples": []
                }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["written"], 0);
        assert_eq!(body["table"], "inspect_ai_samples");

        let (status, body) = call(
            app,
            "POST",
            "/v1/tables/tenantid-1/evals-empty/inspect_ai_samples/query",
            Some(json!({ "limit": 10 })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(0));
    }

    #[tokio::test]
    async fn eval_runs_with_the_same_sample_ids_do_not_overwrite_each_other() {
        let app = build_router(test_state().await);
        let mut second = eval_log_fixture();
        second["eval"]["eval_id"] = json!("eval-2");

        for log in [eval_log_fixture(), second] {
            let (status, body) = call(
                app.clone(),
                "POST",
                "/v1/evals",
                Some(json!({
                    "tenant_id": "tenantid-1",
                    "namespace": "evals",
                    "log": log
                })),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["written"], 2);
        }

        let (status, body) = call(
            app,
            "POST",
            "/v1/tables/tenantid-1/evals/inspect_ai_samples/query",
            Some(json!({
                "projection": ["sample_id", "sample_label", "eval_id"],
                "limit": 10
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let records = body["records"].as_array().expect("records");
        assert_eq!(records.len(), 4);
        assert!(
            records
                .iter()
                .any(|row| row["sample_id"] == "eval-1:1@1" && row["sample_label"] == "1@1")
        );
        assert!(
            records
                .iter()
                .any(|row| row["sample_id"] == "eval-2:1@1" && row["sample_label"] == "1@1")
        );
    }

    #[tokio::test]
    async fn span_aggregation_groups_by_model_and_computes_percentiles() {
        let app = build_router(test_state().await);
        let mut spans = Vec::new();

        for (index, (model, latency_ms)) in [
            ("gpt-4o", 100),
            ("gpt-4o", 200),
            ("claude-3", 500),
            ("claude-3", 1000),
        ]
        .into_iter()
        .enumerate()
        {
            let mut span = example_span(&format!("trace-{index}"), "span-a", index as i64);
            span.model = Some(model.to_string());
            span.end_time = Some(span.start_time + chrono::Duration::milliseconds(latency_ms));
            spans.push(span);
        }

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": spans })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/spans/aggregate",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "group_by": ["model"],
                "metrics": [
                    "count",
                    { "p95": { "field": "latency_ms" } },
                    { "sum": { "field": "cost_usd" } }
                ]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let rows = body["rows"].as_array().expect("rows");
        assert_eq!(rows.len(), 2);

        let gpt = rows
            .iter()
            .find(|row| row["model"] == "gpt-4o")
            .expect("gpt-4o row");
        assert_eq!(gpt["count"], 2);
        let p95 = gpt["p95_latency_ms"].as_f64().expect("p95");
        assert!((100.0..=200.0).contains(&p95), "p95 was {p95}");

        let claude = rows
            .iter()
            .find(|row| row["model"] == "claude-3")
            .expect("claude row");
        assert_eq!(claude["count"], 2);
    }

    #[tokio::test]
    async fn record_aggregation_reads_column_files() {
        let app = build_router(test_state().await);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/evals",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "evals",
                "log": eval_log_fixture()
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/evals/inspect_ai_samples/aggregate",
            Some(json!({
                "group_by": ["task"],
                "metrics": [
                    "count",
                    { "avg": { "field": "score" } },
                    { "p50": { "field": "total_tokens" } }
                ]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let rows = body["rows"].as_array().expect("rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["task"], "gsm8k");
        assert_eq!(rows[0]["count"], 2);
        assert_eq!(rows[0]["avg_score"], 0.5);
    }

    #[tokio::test]
    async fn aggregation_reads_segments_written_before_a_schema_change() {
        let app = build_router(test_state().await);

        let v1 = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "severity", "field_type": "string", "required": true }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v1),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [{ "finding_id": "f-1", "severity": "high" }] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let v2 = json!({
            "version": 2,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "severity", "field_type": "string", "required": true },
                { "name": "confidence", "field_type": "f64", "required": false }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v2),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [
                { "finding_id": "f-2", "severity": "low", "confidence": 0.9 }
            ] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app,
            "POST",
            "/v1/tables/tenantid-1/default/findings/aggregate",
            Some(json!({
                "group_by": ["severity"],
                "metrics": ["count", { "avg": { "field": "confidence" } }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let rows = body["rows"].as_array().expect("rows");
        let high = rows
            .iter()
            .find(|row| row["severity"] == "high")
            .expect("high row");
        assert_eq!(high["count"], 1);
        assert!(high["avg_confidence"].is_null());

        let low = rows
            .iter()
            .find(|row| row["severity"] == "low")
            .expect("low row");
        assert_eq!(low["count"], 1);
        assert_eq!(low["avg_confidence"], 0.9);
    }

    #[tokio::test]
    async fn repeat_compaction_writes_nothing_and_does_not_duplicate_results() {
        let app = build_router(test_state().await);

        let mut first = example_span("trace-1", "span-a", 1);
        first.model = Some("gpt-4o".to_string());
        first.end_time = Some(first.start_time + chrono::Duration::milliseconds(100));
        let mut second = example_span("trace-1", "span-b", 2);
        second.model = Some("gpt-4o".to_string());
        second.end_time = Some(second.start_time + chrono::Duration::milliseconds(200));

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [first, second] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let schema = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(schema),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [{ "finding_id": "f-1" }] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["segments"], json!(["segment-000001"]));
        assert_eq!(body["record_segments"], json!(["segment-000001"]));

        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["segments"], json!([]));
        assert_eq!(body["record_segments"], json!([]));

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(2));

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/spans/aggregate",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "metrics": ["count"]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rows"][0]["count"], 2);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/query",
            Some(json!({ "limit": 10 })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(1));

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/aggregate",
            Some(json!({ "metrics": ["count"] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rows"][0]["count"], 1);
    }

    #[tokio::test]
    async fn deletes_are_visible_in_every_read_path_after_compaction() {
        use tracelake_compact::{
            RecordPackReader, TracePackWriter, read_manifest, read_record_manifest,
        };
        use tracelake_core::SegmentFileKind;

        let state = test_state().await;
        let store = Arc::clone(&state.store);
        let app = build_router(state);

        let mut gone = example_span("trace-gone", "span-a", 1);
        gone.status = SpanStatus::Error;
        gone.model = Some("gpt-4o".to_string());
        gone.output = Some(json!({ "text": "hallucination in the answer" }));
        gone.end_time = Some(gone.start_time + chrono::Duration::milliseconds(100));

        let mut kept = example_span("trace-keep", "span-a", 2);
        kept.model = Some("gpt-4o".to_string());
        kept.end_time = Some(kept.start_time + chrono::Duration::milliseconds(200));

        let schema = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(schema),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [gone, kept] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [
                { "finding_id": "f-gone" },
                { "finding_id": "f-keep" }
            ] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let before = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest reads")
            .expect("manifest exists");
        let before_trace_bytes: u64 = before.segments[0]
            .files
            .iter()
            .map(|file| file.size_bytes)
            .sum();
        let before_trace_id = before.segments[0].segment_id.clone();
        let before_records =
            read_record_manifest(&store, BASE_PATH, "tenantid-1", "default", "findings")
                .await
                .expect("record manifest reads")
                .expect("record manifest exists");
        let before_record_bytes: u64 = before_records.segments[0]
            .files
            .iter()
            .map(|file| file.size_bytes)
            .sum();

        let (status, _) = call(
            app.clone(),
            "DELETE",
            "/v1/traces/tenantid-1/default/trace-gone",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "DELETE",
            "/v1/tables/tenantid-1/default/findings/records/f-gone",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // A second compaction persists the tombstones and rewrites the
        // segments without the deleted rows.
        let (status, body) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["segments"], json!([]));

        let after = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest reads")
            .expect("manifest exists");
        assert_eq!(after.segments.len(), 1, "one rewritten segment");
        assert_ne!(after.segments[0].segment_id, before_trace_id);
        let after_trace_bytes: u64 = after.segments[0]
            .files
            .iter()
            .map(|file| file.size_bytes)
            .sum();
        assert!(
            after_trace_bytes < before_trace_bytes,
            "trace segment shrank from {before_trace_bytes} to {after_trace_bytes}"
        );

        let after_records =
            read_record_manifest(&store, BASE_PATH, "tenantid-1", "default", "findings")
                .await
                .expect("record manifest reads")
                .expect("record manifest exists");
        let after_record_bytes: u64 = after_records.segments[0]
            .files
            .iter()
            .map(|file| file.size_bytes)
            .sum();
        assert!(
            after_record_bytes < before_record_bytes,
            "record segment shrank from {before_record_bytes} to {after_record_bytes}"
        );

        let trace_pack = after.segments[0]
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("trace pack exists");
        assert!(
            TracePackWriter::new(Arc::clone(&store))
                .read_trace(&trace_pack.path, "trace-gone")
                .await
                .expect("pack reads")
                .is_none(),
            "the rewritten pack no longer holds the deleted trace"
        );

        let schema =
            tracelake_compact::read_schema(&store, BASE_PATH, "tenantid-1", "default", "findings")
                .await
                .expect("schema reads")
                .expect("schema exists");
        let fields: Vec<&str> = schema
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect();
        let record_pack = after_records.segments[0]
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::RecordPack)
            .expect("record pack exists");
        let packed = RecordPackReader::new(Arc::clone(&store))
            .read_pack(&record_pack.path, &schema, &fields)
            .await
            .expect("record pack reads");
        assert!(
            packed
                .iter()
                .all(|record| record.get("finding_id") != Some(&json!("f-gone"))),
            "the rewritten record pack no longer holds the deleted record"
        );

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-gone",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-keep",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["spans"].as_array().map(Vec::len), Some(1));

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "status": "error"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(0));

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "text_query": "hallucination"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(0));

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/tables/tenantid-1/default/findings/records/f-gone",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/query",
            Some(json!({ "limit": 10 })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let rows = body["records"].as_array().expect("records");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["finding_id"], "f-keep");

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/spans/aggregate",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "metrics": ["count"]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["rows"][0]["count"], 1);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/aggregate",
            Some(json!({ "metrics": ["count"] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rows"][0]["count"], 1);

        // Delete the survivors. The rewritten segments become empty and are
        // removed, and their files are deleted.
        let (status, _) = call(
            app.clone(),
            "DELETE",
            "/v1/traces/tenantid-1/default/trace-keep",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "DELETE",
            "/v1/tables/tenantid-1/default/findings/records/f-keep",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let empty = read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest reads")
            .expect("manifest exists");
        assert!(empty.segments.is_empty(), "the emptied segment is removed");
        assert!(
            store
                .head(&slatedb::object_store::path::Path::from(
                    trace_pack.path.as_str()
                ))
                .await
                .is_err(),
            "the old pack object is deleted"
        );

        let empty_records =
            read_record_manifest(&store, BASE_PATH, "tenantid-1", "default", "findings")
                .await
                .expect("record manifest reads")
                .expect("record manifest exists");
        assert!(empty_records.segments.is_empty());

        let (status, body) = call(
            app,
            "POST",
            "/v1/spans/aggregate",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "metrics": ["count"]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            body["rows"].as_array().is_none_or(|rows| rows.is_empty()),
            "no rows remain: {body}"
        );
    }

    #[tokio::test]
    async fn retention_deletes_traces_before_a_cutoff() {
        let app = build_router(test_state().await);

        let old = example_span("trace-old", "span-a", 0);
        let new = example_span("trace-new", "span-a", 5_000_000_000);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [old, new] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/retention",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "before": "2026-06-16T10:00:02Z"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["deleted_traces"], 1);

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-old",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-new",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-old",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, body) = call(
            app,
            "POST",
            "/v1/spans/aggregate",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "metrics": ["count"]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["rows"][0]["count"], 1);
    }

    #[tokio::test]
    async fn a_type_change_migrates_existing_rows() {
        use tracelake_compact::read_record_manifest;

        let state = test_state().await;
        let store = Arc::clone(&state.store);
        let app = build_router(state);

        let v1 = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "confidence", "field_type": "string", "required": true }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v1),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [
                { "finding_id": "f-1", "confidence": "0.25" },
                { "finding_id": "f-2", "confidence": "0.75" }
            ] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let mut span = example_span("trace-text", "span-a", 1);
        span.output = Some(json!({ "text": "hallucination in the answer" }));
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [span] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let before = read_record_manifest(&store, BASE_PATH, "tenantid-1", "default", "findings")
            .await
            .expect("manifest reads")
            .expect("manifest exists");
        let before_id = before.segments[0].segment_id.clone();

        let v2 = json!({
            "version": 2,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "confidence", "field_type": "f64", "required": true }
            ]
        });
        let (status, body) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v2),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["version"], 2);

        let after = read_record_manifest(&store, BASE_PATH, "tenantid-1", "default", "findings")
            .await
            .expect("manifest reads")
            .expect("manifest exists");
        assert_ne!(
            after.segments[0].segment_id, before_id,
            "the segment was rewritten under the new type"
        );

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/tables/tenantid-1/default/findings/records/f-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["confidence"].as_f64(), Some(0.25));

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/query",
            Some(json!({
                "filter": { "ge": { "field": "confidence", "value": 0.5 } }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let rows = body["records"].as_array().expect("records");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["finding_id"], "f-2");

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/aggregate",
            Some(json!({
                "metrics": ["count", { "avg": { "field": "confidence" } }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["rows"][0]["count"], 2);
        let average = body["rows"][0]["avg_confidence"]
            .as_f64()
            .expect("average is a number");
        assert!((average - 0.5).abs() < 1e-9, "average was {average}");

        let (status, body) = call(
            app,
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "text_query": "hallucination"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(1));
    }

    #[tokio::test]
    async fn a_type_change_that_cannot_convert_leaves_the_schema_unchanged() {
        let app = build_router(test_state().await);

        let v1 = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "code", "field_type": "string", "required": true }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v1),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [{ "finding_id": "f-1", "code": "abc" }] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let v2 = json!({
            "version": 2,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "code", "field_type": "i64", "required": true }
            ]
        });
        let (status, failure) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v2),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{failure}");

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/tables/tenantid-1/default/findings/schema",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["version"], 1);
        assert_eq!(body["fields"][1]["field_type"], "string");

        let (status, body) = call(
            app,
            "GET",
            "/v1/tables/tenantid-1/default/findings/records/f-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["code"], "abc");
    }

    #[tokio::test]
    async fn custom_tables_accept_records_only_after_schema_registration() {
        let app = build_router(test_state().await);
        let schema = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "severity", "field_type": "string", "required": true },
                { "name": "confidence", "field_type": "f64", "required": false }
            ]
        });
        let records = json!({
            "records": [
                { "finding_id": "f-1", "severity": "high", "confidence": 0.9 },
                { "finding_id": "f-2", "severity": "low", "confidence": 0.2 }
            ]
        });

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(records.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(schema.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(records),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["written"], 2);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/query",
            Some(json!({
                "filter": { "and": [
                    { "eq": { "field": "severity", "value": "high" } },
                    { "gt": { "field": "confidence", "value": 0.5 } }
                ]}
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["records"][0]["finding_id"], "f-1");

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [{ "finding_id": "f-3", "severity": "high", "nope": 1 }] })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, failure) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(json!({
                "version": 1,
                "table": "findings",
                "primary_key": "finding_id",
                "fields": [
                    { "name": "finding_id", "field_type": "string", "required": true },
                    { "name": "severity", "field_type": "i64", "required": true }
                ]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            failure["error"]
                .as_str()
                .is_some_and(|error| error.contains("severity")),
            "the conversion failure names the field: {failure}"
        );
    }

    #[tokio::test]
    async fn an_evolved_schema_reads_segments_written_under_the_old_one() {
        let app = build_router(test_state().await);

        let v1 = json!({
            "version": 1,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "severity", "field_type": "string", "required": true }
            ]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v1),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [{ "finding_id": "f-1", "severity": "high" }] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let v2 = json!({
            "version": 2,
            "table": "findings",
            "primary_key": "finding_id",
            "fields": [
                { "name": "finding_id", "field_type": "string", "required": true },
                { "name": "severity", "field_type": "string", "required": true },
                { "name": "confidence", "field_type": "f64", "required": false },
                {
                    "name": "source",
                    "field_type": "string",
                    "required": true,
                    "default": "manual"
                }
            ]
        });
        let (status, body) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(v2),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["version"], 2);

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/tables/tenantid-1/default/findings/records/f-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["source"], "manual");
        assert!(body.get("confidence").is_none());

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/records",
            Some(json!({ "records": [
                { "finding_id": "f-2", "severity": "high", "confidence": 0.9, "source": "scanner" }
            ] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/query",
            Some(json!({
                "filter": { "ge": { "field": "confidence", "value": 0.5 } },
                "projection": ["severity", "confidence", "source"]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["records"][0]["finding_id"], "f-2");

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/query",
            Some(json!({
                "filter": { "eq": { "field": "source", "value": "manual" } }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(1));
        assert_eq!(body["records"][0]["finding_id"], "f-1");
        assert_eq!(body["records"][0]["source"], "manual");

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/default/findings/query",
            Some(json!({ "limit": 10 })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["records"].as_array().map(Vec::len), Some(2));
    }

    #[tokio::test]
    async fn tenant_tokens_are_scoped_to_their_tenant_and_role() {
        let state = test_state()
            .await
            .with_tenant_tokens("tenantid-1:write-1,tenantid-2:read-2:read");
        let app = build_router(state);

        let span = example_span("trace-1", "span-a", 1);
        let (status, _) = call_auth(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [span] })),
            "write-1",
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call_auth(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
            "write-1",
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // A tenant token cannot read another tenant's path.
        let (status, _) = call_auth(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-2/default/trace-1",
            None,
            "write-1",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // A read token may query its own tenant, but not write it.
        let (status, _) = call_auth(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-2/default/missing",
            None,
            "read-2",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = call_auth(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [example_span("trace-2", "span-b", 2)] })),
            "read-2",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // A tenant token cannot compact across tenants.
        let (status, _) = call_auth(app.clone(), "POST", "/v1/compact", None, "write-1").await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // Unknown tokens are unauthenticated.
        let (status, _) = call_auth(
            app,
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
            "unknown",
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn tenant_tokens_cannot_write_another_tenants_body() {
        let state = test_state().await.with_tenant_tokens("tenantid-1:write-1");
        let app = build_router(state);

        let mut foreign = example_span("trace-9", "span-z", 1);
        foreign.tenant_id = "tenantid-2".to_string();
        let (status, _) = call_auth(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [foreign] })),
            "write-1",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // A body search for another tenant is refused before the query runs.
        let (status, _) = call_auth(
            app,
            "POST",
            "/v1/traces/search",
            Some(json!({ "tenant_id": "tenantid-2", "namespace": "default" })),
            "write-1",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn whoami_says_what_the_token_may_do() {
        let open = build_router(test_state().await);
        let (status, body) = call(open, "GET", "/v1/whoami", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!({ "auth": "none", "tenant_id": null, "can_write": true })
        );

        let state = test_state()
            .await
            .with_api_token(Some("secret".to_string()))
            .with_tenant_tokens("tenantid-1:write-1,tenantid-2:read-2:read");
        let app = build_router(state);
        let (status, body) = call_auth(app.clone(), "GET", "/v1/whoami", None, "secret").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!({ "auth": "admin", "tenant_id": null, "can_write": true })
        );
        let (_, body) = call_auth(app.clone(), "GET", "/v1/whoami", None, "write-1").await;
        assert_eq!(
            body,
            json!({ "auth": "tenant", "tenant_id": "tenantid-1", "can_write": true })
        );
        let (_, body) = call_auth(app.clone(), "GET", "/v1/whoami", None, "read-2").await;
        assert_eq!(
            body,
            json!({ "auth": "tenant", "tenant_id": "tenantid-2", "can_write": false })
        );
        let (status, _) = call_auth(app.clone(), "GET", "/v1/whoami", None, "nope").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = call(app, "GET", "/v1/whoami", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn an_admin_token_reaches_every_tenant() {
        let state = test_state()
            .await
            .with_api_token(Some("admin".to_string()))
            .with_tenant_tokens("tenantid-1:write-1");
        let app = build_router(state);

        let (status, _) = call_auth(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-2/default/missing",
            None,
            "admin",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = call_auth(app, "POST", "/v1/compact", None, "admin").await;
        assert_eq!(status, StatusCode::OK);
    }

    fn span_in(tenant_id: &str, namespace: &str, trace_id: &str) -> Span {
        Span {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            ..example_span(trace_id, "span-a", 1)
        }
    }

    fn namespace_list(pairs: &[(&str, &str)]) -> Value {
        let namespaces: Vec<Value> = pairs
            .iter()
            .map(|(tenant_id, namespace)| json!({ "tenant_id": tenant_id, "namespace": namespace }))
            .collect();
        json!({ "namespaces": namespaces })
    }

    /// Reduces a namespace listing to its (tenant, namespace) pairs, in the
    /// shape `namespace_list` builds.
    fn names_only(body: &Value) -> Value {
        let namespaces: Vec<Value> = body["namespaces"]
            .as_array()
            .expect("namespaces should be an array")
            .iter()
            .map(
                |entry| json!({ "tenant_id": entry["tenant_id"], "namespace": entry["namespace"] }),
            )
            .collect();
        json!({ "namespaces": namespaces })
    }

    /// The listing entry of one namespace.
    fn entry_of<'a>(body: &'a Value, tenant_id: &str, namespace: &str) -> &'a Value {
        body["namespaces"]
            .as_array()
            .expect("namespaces should be an array")
            .iter()
            .find(|entry| entry["tenant_id"] == tenant_id && entry["namespace"] == namespace)
            .expect("namespace should be listed")
    }

    /// `last_write_time` of one listed namespace, parsed.
    fn written_at(body: &Value, tenant_id: &str, namespace: &str) -> chrono::DateTime<Utc> {
        let text = entry_of(body, tenant_id, namespace)["last_write_time"]
            .as_str()
            .expect("last_write_time should be a string");
        assert!(text.ends_with('Z'), "{text} should be UTC");
        chrono::DateTime::parse_from_rfc3339(text)
            .expect("last_write_time should be RFC 3339")
            .with_timezone(&Utc)
    }

    async fn post_spans_ok(app: axum::Router, spans: Vec<Span>) {
        let (status, _) = call(app, "POST", "/v1/spans", Some(json!({ "spans": spans }))).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn namespaces_are_listed_before_and_after_compaction() {
        let state = test_state().await;
        let app = build_router(state.clone());

        let (status, body) = call(app.clone(), "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(names_only(&body), namespace_list(&[]));

        let before_write = Utc::now();
        post_spans_ok(
            app.clone(),
            vec![
                span_in("tenantid-2", "zeta", "trace-1"),
                span_in("tenantid-1", "default", "trace-1"),
                span_in("tenantid-1", "default", "trace-2"),
                span_in("tenantid-1", "alpha", "trace-1"),
            ],
        )
        .await;
        let expected = namespace_list(&[
            ("tenantid-1", "alpha"),
            ("tenantid-1", "default"),
            ("tenantid-2", "zeta"),
        ]);
        let (status, body) = call(app.clone(), "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(names_only(&body), expected);
        assert_eq!(entry_of(&body, "tenantid-1", "alpha")["span_count"], 1);
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 2);
        assert_eq!(entry_of(&body, "tenantid-2", "zeta")["span_count"], 1);
        let written = written_at(&body, "tenantid-1", "default");
        assert!(written.timestamp_millis() >= before_write.timestamp_millis());
        assert!(written <= Utc::now());
        let hot_listing = body;

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        let hot = state.db.list_namespaces(None).await.expect("hot list");
        assert!(
            hot.is_empty(),
            "compaction moves spans out of the hot store"
        );

        let (status, body) = call(app, "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(names_only(&body), expected);
        assert_eq!(
            body, hot_listing,
            "compaction moves spans; counts and write times stay"
        );
    }

    #[tokio::test]
    async fn records_only_and_deleted_namespaces_stay_listed() {
        let app = build_router(test_state().await);
        let schema = json!({
            "version": 1,
            "table": "notes",
            "primary_key": "id",
            "fields": [{ "name": "id", "field_type": "string", "required": true }]
        });
        let (status, _) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/records-only/notes/schema",
            Some(schema),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/tables/tenantid-1/records-only/notes/records",
            Some(json!({ "records": [{ "id": "n-1" }] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        post_spans_ok(app.clone(), vec![span_in("tenantid-1", "gone", "trace-1")]).await;
        let (status, _) = call(
            app.clone(),
            "DELETE",
            "/v1/traces/tenantid-1/gone/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let expected = namespace_list(&[("tenantid-1", "gone"), ("tenantid-1", "records-only")]);
        let (_, body) = call(app.clone(), "GET", "/v1/namespaces", None).await;
        assert_eq!(names_only(&body), expected);
        for namespace in ["gone", "records-only"] {
            let entry = entry_of(&body, "tenantid-1", namespace);
            assert_eq!(entry["span_count"], 0, "{namespace}");
            assert!(entry["last_write_time"].is_string(), "{namespace}");
        }
        let before_compaction = body;

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        let (_, body) = call(app, "GET", "/v1/namespaces", None).await;
        assert_eq!(names_only(&body), expected);
        assert_eq!(body, before_compaction);
    }

    #[tokio::test]
    async fn the_tenant_id_parameter_limits_the_list() {
        let app = build_router(test_state().await);
        post_spans_ok(
            app.clone(),
            vec![
                span_in("tenantid-1", "default", "trace-1"),
                span_in("tenantid-10", "default", "trace-1"),
                span_in("tenantid-2", "other", "trace-1"),
            ],
        )
        .await;

        let (status, body) = call(
            app.clone(),
            "GET",
            "/v1/namespaces?tenant_id=tenantid-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            names_only(&body),
            namespace_list(&[("tenantid-1", "default")])
        );

        let (status, body) =
            call(app.clone(), "GET", "/v1/namespaces?tenant_id=absent", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(names_only(&body), namespace_list(&[]));

        let (status, _) = call(app, "GET", "/v1/namespaces?tenant_id=..", None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn tenant_tokens_list_only_their_own_namespaces() {
        let state = test_state()
            .await
            .with_api_token(Some("admin".to_string()))
            .with_tenant_tokens("tenantid-1:write-1,tenantid-2:read-2:read");
        let app = build_router(state);
        for span in [
            span_in("tenantid-1", "default", "trace-1"),
            span_in("tenantid-2", "other", "trace-1"),
        ] {
            let (status, _) = call_auth(
                app.clone(),
                "POST",
                "/v1/spans",
                Some(json!({ "spans": [span] })),
                "admin",
            )
            .await;
            assert_eq!(status, StatusCode::OK);
        }

        let (status, _) = call(app.clone(), "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, body) = call_auth(app.clone(), "GET", "/v1/namespaces", None, "read-2").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            names_only(&body),
            namespace_list(&[("tenantid-2", "other")])
        );

        let (status, body) = call_auth(
            app.clone(),
            "GET",
            "/v1/namespaces?tenant_id=tenantid-2",
            None,
            "read-2",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            names_only(&body),
            namespace_list(&[("tenantid-2", "other")])
        );

        let (status, _) = call_auth(
            app.clone(),
            "GET",
            "/v1/namespaces?tenant_id=tenantid-1",
            None,
            "read-2",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (status, body) = call_auth(app.clone(), "GET", "/v1/namespaces", None, "write-1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            names_only(&body),
            namespace_list(&[("tenantid-1", "default")])
        );

        let (status, body) = call_auth(app, "GET", "/v1/namespaces", None, "admin").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            names_only(&body),
            namespace_list(&[("tenantid-1", "default"), ("tenantid-2", "other")])
        );
    }

    #[tokio::test]
    async fn a_read_only_server_lists_hot_and_compacted_namespaces() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let state = AppState::new(writer.clone(), Arc::clone(&store), BASE_PATH);
        let app = build_router(state);
        post_spans_ok(
            app.clone(),
            vec![span_in("tenantid-1", "compacted", "trace-1")],
        )
        .await;
        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
        post_spans_ok(app.clone(), vec![span_in("tenantid-1", "hot", "trace-1")]).await;
        writer.flush().await.expect("writer should flush");
        let (_, writer_listing) = call(app, "GET", "/v1/namespaces", None).await;

        let reader = tracelake_ingest::TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        let app = build_router(AppState::new(reader, store, BASE_PATH));
        let (status, body) = call(app, "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            names_only(&body),
            namespace_list(&[("tenantid-1", "compacted"), ("tenantid-1", "hot")])
        );
        assert_eq!(entry_of(&body, "tenantid-1", "compacted")["span_count"], 1);
        assert_eq!(entry_of(&body, "tenantid-1", "hot")["span_count"], 1);
        assert!(
            written_at(&body, "tenantid-1", "compacted") <= written_at(&body, "tenantid-1", "hot")
        );
        assert_eq!(body, writer_listing);
    }

    /// Lets the millisecond clock move so a later write gets a later time.
    async fn next_millisecond() {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    async fn list_all(app: axum::Router) -> Value {
        let (status, body) = call(app, "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::OK);
        body
    }

    async fn compact_ok(app: axum::Router) {
        let (status, _) = call(app, "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn span_counts_follow_deletes_once_compaction_rewrites_the_segment() {
        let app = build_router(test_state().await);
        post_spans_ok(
            app.clone(),
            vec![
                example_span("trace-1", "span-a", 1),
                example_span("trace-1", "span-b", 2),
                example_span("trace-2", "span-a", 3),
            ],
        )
        .await;
        let body = list_all(app.clone()).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 3);

        compact_ok(app.clone()).await;
        let body = list_all(app.clone()).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 3);
        let written = written_at(&body, "tenantid-1", "default");

        // The delete is a write. The compacted copies are masked at once but
        // stay counted until a compaction drops them from the segment.
        next_millisecond().await;
        let (status, _) = call(
            app.clone(),
            "DELETE",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let body = list_all(app.clone()).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 3);
        let deleted = written_at(&body, "tenantid-1", "default");
        assert!(deleted > written);

        compact_ok(app.clone()).await;
        let body = list_all(app).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 1);
        assert_eq!(written_at(&body, "tenantid-1", "default"), deleted);
    }

    #[tokio::test]
    async fn a_hot_trace_delete_lowers_the_count_at_once() {
        let app = build_router(test_state().await);
        post_spans_ok(
            app.clone(),
            vec![
                example_span("trace-1", "span-a", 1),
                example_span("trace-1", "span-b", 2),
                example_span("trace-2", "span-a", 3),
            ],
        )
        .await;

        let (status, _) = call(
            app.clone(),
            "DELETE",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let body = list_all(app).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 1);
    }

    #[tokio::test]
    async fn a_resent_span_is_counted_once_per_stored_copy_after_compaction() {
        let app = build_router(test_state().await);
        let span = example_span("trace-1", "span-a", 1);

        // Sent twice while hot: one key, counted per write until compaction
        // recounts the hot keys.
        post_spans_ok(app.clone(), vec![span.clone()]).await;
        post_spans_ok(app.clone(), vec![span.clone()]).await;
        let body = list_all(app.clone()).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 2);
        compact_ok(app.clone()).await;
        let body = list_all(app.clone()).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 1);

        // Sent again after compaction: a hot copy next to the compacted one.
        // Reads return the span once; the count sees two stored copies.
        post_spans_ok(app.clone(), vec![span]).await;
        compact_ok(app.clone()).await;
        let body = list_all(app.clone()).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 2);
        let (_, trace) = call(app, "GET", "/v1/traces/tenantid-1/default/trace-1", None).await;
        assert_eq!(trace["spans"].as_array().map(Vec::len), Some(1));
    }

    #[tokio::test]
    async fn last_write_time_moves_with_each_write_and_survives_a_restart() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let app = build_router(AppState::new(writer.clone(), Arc::clone(&store), BASE_PATH));

        post_spans_ok(app.clone(), vec![example_span("trace-1", "span-a", 1)]).await;
        let first = written_at(&list_all(app.clone()).await, "tenantid-1", "default");
        next_millisecond().await;
        post_spans_ok(app.clone(), vec![example_span("trace-2", "span-a", 2)]).await;
        let before_restart = list_all(app.clone()).await;
        let second = written_at(&before_restart, "tenantid-1", "default");
        assert!(second > first);
        assert_eq!(
            entry_of(&before_restart, "tenantid-1", "default")["span_count"],
            2
        );

        writer.flush().await.expect("writer should flush");
        drop(app);
        drop(writer);
        next_millisecond().await;
        let reopened = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should reopen");
        let app = build_router(AppState::new(reopened, store, BASE_PATH));

        assert_eq!(list_all(app).await, before_restart);
    }

    #[tokio::test]
    async fn data_written_before_statistics_is_counted_and_has_no_write_time() {
        // Hot keys as a version without namespace statistics wrote them.
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = slatedb::Db::builder("hot", Arc::clone(&store))
            .build()
            .await
            .expect("raw store should open");
        for trace_id in ["trace-1", "trace-2"] {
            let span = example_span(trace_id, "span-a", 1);
            old.put(
                tracelake_core::encode_span_storage_key(&span).expect("key should encode"),
                serde_json::to_vec(&span).expect("span should serialize"),
            )
            .await
            .expect("span should write");
        }
        old.close().await.expect("raw store should close");
        let expected = json!({ "namespaces": [{
            "tenant_id": "tenantid-1",
            "namespace": "default",
            "span_count": 2,
            "last_write_time": null
        }] });

        // A read-only server cannot add statistics, so it counts the keys.
        let reader = tracelake_ingest::TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        let app = build_router(AppState::new(reader, Arc::clone(&store), BASE_PATH));
        assert_eq!(list_all(app).await, expected);

        // A writer counts them once when it opens the store.
        let writer = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        let app = build_router(AppState::new(writer, store, BASE_PATH));
        assert_eq!(list_all(app.clone()).await, expected);

        post_spans_ok(app.clone(), vec![example_span("trace-3", "span-a", 1)]).await;
        let body = list_all(app).await;
        assert_eq!(entry_of(&body, "tenantid-1", "default")["span_count"], 3);
        assert!(entry_of(&body, "tenantid-1", "default")["last_write_time"].is_string());
    }

    #[tokio::test]
    async fn a_namespace_with_only_segments_is_counted_from_its_manifest() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let first = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot-a")
            .await
            .expect("hot store should open");
        let app = build_router(AppState::new(first, Arc::clone(&store), BASE_PATH));
        post_spans_ok(
            app.clone(),
            vec![
                example_span("trace-1", "span-a", 1),
                example_span("trace-2", "span-a", 2),
            ],
        )
        .await;
        compact_ok(app).await;

        // Another hot store over the same segments: nothing hot and no
        // statistics, as for segments compacted by an older version.
        let second = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot-b")
            .await
            .expect("second hot store should open");
        let app = build_router(AppState::new(second, store, BASE_PATH));

        assert_eq!(
            list_all(app).await,
            json!({ "namespaces": [{
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "span_count": 2,
                "last_write_time": null
            }] })
        );
    }

    #[tokio::test]
    async fn summaries_carry_the_worst_status_of_every_span() {
        let app = build_router(test_state().await);
        let mut silent_failure = example_span("trace-failed", "span-b", 2);
        silent_failure.status = SpanStatus::Error;
        let mut timed_out = example_span("trace-slow", "span-a", 3);
        timed_out.status = SpanStatus::Timeout;
        post_spans_ok(
            app.clone(),
            vec![
                example_span("trace-failed", "span-a", 1),
                silent_failure,
                timed_out,
                example_span("trace-slow", "span-b", 4),
                example_span("trace-fine", "span-a", 5),
            ],
        )
        .await;
        let search = |status: Option<&str>| json!({ "tenant_id": "tenantid-1", "namespace": "default", "status": status });
        let statuses = |body: &Value| -> Vec<(String, String)> {
            let mut found: Vec<(String, String)> = body["traces"]
                .as_array()
                .expect("traces should be an array")
                .iter()
                .map(|summary| {
                    (
                        summary["trace_id"].as_str().unwrap_or_default().to_string(),
                        summary["status"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect();
            found.sort();
            found
        };
        let pair = |trace_id: &str, status: &str| (trace_id.to_string(), status.to_string());

        // Hot first, then the same answers from the compacted segment.
        for round in 0..2 {
            let (status, body) =
                call(app.clone(), "POST", "/v1/traces/search", Some(search(None))).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                statuses(&body),
                [
                    pair("trace-failed", "error"),
                    pair("trace-fine", "ok"),
                    pair("trace-slow", "timeout"),
                ],
                "round {round}"
            );

            // A failed span without an error text still marks its trace.
            let (_, body) = call(
                app.clone(),
                "POST",
                "/v1/traces/search",
                Some(search(Some("error"))),
            )
            .await;
            assert_eq!(statuses(&body), [pair("trace-failed", "error")]);
            let first_error = &body["traces"][0]["first_error"];
            assert_eq!(first_error["span_id"], "span-b");
            assert_eq!(first_error["message"], Value::Null);

            // The status filter tests the trace status, the worst over every
            // span: a trace with one ok span is not an ok trace.
            let (_, body) = call(
                app.clone(),
                "POST",
                "/v1/traces/search",
                Some(search(Some("ok"))),
            )
            .await;
            assert_eq!(statuses(&body), [pair("trace-fine", "ok")], "round {round}");

            compact_ok(app.clone()).await;
        }
    }

    #[tokio::test]
    async fn a_time_filter_does_not_change_a_traces_span_count_or_status() {
        let app = build_router(test_state().await);
        let hour = 3_600_000_000_000i64;
        let early = example_span("trace-1", "s-early", 0);
        let mut failed_late = example_span("trace-1", "s-err", 10 * hour);
        failed_late.status = SpanStatus::Error;
        failed_late.error = Some("boom".to_string());
        let search = json!({
            "tenant_id": "tenantid-1",
            "namespace": "default",
            "time_end": early.start_time + chrono::Duration::hours(1),
        });

        post_spans_ok(app.clone(), vec![early]).await;
        compact_ok(app.clone()).await;
        // A late failing span of the same trace: hot at first, then in a
        // second segment that the time filter (on trace start) prunes.
        post_spans_ok(app.clone(), vec![failed_late]).await;

        for round in 0..2 {
            let (status, body) = call(
                app.clone(),
                "POST",
                "/v1/traces/search",
                Some(search.clone()),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                body["traces"].as_array().map(Vec::len),
                Some(1),
                "round {round}"
            );
            let trace = &body["traces"][0];
            assert_eq!(trace["trace_id"], "trace-1");
            assert_eq!(trace["span_count"], 2, "round {round}");
            assert_eq!(trace["status"], "error", "round {round}");
            assert_eq!(trace["first_error"]["message"], "boom", "round {round}");
            assert_eq!(body["segments_pruned"], round, "round {round}");

            compact_ok(app.clone()).await;
        }
    }

    #[tokio::test]
    async fn a_text_query_over_a_limit_is_a_400_before_it_is_parsed() {
        let app = build_router(test_state().await);
        let search = |text: &str| json!({ "tenant_id": "tenantid-1", "namespace": "default", "text_query": text });
        let nested = |depth: usize| format!("{}refund{}", "(".repeat(depth), ")".repeat(depth));

        // Parsing a query nested this deep would not finish within the test;
        // the answer comes from the guard.
        for (text, reason) in [
            (nested(24), "24 opening parentheses, the limit is 16"),
            (nested(9), "parentheses nested 9 deep, the limit is 8"),
            ("(".repeat(40), "40 opening parentheses, the limit is 16"),
            ("a".repeat(1_025), "1025 bytes, the limit is 1024"),
        ] {
            let (status, body) = call(
                app.clone(),
                "POST",
                "/v1/traces/search",
                Some(search(&text)),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{text:?}");
            assert_eq!(
                body["error"],
                format!("query is invalid: invalid text_query: {reason}"),
            );
        }

        for text in [nested(8), "a".repeat(1_024), "(refund) ".repeat(16)] {
            let (status, _) = call(
                app.clone(),
                "POST",
                "/v1/traces/search",
                Some(search(&text)),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{text:?}");
        }
    }

    #[tokio::test]
    async fn a_malformed_text_query_is_a_400_with_the_parser_message() {
        let app = build_router(test_state().await);
        let search = |text: &str| json!({ "tenant_id": "tenantid-1", "namespace": "default", "text_query": text });
        let invalid = [
            "it's",
            "apply-patch: upstream",
            "\"refund",
            "(refund",
            "refund AND",
            "foo:",
            "[1]",
        ];
        let valid = [
            "refund",
            "apply-patch",
            "\"model timeout\"",
            "timeout AND (model OR tool)",
            "error:timeout",
            "foo\\:bar",
        ];

        // The same answers with no data, with hot spans, and after compaction.
        for round in 0..3 {
            for text in invalid {
                let (status, body) =
                    call(app.clone(), "POST", "/v1/traces/search", Some(search(text))).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "round {round}: {text:?}");
                let message = body["error"].as_str().expect("error should be text");
                assert!(message.contains("invalid text_query: "), "{message}");
            }
            for text in valid {
                let (status, body) =
                    call(app.clone(), "POST", "/v1/traces/search", Some(search(text))).await;
                assert_eq!(status, StatusCode::OK, "round {round}: {text:?}");
                assert!(body["traces"].is_array(), "round {round}: {text:?}");
            }

            if round == 0 {
                let mut failed = example_span("trace-1", "span-a", 1);
                failed.error = Some("model timeout".to_string());
                post_spans_ok(app.clone(), vec![failed]).await;
            } else {
                compact_ok(app.clone()).await;
            }
        }

        let (status, body) = call(
            app,
            "POST",
            "/v1/traces/search",
            Some(search("\"model timeout\"")),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["traces"].as_array().map(Vec::len), Some(1));
    }

    const INDEX_HTML: &str = "<!doctype html><title>viewer</title>";
    const APP_JS: &str = "console.log('viewer');";
    const SECRET: &str = "outside the viewer directory";

    /// A temp dir holding `dist/`, a stand-in for the built viewer, next to a
    /// `secret.txt` that must never be served.
    fn fake_viewer() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("temp dir");
        let dist = dir.path().join("dist");
        std::fs::create_dir_all(dist.join("assets")).expect("assets dir");
        std::fs::write(dist.join("index.html"), INDEX_HTML).expect("index");
        std::fs::write(dist.join("assets/app-abc123.js"), APP_JS).expect("asset");
        std::fs::write(dist.join("favicon.svg"), "<svg/>").expect("icon");
        std::fs::write(dir.path().join("secret.txt"), SECRET).expect("secret");
        dir
    }

    async fn call_raw(
        app: axum::Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        let mut request = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let request = request.body(Body::empty()).expect("request should build");

        let response = app.oneshot(request).await.expect("request should complete");
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body should read")
            .to_bytes();

        (status, headers, bytes.to_vec())
    }

    fn header<'a>(headers: &'a axum::http::HeaderMap, name: &str) -> &'a str {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn the_viewer_serves_its_files_and_falls_back_to_the_entry_page() {
        let dir = fake_viewer();
        let app = build_router(test_state().await.with_ui_dir(dir.path().join("dist")));

        for uri in [
            "/ui",
            "/ui/",
            "/ui/index.html",
            "/ui/acme/prod/trace/abc",
            "/ui/acme/prod/",
            "/ui/no-such-file.js",
            "/ui/?tenant=acme",
        ] {
            let (status, headers, body) = call_raw(app.clone(), "GET", uri, None).await;
            assert_eq!(status, StatusCode::OK, "{uri}");
            assert_eq!(body, INDEX_HTML.as_bytes(), "{uri}");
            assert_eq!(header(&headers, "content-type"), "text/html; charset=utf-8");
            assert_eq!(header(&headers, "cache-control"), "no-cache", "{uri}");
        }

        let (status, headers, body) =
            call_raw(app.clone(), "GET", "/ui/assets/app-abc123.js?v=1", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, APP_JS.as_bytes());
        assert_eq!(
            header(&headers, "content-type"),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            header(&headers, "cache-control"),
            "public, max-age=31536000, immutable"
        );

        let (status, headers, body) = call_raw(app.clone(), "GET", "/ui/favicon.svg", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"<svg/>");
        assert_eq!(header(&headers, "content-type"), "image/svg+xml");
        assert_eq!(header(&headers, "cache-control"), "no-cache");

        for uri in ["/ui/assets/missing-abc123.js", "/ui/assets"] {
            let (status, headers, _) = call_raw(app.clone(), "GET", uri, None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
            assert_eq!(
                header(&headers, "content-type"),
                "text/plain; charset=utf-8"
            );
        }
    }

    #[tokio::test]
    async fn the_viewer_answers_head_requests_without_a_body() {
        let dir = fake_viewer();
        let app = build_router(test_state().await.with_ui_dir(dir.path().join("dist")));

        for (uri, content_type, length) in [
            ("/ui", "text/html; charset=utf-8", INDEX_HTML.len()),
            (
                "/ui/deep/link",
                "text/html; charset=utf-8",
                INDEX_HTML.len(),
            ),
            (
                "/ui/assets/app-abc123.js",
                "text/javascript; charset=utf-8",
                APP_JS.len(),
            ),
        ] {
            let (status, headers, body) = call_raw(app.clone(), "HEAD", uri, None).await;
            assert_eq!(status, StatusCode::OK, "{uri}");
            assert!(body.is_empty(), "{uri}");
            assert_eq!(header(&headers, "content-type"), content_type, "{uri}");
            assert_eq!(header(&headers, "content-length"), length.to_string());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_viewer_never_reads_outside_its_directory() {
        let dir = fake_viewer();
        let dist = dir.path().join("dist");
        let secret = dir.path().join("secret.txt");
        std::os::unix::fs::symlink(&secret, dist.join("leak.txt")).expect("symlink");
        std::os::unix::fs::symlink(&secret, dist.join("assets/leak.js")).expect("symlink");
        std::os::unix::fs::symlink(dist.join("assets/app-abc123.js"), dist.join("alias.js"))
            .expect("symlink");
        std::fs::write(dist.join(".env"), SECRET).expect("hidden file");
        std::fs::create_dir_all(dist.join(".git")).expect("hidden dir");
        std::fs::write(dist.join(".git/config"), SECRET).expect("hidden file");
        std::fs::write(dist.join("assets/.secret"), SECRET).expect("hidden file");
        let app = build_router(test_state().await.with_ui_dir(&dist));
        let absolute = secret.to_str().expect("temp paths are utf-8");

        let refused = [
            "/ui/../secret.txt",
            "/ui/%2e%2e/secret.txt",
            "/ui/%2E%2E/secret.txt",
            "/ui/..%2fsecret.txt",
            "/ui/%2e%2e%2fsecret.txt",
            "/ui/assets/../../secret.txt",
            "/ui/assets/..%2f..%2fsecret.txt",
            "/ui/..%5csecret.txt",
            "/ui/secret%00.txt",
            "/ui/assets/leak.js",
            "/ui/assets/.secret",
            "/ui/assets/%2esecret",
        ];
        for uri in refused {
            let (status, _, body) = call_raw(app.clone(), "GET", uri, None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
            assert_eq!(body, b"Not found.\n", "{uri}");
        }

        // Not refused, but still nothing from outside: these are answered
        // like any client-side route. Hidden files are among them: a part
        // that starts with a dot is never served as a file, but an id in one
        // of the viewer's routes may start with one.
        for uri in [
            "/ui/leak.txt",
            "/ui/%252e%252e/secret.txt",
            "/ui//etc/hostname",
            "/ui/.env",
            "/ui/%2eenv",
            "/ui/.git/config",
            "/ui/./index.html",
            "/ui/t/acme/.dotns",
            "/ui/t/acme/odd/trace/.hidden",
        ] {
            let (status, _, body) = call_raw(app.clone(), "GET", uri, None).await;
            assert_eq!(status, StatusCode::OK, "{uri}");
            assert_eq!(body, INDEX_HTML.as_bytes(), "{uri}");
        }

        // The secret's absolute path, plain and encoded, is a route, or
        // refused below assets/; never read.
        for uri in [
            format!("/ui/{absolute}"),
            format!("/ui/{}", absolute.replace('/', "%2f")),
            format!("/ui/assets/{}", absolute.replace('/', "%2F")),
        ] {
            let (status, _, body) = call_raw(app.clone(), "GET", &uri, None).await;
            assert!(
                status == StatusCode::NOT_FOUND || body == INDEX_HTML.as_bytes(),
                "{uri}: {status}"
            );
            assert!(!String::from_utf8_lossy(&body).contains(SECRET), "{uri}");
        }

        // Bytes that are not UTF-8 never reach the file handler.
        let (status, _, body) = call_raw(app.clone(), "GET", "/ui/%ff%fe", None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(!String::from_utf8_lossy(&body).contains(SECRET));

        // A symlink that stays inside the directory is an ordinary file.
        let (status, _, body) = call_raw(app, "GET", "/ui/alias.js", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, APP_JS.as_bytes());
    }

    #[tokio::test]
    async fn a_missing_viewer_build_answers_404_and_the_api_keeps_working() {
        let dir = tempfile::tempdir().expect("temp dir");
        let without_index = dir.path().to_path_buf();
        let absent = dir.path().join("absent");
        // A directory that is not a built viewer serves none of its files,
        // so pointing the server at the wrong place exposes nothing.
        std::fs::create_dir_all(without_index.join("assets")).expect("assets dir");
        std::fs::write(without_index.join("notes.txt"), SECRET).expect("file");
        std::fs::write(without_index.join("assets/app.js"), SECRET).expect("file");

        for ui_dir in [absent, without_index] {
            let app = build_router(test_state().await.with_ui_dir(&ui_dir));

            for uri in ["/ui", "/ui/", "/ui/acme/prod"] {
                let (status, headers, body) = call_raw(app.clone(), "GET", uri, None).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
                assert_eq!(
                    header(&headers, "content-type"),
                    "text/plain; charset=utf-8"
                );
                let text = String::from_utf8(body).expect("message is text");
                assert!(text.contains("not built"), "{text}");
                assert!(text.contains("cd tracelake-ui && npm install && npm run build"));
            }
            for uri in ["/ui/assets/app.js", "/ui/notes.txt"] {
                let (status, _, body) = call_raw(app.clone(), "GET", uri, None).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
                let text = String::from_utf8(body).expect("message is text");
                assert!(text.contains("not built"), "{uri}: {text}");
            }

            let (status, body) = call(app, "GET", "/v1/namespaces", None).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body, json!({ "namespaces": [] }));
        }
    }

    #[tokio::test]
    async fn the_viewer_is_public_and_the_api_still_requires_a_token() {
        let dir = fake_viewer();
        let state = test_state()
            .await
            .with_ui_dir(dir.path().join("dist"))
            .with_api_token(Some("admin".to_string()))
            .with_tenant_tokens("tenantid-1:write-1,tenantid-2:read-2:read");
        let app = build_router(state);

        for uri in [
            "/ui",
            "/ui/",
            "/ui/assets/app-abc123.js",
            "/ui/acme/prod/trace/abc",
        ] {
            for token in [None, Some("not-a-token")] {
                let (status, _, _) = call_raw(app.clone(), "GET", uri, token).await;
                assert_eq!(status, StatusCode::OK, "{uri} with {token:?}");
            }
        }

        // Nothing outside /ui is exempt, including paths that only look alike.
        for (method, uri) in [
            ("GET", "/v1/namespaces"),
            ("GET", "/v1/namespaces?tenant_id=tenantid-1"),
            ("GET", "/v1/namespaces/tenantid-1/default/schema"),
            ("GET", "/v1/traces/tenantid-1/default/trace-1"),
            ("DELETE", "/v1/traces/tenantid-1/default/trace-1"),
            ("POST", "/v1/spans"),
            ("POST", "/v1/traces/search"),
            ("POST", "/v1/compact"),
            ("GET", "/v1/ui"),
            ("GET", "/v1/ui/index.html"),
            ("GET", "/uix"),
            ("GET", "/ui-admin/"),
            ("GET", "/UI/"),
            ("GET", "/%75i/"),
            ("GET", "//ui/"),
        ] {
            for token in [None, Some("not-a-token")] {
                let (status, _, _) = call_raw(app.clone(), method, uri, token).await;
                assert_eq!(
                    status,
                    StatusCode::UNAUTHORIZED,
                    "{method} {uri} with {token:?}"
                );
            }
        }

        // A path under /ui reaches only the file handler, never an API route.
        for uri in [
            "/ui/../v1/namespaces",
            "/ui/%2e%2e/v1/namespaces",
            "/ui/..%2fv1%2fnamespaces",
        ] {
            let (status, _, body) = call_raw(app.clone(), "GET", uri, None).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
            assert_eq!(body, b"Not found.\n", "{uri}");
        }
        let (status, _, _) = call_raw(app.clone(), "POST", "/ui/", None).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);

        // Tokens keep their scope on the API.
        let (status, _) = call_auth(
            app.clone(),
            "GET",
            "/v1/namespaces?tenant_id=tenantid-1",
            None,
            "read-2",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) = call_auth(app, "GET", "/v1/namespaces", None, "admin").await;
        assert_eq!(status, StatusCode::OK);
    }

    #[test]
    fn only_ui_and_paths_below_it_are_viewer_paths() {
        for path in [
            "/ui",
            "/ui/",
            "/ui/index.html",
            "/ui/a/b",
            "/ui/../v1/spans",
        ] {
            assert!(is_ui_path(path), "{path}");
        }
        for path in [
            "",
            "/",
            "/uix",
            "/ui-admin",
            "/ui.html",
            "/UI",
            "/v1/ui",
            "/v1/ui/",
            "/v1/spans",
            "ui/",
            "//ui/",
            "/%75i/",
        ] {
            assert!(!is_ui_path(path), "{path}");
        }
    }

    #[test]
    fn health_probes_are_public_and_only_their_exact_paths() {
        for path in ["/health", "/health/live", "/metrics", "/openapi.json"] {
            assert!(is_public_path(path), "{path}");
        }
        for path in [
            "/health/",
            "/healthz",
            "/health/ready",
            "/v1/health",
            "/metrics/",
            "/metricsz",
            "/v1/metrics",
            "/openapi.json/",
            "/openapi",
            "/v1/openapi.json",
        ] {
            assert!(!is_public_path(path), "{path}");
        }
    }

    #[tokio::test]
    async fn openapi_document_is_public_and_lists_the_api_paths() {
        let app = build_router(test_state().await.with_api_token(Some("admin".to_string())));
        let (status, headers, body) = call_raw(app, "GET", "/openapi.json", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            header(&headers, "content-type"),
            crate::openapi::CONTENT_TYPE
        );
        let document: serde_json::Value =
            serde_json::from_slice(&body).expect("openapi document should parse");
        assert_eq!(document["openapi"], "3.1.0");
        let paths = document["paths"]
            .as_object()
            .expect("openapi paths should be an object");
        for path in [
            "/v1/spans",
            "/otlp/v1/traces",
            "/v1/traces/search",
            "/v1/spans/aggregate",
            "/v1/traces/{tenant_id}/{namespace}/{trace_id}",
            "/v1/tables/{tenant_id}/{namespace}",
            "/v1/evals",
        ] {
            assert!(paths.contains_key(path), "missing OpenAPI path {path}");
        }
        assert!(paths.contains_key("/v1/namespaces/{tenant_id}/{namespace}/schema"));
        assert!(paths.contains_key("/v1/tables/{tenant_id}/{namespace}/{table}/records"));
    }

    async fn scrape_metrics(app: axum::Router) -> (axum::http::HeaderMap, String) {
        let (status, headers, body) = call_raw(app, "GET", "/metrics", None).await;
        assert_eq!(status, StatusCode::OK);
        (
            headers,
            String::from_utf8(body).expect("metrics should be utf8"),
        )
    }

    fn metric_value(text: &str, series: &str) -> u64 {
        let prefix = format!("{series} ");
        text.lines()
            .find_map(|line| line.strip_prefix(&prefix)?.parse().ok())
            .unwrap_or_else(|| panic!("missing metric {series}\n{text}"))
    }

    #[tokio::test]
    async fn metrics_endpoint_serves_prometheus_text_and_is_public() {
        let state = test_state().await;
        state.db.hot_loaded().await.expect("hot store should load");
        let app = build_router(state.with_api_token(Some("admin".to_string())));

        let (headers, text) = scrape_metrics(app.clone()).await;
        assert_eq!(
            header(&headers, "content-type"),
            crate::metrics::PROMETHEUS_CONTENT_TYPE
        );
        for family in [
            "tracelake_requests_total",
            "tracelake_request_duration_ms_total",
            "tracelake_ingest_spans_written_total",
            "tracelake_compaction_passes_total",
            "tracelake_compaction_duration_ms_total",
            "tracelake_compaction_spans_total",
            "tracelake_compaction_segments_total",
        ] {
            assert!(
                text.contains(&format!("# HELP {family} ")),
                "missing HELP for {family}"
            );
            assert!(
                text.contains(&format!("# TYPE {family} counter")),
                "missing TYPE for {family}"
            );
        }
        assert_eq!(
            metric_value(&text, "tracelake_ingest_spans_written_total"),
            0
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"ingest\",outcome=\"ok\"}"
            ),
            0
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_compaction_passes_total{trigger=\"manual\",outcome=\"ok\"}"
            ),
            0
        );
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            let value = line.rsplit(' ').next().expect("metric line has a value");
            value.parse::<u64>().expect("metric value should be a u64");
        }

        let (status, _, _) = call_raw(app.clone(), "GET", "/metrics/", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _, _) = call_raw(app, "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn metrics_count_ingest_query_compaction_and_failures() {
        let app = build_router(test_state().await);

        let mut invalid = example_span("trace-1", "span-invalid", 0);
        invalid.tenant_id.clear();
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [invalid] })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let first = example_span("trace-1", "span-a", 1);
        let second = example_span("trace-1", "span-b", 2);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [first, second] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/trace-1",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            app.clone(),
            "GET",
            "/v1/traces/tenantid-1/default/missing",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({
                "tenant_id": "tenantid-1",
                "namespace": "default",
                "text_query": "("
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/traces/search",
            Some(json!({ "tenant_id": "tenantid-1", "namespace": "default" })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = call(app.clone(), "POST", "/v1/compact", None).await;
        assert_eq!(status, StatusCode::OK);

        let (_, text) = scrape_metrics(app).await;
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"ingest\",outcome=\"client_error\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"ingest\",outcome=\"ok\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(&text, "tracelake_ingest_spans_written_total"),
            2
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"trace_fetch\",outcome=\"ok\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"trace_fetch\",outcome=\"client_error\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"search\",outcome=\"client_error\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"search\",outcome=\"ok\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_requests_total{operation=\"compact\",outcome=\"ok\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_compaction_passes_total{trigger=\"manual\",outcome=\"ok\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_compaction_spans_total{trigger=\"manual\"}"
            ),
            2
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_compaction_segments_total{trigger=\"manual\"}"
            ),
            1
        );
    }

    #[tokio::test]
    async fn metrics_count_a_failed_background_compaction() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let writer = tracelake_ingest::TraceLakeDb::open(Arc::clone(&store), "hot")
            .await
            .expect("writer should open");
        writer
            .put_span(&example_span("trace-1", "span-a", 1))
            .await
            .expect("span should write");
        writer.flush().await.expect("writer should flush");
        drop(writer);
        let reader = tracelake_ingest::TraceLakeDb::open_read_only(Arc::clone(&store), "hot")
            .await
            .expect("reader should open");
        let state = AppState::new(reader, store, BASE_PATH);
        let app = build_router(state.clone());

        assert!(matches!(
            state.compact_once_background().await,
            Err(tracelake_compact::CompactError::ReadOnly)
        ));

        let (_, text) = scrape_metrics(app).await;
        assert_eq!(
            metric_value(
                &text,
                "tracelake_compaction_passes_total{trigger=\"background\",outcome=\"error\"}"
            ),
            1
        );
        assert_eq!(
            metric_value(
                &text,
                "tracelake_compaction_duration_ms_total{trigger=\"background\"}"
            ),
            0
        );
    }

    #[tokio::test]
    async fn metrics_series_stay_bounded_and_exclude_tenant_identifiers() {
        let app = build_router(test_state().await);
        let (_, before) = scrape_metrics(app.clone()).await;
        let before_series = before.lines().filter(|line| !line.starts_with('#')).count();

        let mut first = example_span("trace-alpha", "span-one", 1);
        first.tenant_id = "tenant-alpha".to_string();
        first.namespace = "ns-one".to_string();
        let mut second = example_span("trace-beta", "span-two", 2);
        second.tenant_id = "tenant-beta".to_string();
        second.namespace = "ns-two".to_string();
        let (status, _) = call(
            app.clone(),
            "POST",
            "/v1/spans",
            Some(json!({ "spans": [first, second] })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        for uri in [
            "/v1/traces/tenant-alpha/ns-one/trace-alpha",
            "/v1/traces/tenant-beta/ns-two/trace-beta",
        ] {
            let (status, _) = call(app.clone(), "GET", uri, None).await;
            assert_eq!(status, StatusCode::OK, "{uri}");
        }

        let (_, after) = scrape_metrics(app).await;
        let after_series = after.lines().filter(|line| !line.starts_with('#')).count();
        assert_eq!(after_series, before_series, "series cardinality changed");
        assert_eq!(
            metric_value(&after, "tracelake_ingest_spans_written_total"),
            2
        );
        for identifier in [
            "tenant-alpha",
            "tenant-beta",
            "ns-one",
            "ns-two",
            "trace-alpha",
            "trace-beta",
            "span-one",
            "span-two",
            "tenantid-1",
            "default",
        ] {
            assert!(
                !after.contains(identifier),
                "metrics leaked identifier {identifier}"
            );
        }
    }

    #[tokio::test]
    async fn health_reports_ready_after_the_hot_store_loads_and_bypasses_auth() {
        let state = test_state().await;
        state.db.hot_loaded().await.expect("hot store should load");
        let app = build_router(state.with_api_token(Some("admin".to_string())));

        let (status, headers, body) = call_raw(app.clone(), "GET", "/health", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(header(&headers, "content-type"), "application/json");
        let body: Value = serde_json::from_slice(&body).expect("health body is JSON");
        assert_eq!(body["status"], "ok");
        assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(body["read_only"], false);

        let (status, _, body) = call_raw(app.clone(), "GET", "/health/live", None).await;
        assert_eq!(status, StatusCode::OK);
        let body: Value = serde_json::from_slice(&body).expect("live body is JSON");
        assert_eq!(body["status"], "ok");

        let (status, _, _) = call_raw(app, "GET", "/v1/namespaces", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn aggregate_and_record_limits_are_capped() {
        let app = build_router(test_state().await);

        for uri in [
            "/v1/spans/aggregate",
            "/v1/tables/tenantid-1/default/findings/query",
            "/v1/tables/tenantid-1/default/findings/aggregate",
        ] {
            let (status, body) = call(
                app.clone(),
                "POST",
                uri,
                Some(json!({
                    "tenant_id": "tenantid-1",
                    "namespace": "default",
                    "metrics": ["count"],
                    "limit": 1001
                })),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert_eq!(body["error"], "limit must be at most 1000", "{uri}");
        }
    }

    #[tokio::test]
    async fn record_aggregate_rejects_a_filter_as_bad_request() {
        let app = build_router(test_state().await);
        let (status, body) = call(
            app.clone(),
            "PUT",
            "/v1/tables/tenantid-1/default/findings/schema",
            Some(json!({
                "version": 1,
                "table": "findings",
                "primary_key": "finding_id",
                "fields": [
                    {
                        "name": "finding_id",
                        "field_type": "string",
                        "required": true
                    }
                ]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, body) = call(
            app,
            "POST",
            "/v1/tables/tenantid-1/default/findings/aggregate",
            Some(json!({
                "metrics": ["count"],
                "filter": {
                    "predicate": {
                        "scope": "any",
                        "path": "attributes.user_id",
                        "op": "eq",
                        "value": "u1"
                    }
                }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|error| error.contains("path filters")),
            "{body}"
        );
    }
}
