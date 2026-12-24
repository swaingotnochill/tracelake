use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Default longest a single read request may run.
pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Default number of concurrent read requests allowed per tenant.
pub const DEFAULT_TENANT_CONCURRENCY: usize = 16;

/// Default total number of read or write requests admitted process-wide.
pub const DEFAULT_MAX_CONCURRENT_TOTAL: usize = 256;

/// Upper bound on tenant entries a limiter keeps. Live entries are never
/// cleared; only idle entries may be evicted to admit a new tenant.
const MAX_TRACKED_TENANTS_PER_LIMITER: usize = 4096;
const _: () = assert!(MAX_TRACKED_TENANTS_PER_LIMITER > 0);

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub query_timeout: Duration,
    pub max_concurrent_per_tenant: usize,
    /// Read requests per second per tenant; zero disables the rate cap.
    pub max_reads_per_second: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            query_timeout: DEFAULT_QUERY_TIMEOUT,
            max_concurrent_per_tenant: DEFAULT_TENANT_CONCURRENCY,
            max_reads_per_second: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitError {
    /// The request exceeded the query timeout.
    Timeout,
    /// The tenant already has the maximum number of reads in flight.
    Busy,
    /// The tenant exceeded its read rate.
    RateLimited,
}

#[derive(Debug, Clone, Copy)]
struct RateBucket {
    tokens: f64,
    last: Instant,
}

struct TenantSemaphore {
    semaphore: Arc<Semaphore>,
    last_used: Instant,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Evicts the least-recently-used full token bucket, if one exists. Buckets
/// still carrying rate debt stay live and keep their debt.
fn evict_full_bucket(
    entries: &mut HashMap<String, RateBucket>,
    refill_per_second: f64,
    capacity: f64,
    now: Instant,
) -> bool {
    let candidate = entries
        .iter()
        .filter(|(_, bucket)| {
            let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
            bucket.tokens + elapsed * refill_per_second >= capacity
        })
        .min_by_key(|(_, bucket)| bucket.last)
        .map(|(tenant, _)| tenant.clone());
    candidate.is_some_and(|tenant| entries.remove(&tenant).is_some())
}

/// Per-tenant concurrency and a timeout applied to read requests. One process
/// owns its own limits; a second process has its own caps.
pub struct TenantLimiter {
    limits: Limits,
    max_concurrent_total: usize,
    total: Arc<Semaphore>,
    tenants: Mutex<HashMap<String, TenantSemaphore>>,
    rates: Mutex<HashMap<String, RateBucket>>,
}

impl TenantLimiter {
    pub fn new(limits: Limits) -> Self {
        Self::with_max_concurrent_total(limits, DEFAULT_MAX_CONCURRENT_TOTAL)
    }

    /// Builds a limiter with an explicit process-wide admission cap.
    pub fn with_max_concurrent_total(limits: Limits, max_concurrent_total: usize) -> Self {
        assert!(limits.max_reads_per_second == 0 || f64::from(limits.max_reads_per_second) >= 1.0);
        assert!(max_concurrent_total > 0);
        Self {
            limits,
            max_concurrent_total,
            total: Arc::new(Semaphore::new(max_concurrent_total)),
            tenants: Mutex::new(HashMap::new()),
            rates: Mutex::new(HashMap::new()),
        }
    }

    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// Consumes one write token for a tenant. Read and write budgets share the
    /// same per-tenant bucket.
    pub fn check_rate(&self, tenant: &str) -> Result<(), LimitError> {
        self.take_token(tenant, Instant::now())
    }

    /// Runs one read request under process-wide and per-tenant concurrency
    /// caps and the query timeout. Permits are released when this returns.
    pub async fn run<F: Future>(&self, tenant: &str, future: F) -> Result<F::Output, LimitError> {
        let _global = self.acquire_global()?;
        self.take_token(tenant, Instant::now())?;
        let _permit = self.acquire_tenant(tenant)?;
        self.run_with_timeout(future).await
    }

    /// Runs one batch write under the same bounded admission. The caller
    /// supplies sorted, deduplicated tenants so each tenant is acquired once.
    pub async fn run_write<F: Future>(
        &self,
        tenants: &[&str],
        future: F,
    ) -> Result<F::Output, LimitError> {
        let _global = self.acquire_global()?;
        let mut permits = Vec::with_capacity(tenants.len());
        for tenant in tenants {
            self.take_token(tenant, Instant::now())?;
            permits.push(self.acquire_tenant(tenant)?);
        }
        let result = self.run_with_timeout(future).await;
        drop(permits);
        result
    }

    async fn run_with_timeout<F: Future>(&self, future: F) -> Result<F::Output, LimitError> {
        tokio::time::timeout(self.limits.query_timeout, future)
            .await
            .map_err(|_| LimitError::Timeout)
    }

    fn acquire_global(&self) -> Result<OwnedSemaphorePermit, LimitError> {
        let permit = Arc::clone(&self.total)
            .try_acquire_owned()
            .map_err(|_| LimitError::Busy)?;
        assert!(self.total.available_permits() < self.max_concurrent_total);
        Ok(permit)
    }

    fn acquire_tenant(&self, tenant: &str) -> Result<OwnedSemaphorePermit, LimitError> {
        let semaphore = self.semaphore(tenant)?;
        Arc::clone(&semaphore)
            .try_acquire_owned()
            .map_err(|_| LimitError::Busy)
    }

    fn take_token(&self, tenant: &str, now: Instant) -> Result<(), LimitError> {
        self.take_token_with_cap(tenant, now, MAX_TRACKED_TENANTS_PER_LIMITER)
    }

    fn take_token_with_cap(
        &self,
        tenant: &str,
        now: Instant,
        tenant_cap: usize,
    ) -> Result<(), LimitError> {
        assert!(tenant_cap > 0);
        let rate = f64::from(self.limits.max_reads_per_second);
        if rate == 0.0 {
            return Ok(());
        }
        let mut rates = lock(&self.rates);
        if !rates.contains_key(tenant)
            && rates.len() >= tenant_cap
            && !evict_full_bucket(&mut rates, rate, rate, now)
        {
            return Err(LimitError::Busy);
        }
        let bucket = rates.entry(tenant.to_string()).or_insert(RateBucket {
            tokens: rate,
            last: now,
        });
        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * rate).min(rate);
        bucket.last = now;
        if bucket.tokens < 1.0 {
            return Err(LimitError::RateLimited);
        }
        bucket.tokens -= 1.0;
        Ok(())
    }

    fn semaphore(&self, tenant: &str) -> Result<Arc<Semaphore>, LimitError> {
        self.semaphore_with_cap(tenant, MAX_TRACKED_TENANTS_PER_LIMITER)
    }

    fn semaphore_with_cap(
        &self,
        tenant: &str,
        tenant_cap: usize,
    ) -> Result<Arc<Semaphore>, LimitError> {
        assert!(tenant_cap > 0);
        let now = Instant::now();
        let mut tenants = lock(&self.tenants);
        if let Some(entry) = tenants.get_mut(tenant) {
            entry.last_used = now;
            return Ok(Arc::clone(&entry.semaphore));
        }
        if tenants.len() >= tenant_cap && !self.evict_idle_semaphore(&mut tenants) {
            return Err(LimitError::Busy);
        }
        let semaphore = Arc::new(Semaphore::new(self.limits.max_concurrent_per_tenant));
        tenants.insert(
            tenant.to_string(),
            TenantSemaphore {
                semaphore: Arc::clone(&semaphore),
                last_used: now,
            },
        );
        Ok(semaphore)
    }

    fn evict_idle_semaphore(&self, tenants: &mut HashMap<String, TenantSemaphore>) -> bool {
        let candidate = tenants
            .iter()
            .filter(|(_, entry)| {
                entry.semaphore.available_permits() == self.limits.max_concurrent_per_tenant
                    && Arc::strong_count(&entry.semaphore) == 1
            })
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(tenant, _)| tenant.clone());
        candidate.is_some_and(|tenant| tenants.remove(&tenant).is_some())
    }
}

/// Per-tenant token buckets of spans, for OTLP writes. A bucket holds up to
/// `burst` spans and refills at `spans_per_second`. A request is admitted
/// when its tenant's bucket holds its spans, or is full when the request is
/// larger than the burst; its spans are then taken, which can leave the
/// bucket in debt, so the long-run rate holds for any request size.
pub struct SpanRateLimiter {
    spans_per_second: f64,
    burst: f64,
    buckets: Mutex<HashMap<String, RateBucket>>,
}

impl SpanRateLimiter {
    /// A limiter of `spans_per_second` per tenant, 0 for no limit, with a
    /// bucket of `burst` spans, 0 for one second's worth.
    pub fn new(spans_per_second: u32, burst: u32) -> Self {
        let burst = if burst == 0 { spans_per_second } else { burst };
        assert!(spans_per_second == 0 || burst > 0);
        assert!(f64::from(spans_per_second).is_finite());
        assert!(spans_per_second == 0 || f64::from(spans_per_second) >= 1.0);
        Self {
            spans_per_second: f64::from(spans_per_second),
            burst: f64::from(burst),
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Takes each tenant's spans, for all the tenants or for none. When one
    /// is over its rate, returns how long until it would be admitted.
    pub fn take(&self, spans_by_tenant: &[(&str, usize)]) -> Result<(), Duration> {
        self.take_at(spans_by_tenant, Instant::now())
    }

    fn take_at(&self, spans_by_tenant: &[(&str, usize)], now: Instant) -> Result<(), Duration> {
        self.take_at_with_cap(spans_by_tenant, now, MAX_TRACKED_TENANTS_PER_LIMITER)
    }

    fn take_at_with_cap(
        &self,
        spans_by_tenant: &[(&str, usize)],
        now: Instant,
        tenant_cap: usize,
    ) -> Result<(), Duration> {
        assert!(tenant_cap > 0);
        if self.spans_per_second <= 0.0 {
            assert_eq!(self.spans_per_second, 0.0);
            return Ok(());
        }
        assert!(self.spans_per_second >= 1.0);
        assert!(self.burst > 0.0);
        let mut buckets = lock(&self.buckets);
        let mut new_tenants = Vec::new();
        for (tenant, _) in spans_by_tenant {
            if !buckets.contains_key(*tenant) && !new_tenants.contains(tenant) {
                new_tenants.push(*tenant);
            }
        }
        while buckets.len().saturating_add(new_tenants.len()) > tenant_cap {
            if !evict_full_bucket(&mut buckets, self.spans_per_second, self.burst, now) {
                return Err(Duration::from_secs(1));
            }
        }
        let mut wait_seconds: f64 = 0.0;
        for (tenant, spans) in spans_by_tenant {
            let bucket = self.refilled(&mut buckets, tenant, now);
            let needed = (*spans as f64).min(self.burst);
            if bucket.tokens < needed {
                wait_seconds = wait_seconds.max((needed - bucket.tokens) / self.spans_per_second);
            }
        }
        assert!(wait_seconds >= 0.0);
        assert!(wait_seconds.is_finite());
        if wait_seconds > 0.0 {
            assert!(wait_seconds > 0.0);
            return Err(Duration::from_secs_f64(wait_seconds));
        }
        for (tenant, spans) in spans_by_tenant {
            if let Some(bucket) = buckets.get_mut(*tenant) {
                bucket.tokens -= *spans as f64;
                assert!(bucket.tokens <= self.burst);
            }
        }
        assert!(buckets.len() <= tenant_cap);
        Ok(())
    }

    /// A tenant's bucket, refilled up to the burst for the time since its
    /// last use. A new bucket starts full.
    fn refilled<'a>(
        &self,
        buckets: &'a mut HashMap<String, RateBucket>,
        tenant: &str,
        now: Instant,
    ) -> &'a mut RateBucket {
        let bucket = buckets.entry(tenant.to_string()).or_insert(RateBucket {
            tokens: self.burst,
            last: now,
        });
        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        assert!(elapsed >= 0.0);
        assert!(bucket.tokens <= self.burst);
        bucket.tokens = (bucket.tokens + elapsed * self.spans_per_second).min(self.burst);
        bucket.last = now;
        assert!(bucket.tokens <= self.burst);
        assert!(bucket.last == now);
        bucket
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    fn limiter(timeout: Duration, permits: usize) -> Arc<TenantLimiter> {
        Arc::new(TenantLimiter::new(Limits {
            query_timeout: timeout,
            max_concurrent_per_tenant: permits,
            max_reads_per_second: 0,
        }))
    }

    #[tokio::test]
    async fn the_rate_cap_rejects_only_the_over_budget_tenant() {
        let limiter = Arc::new(TenantLimiter::new(Limits {
            query_timeout: Duration::from_secs(1),
            max_concurrent_per_tenant: 4,
            max_reads_per_second: 1,
        }));

        assert_eq!(limiter.run("tenant-a", async { 1 }).await, Ok(1));
        assert_eq!(
            limiter.run("tenant-a", async { 1 }).await,
            Err(LimitError::RateLimited)
        );
        assert_eq!(limiter.run("tenant-b", async { 2 }).await, Ok(2));
    }

    #[tokio::test]
    async fn a_fast_request_succeeds() {
        let limiter = limiter(Duration::from_secs(1), 1);

        let result = limiter.run("tenant-a", async { 7 }).await;

        assert_eq!(result, Ok(7));
    }

    #[tokio::test]
    async fn a_slow_request_times_out() {
        let limiter = limiter(Duration::from_millis(5), 1);

        let result = limiter
            .run("tenant-a", async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                1
            })
            .await;

        assert_eq!(result, Err(LimitError::Timeout));
    }

    #[tokio::test]
    async fn the_cap_rejects_the_next_request_until_one_finishes() {
        let limiter = limiter(Duration::from_secs(5), 1);
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();

        let held = tokio::spawn({
            let limiter = Arc::clone(&limiter);
            async move {
                limiter
                    .run("tenant-a", async {
                        started_tx.send(()).ok();
                        release_rx.await.ok();
                        1
                    })
                    .await
            }
        });

        started_rx.await.expect("first request started");

        let rejected = limiter.run("tenant-a", async { 2 }).await;
        assert_eq!(rejected, Err(LimitError::Busy));

        let other_tenant = limiter.run("tenant-b", async { 3 }).await;
        assert_eq!(other_tenant, Ok(3), "caps are per tenant");

        release_tx.send(()).ok();
        assert_eq!(held.await.expect("held request joins"), Ok(1));

        let accepted = limiter.run("tenant-a", async { 4 }).await;
        assert_eq!(accepted, Ok(4), "the permit is released");
    }

    #[tokio::test]
    async fn a_zero_cap_rejects_every_request() {
        let limiter = limiter(Duration::from_secs(1), 0);

        let result = limiter.run("tenant-a", async { 1 }).await;

        assert_eq!(result, Err(LimitError::Busy));
    }

    #[test]
    fn a_span_rate_of_zero_admits_everything() {
        let limiter = SpanRateLimiter::new(0, 0);

        assert_eq!(limiter.take(&[("tenant-a", 1_000_000)]), Ok(()));
    }

    #[test]
    fn the_span_bucket_admits_the_burst_then_waits_for_the_refill() {
        let limiter = SpanRateLimiter::new(100, 200);
        let start = Instant::now();

        assert_eq!(limiter.take_at(&[("tenant-a", 150)], start), Ok(()));
        let refused = limiter.take_at(&[("tenant-a", 100)], start);
        assert_eq!(
            refused,
            Err(Duration::from_millis(500)),
            "50 held, 100 needed"
        );

        let later = start + Duration::from_millis(500);
        assert_eq!(limiter.take_at(&[("tenant-a", 100)], later), Ok(()));
    }

    #[test]
    fn a_request_larger_than_the_burst_needs_a_full_bucket_and_leaves_a_debt() {
        let limiter = SpanRateLimiter::new(100, 0);
        let start = Instant::now();

        assert_eq!(limiter.take_at(&[("tenant-a", 300)], start), Ok(()));
        // 100 - 300 = -200 tokens: three seconds until the bucket is full again.
        assert_eq!(
            limiter.take_at(&[("tenant-a", 300)], start),
            Err(Duration::from_secs(3))
        );
        let later = start + Duration::from_secs(3);
        assert_eq!(limiter.take_at(&[("tenant-a", 300)], later), Ok(()));
    }

    #[test]
    fn a_refused_request_takes_nothing_from_any_tenant() {
        let limiter = SpanRateLimiter::new(10, 10);
        let start = Instant::now();

        assert_eq!(limiter.take_at(&[("tenant-b", 10)], start), Ok(()));
        assert!(
            limiter
                .take_at(&[("tenant-a", 10), ("tenant-b", 1)], start)
                .is_err()
        );
        assert_eq!(
            limiter.take_at(&[("tenant-a", 10)], start),
            Ok(()),
            "a kept its spans"
        );
    }

    #[test]
    fn live_rate_debt_is_never_cleared_to_admit_a_new_tenant() {
        let limiter = TenantLimiter::with_max_concurrent_total(
            Limits {
                query_timeout: Duration::from_secs(1),
                max_concurrent_per_tenant: 4,
                max_reads_per_second: 1,
            },
            4,
        );
        let start = Instant::now();
        assert_eq!(limiter.take_token_with_cap("debt", start, 1), Ok(()));
        assert_eq!(
            limiter.take_token_with_cap("other", start, 1),
            Err(LimitError::Busy)
        );
        assert_eq!(
            limiter.take_token_with_cap("debt", start, 1),
            Err(LimitError::RateLimited),
            "the full map did not reset the original tenant's debt"
        );
        assert_eq!(
            limiter.take_token_with_cap("other", start + Duration::from_secs(1), 1),
            Ok(()),
            "a fully refilled idle bucket can be evicted"
        );
    }

    #[tokio::test]
    async fn semaphore_eviction_does_not_reset_live_permits() {
        let limiter = limiter(Duration::from_secs(1), 1);
        let first = limiter.semaphore_with_cap("first", 1).expect("first entry");
        let permit = Arc::clone(&first).try_acquire_owned().expect("permit");
        assert_eq!(
            limiter.semaphore_with_cap("second", 1).err(),
            Some(LimitError::Busy)
        );
        assert_eq!(first.available_permits(), 0, "the live permit is unchanged");
        drop((permit, first));
        limiter
            .semaphore_with_cap("second", 1)
            .expect("an idle semaphore can be evicted");
    }

    #[tokio::test]
    async fn process_wide_admission_cap_rejects_before_another_tenant_runs() {
        let limiter = Arc::new(TenantLimiter::with_max_concurrent_total(
            Limits {
                query_timeout: Duration::from_secs(5),
                max_concurrent_per_tenant: 4,
                max_reads_per_second: 0,
            },
            1,
        ));
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let held = tokio::spawn({
            let limiter = Arc::clone(&limiter);
            async move {
                limiter
                    .run("first", async {
                        started_tx.send(()).ok();
                        release_rx.await.ok();
                    })
                    .await
            }
        });
        started_rx.await.expect("first request starts");
        assert_eq!(
            limiter.run("second", async {}).await,
            Err(LimitError::Busy),
            "the cap is process-wide, not just per tenant"
        );
        release_tx.send(()).ok();
        held.await
            .expect("held request joins")
            .expect("request runs");
    }

    #[test]
    fn span_eviction_preserves_live_debt() {
        let limiter = SpanRateLimiter::new(100, 100);
        let start = Instant::now();
        assert_eq!(limiter.take_at_with_cap(&[("debt", 300)], start, 1), Ok(()));
        assert_eq!(
            limiter.take_at_with_cap(&[("other", 1)], start, 1),
            Err(Duration::from_secs(1))
        );
        assert_eq!(
            limiter.take_at_with_cap(&[("debt", 300)], start, 1),
            Err(Duration::from_secs(3)),
            "eviction pressure cannot erase span debt"
        );
    }

    #[test]
    fn default_limits_are_not_unbounded() {
        let limits = Limits::default();

        assert_eq!(limits.query_timeout, Duration::from_secs(30));
        assert_eq!(limits.max_concurrent_per_tenant, 16);
    }
}
