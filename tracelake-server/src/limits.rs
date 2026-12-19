use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// Default longest a single read request may run.
pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Default number of concurrent read requests allowed per tenant.
pub const DEFAULT_TENANT_CONCURRENCY: usize = 16;

/// Upper bound on tenant entries a limiter keeps before clearing its map.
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

/// Clears a tenant map before a new tenant would push it past `limit`.
fn clear_entries_if_full<V>(entries: &mut HashMap<String, V>, limit: usize, has_new_tenant: bool) {
    assert!(limit > 0);
    let before = entries.len();
    if has_new_tenant && before >= limit {
        entries.clear();
        assert!(entries.is_empty());
    }
    if has_new_tenant {
        assert!(entries.len() < limit);
    } else {
        assert_eq!(entries.len(), before);
    }
}

/// Per-tenant concurrency and a timeout applied to read requests. One process
/// owns its own limits; a second process has its own caps.
pub struct TenantLimiter {
    limits: Limits,
    tenants: Mutex<HashMap<String, Arc<Semaphore>>>,
    rates: Mutex<HashMap<String, RateBucket>>,
}

impl TenantLimiter {
    pub fn new(limits: Limits) -> Self {
        assert!(limits.max_reads_per_second == 0 || f64::from(limits.max_reads_per_second) >= 1.0);
        Self {
            limits,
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
        if self.take_token(tenant) {
            Ok(())
        } else {
            Err(LimitError::RateLimited)
        }
    }

    /// Runs one read request under the tenant's concurrency cap and the query
    /// timeout. The permit is released when this returns.
    pub async fn run<F: Future>(&self, tenant: &str, future: F) -> Result<F::Output, LimitError> {
        if !self.take_token(tenant) {
            return Err(LimitError::RateLimited);
        }
        let semaphore = self.semaphore(tenant);
        let permit = Arc::clone(&semaphore)
            .try_acquire_owned()
            .map_err(|_| LimitError::Busy)?;
        assert!(self.limits.max_concurrent_per_tenant > 0);
        assert!(semaphore.available_permits() <= self.limits.max_concurrent_per_tenant);

        let result = tokio::time::timeout(self.limits.query_timeout, future).await;
        drop(permit);
        assert!(semaphore.available_permits() <= self.limits.max_concurrent_per_tenant);

        result.map_err(|_| LimitError::Timeout)
    }

    fn take_token(&self, tenant: &str) -> bool {
        let rate = f64::from(self.limits.max_reads_per_second);
        if rate <= 0.0 {
            return true;
        }

        assert!(rate > 0.0);
        let now = Instant::now();
        let mut rates = match self.rates.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let has_new_tenant = !rates.contains_key(tenant);
        clear_entries_if_full(&mut rates, MAX_TRACKED_TENANTS_PER_LIMITER, has_new_tenant);
        let accepted = {
            let bucket = rates.entry(tenant.to_string()).or_insert(RateBucket {
                tokens: rate,
                last: now,
            });
            let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
            assert!(elapsed >= 0.0);
            bucket.tokens = (bucket.tokens + elapsed * rate).min(rate);
            bucket.last = now;
            assert!(bucket.tokens >= 0.0);
            assert!(bucket.tokens <= rate);

            if bucket.tokens >= 1.0 {
                bucket.tokens -= 1.0;
                assert!(bucket.tokens >= 0.0);
                true
            } else {
                assert!(bucket.tokens < 1.0);
                false
            }
        };
        assert!(rates.len() <= MAX_TRACKED_TENANTS_PER_LIMITER);
        accepted
    }

    fn semaphore(&self, tenant: &str) -> Arc<Semaphore> {
        let mut tenants = match self.tenants.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        let has_new_tenant = !tenants.contains_key(tenant);
        clear_entries_if_full(
            &mut tenants,
            MAX_TRACKED_TENANTS_PER_LIMITER,
            has_new_tenant,
        );
        let semaphore = tenants
            .entry(tenant.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(self.limits.max_concurrent_per_tenant)))
            .clone();
        assert!(tenants.len() <= MAX_TRACKED_TENANTS_PER_LIMITER);
        assert!(tenants.contains_key(tenant));
        assert!(Arc::strong_count(&semaphore) >= 1);
        semaphore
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
        if self.spans_per_second <= 0.0 {
            assert_eq!(self.spans_per_second, 0.0);
            return Ok(());
        }
        assert!(self.spans_per_second >= 1.0);
        assert!(self.burst > 0.0);
        let mut buckets = match self.buckets.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let has_new_tenant = spans_by_tenant
            .iter()
            .any(|(tenant, _)| !buckets.contains_key(*tenant));
        clear_entries_if_full(
            &mut buckets,
            MAX_TRACKED_TENANTS_PER_LIMITER,
            has_new_tenant,
        );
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
        if buckets.len() > MAX_TRACKED_TENANTS_PER_LIMITER {
            buckets.clear();
            assert!(buckets.is_empty());
        }
        assert!(buckets.len() <= MAX_TRACKED_TENANTS_PER_LIMITER);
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
    fn tenant_maps_clear_when_a_new_tenant_exceeds_the_cap() {
        let mut entries = HashMap::new();
        entries.insert("a".to_string(), 1u8);
        entries.insert("b".to_string(), 2u8);

        clear_entries_if_full(&mut entries, 2, false);
        assert_eq!(entries.len(), 2);

        clear_entries_if_full(&mut entries, 2, true);
        assert!(entries.is_empty());
        assert!(entries.len() < 2);
    }

    #[test]
    fn default_limits_are_not_unbounded() {
        let limits = Limits::default();

        assert_eq!(limits.query_timeout, Duration::from_secs(30));
        assert_eq!(limits.max_concurrent_per_tenant, 16);
    }
}
