//! Deterministic simulation tests for the compaction lifecycle state machine.
//!
//! The fast batch runs 256 seeds, each twice, with a seeded inline PRNG,
//! logical ticks, and faults injected only inside the documented fault model:
//! crash at transitions, retry/backoff, duplicate/replayed events, stale
//! manifest publishes, and hot-delete attempts before publish.
//!
//! Run the fast suite with `cargo test -p tracelake-compact --test lifecycle_dst`.
//! Run a single seed with `cargo run -p tracelake-compact --example lifecycle_sim
//! -- --seed 42 --ticks-max 160`, or a batch with `--seeds 256 --ticks-max 160`.

#[path = "common/lifecycle_sim.rs"]
mod lifecycle_sim;

use lifecycle_sim::{SimResult, run_checked, run_seed_twice};
use tracelake_compact::{Lifecycle, LifecycleError, LifecycleEvent, LifecyclePhase};

const BATCH_SEEDS: u64 = 256;
const TICKS_MAX: u32 = 160;
const REGRESSION_SEEDS: [u64; 12] = [
    0,
    1,
    2,
    3,
    7,
    42,
    0xdead_beef,
    0xcafe_babe,
    0x5eed,
    0xffff_ffff,
    0x0123_4567_89ab_cdef,
    u64::MAX,
];

#[derive(Default)]
struct Totals {
    records: u64,
    passes: u64,
    crashes: u64,
    retries: u64,
    duplicates: u64,
    stale: u64,
    early_deletes: u64,
    hot_delete_effects: u64,
}

impl Totals {
    fn add(&mut self, result: &SimResult) {
        self.records += u64::from(result.records);
        self.passes += u64::from(result.passes);
        self.crashes += u64::from(result.crashes);
        self.retries += u64::from(result.retries);
        self.duplicates += u64::from(result.duplicate_checks);
        self.stale += u64::from(result.stale_publish_checks);
        self.early_deletes += u64::from(result.early_delete_checks);
        self.hot_delete_effects += u64::from(result.hot_delete_effects);
        assert!(result.records > 0);
        assert!(result.passes > 0);
        assert!(result.hot_delete_effects > 0);
    }
}

#[test]
fn regression_seeds_are_safe_live_and_deterministic() {
    let mut totals = Totals::default();
    for seed in REGRESSION_SEEDS {
        let result = run_seed_twice(seed, TICKS_MAX);
        assert_eq!(result.seed, seed);
        assert_eq!(result.ticks_max, TICKS_MAX);
        assert!(
            result.final_phase.is_quiescent(),
            "seed={seed} ended in {:?}",
            result.final_phase
        );
        assert!(
            result.converged_tick <= TICKS_MAX,
            "seed={seed} converged at {}",
            result.converged_tick
        );
        totals.add(&result);
    }
    assert!(totals.crashes > 0, "regression seeds injected no crash");
    assert!(totals.retries > 0, "regression seeds retried no pass");
}

#[test]
fn batch_of_seeds_is_safe_live_and_deterministic() {
    let mut totals = Totals::default();
    for seed in 0..BATCH_SEEDS {
        let first = run_checked(seed, TICKS_MAX);
        let second = run_checked(seed, TICKS_MAX);
        assert_eq!(
            first.trace_hash, second.trace_hash,
            "seed={seed} produced different trace hashes"
        );
        assert_eq!(first, second, "seed={seed} produced different final states");
        assert_eq!(first.final_phase, second.final_phase);
        assert!(
            first.final_phase.is_quiescent(),
            "seed={seed} ended in {:?}",
            first.final_phase
        );
        totals.add(&first);
    }
    assert!(totals.crashes > 0, "batch injected no crash");
    assert!(totals.retries > 0, "batch retried no pass");
    assert!(totals.duplicates > 0, "batch replayed no event");
    assert!(totals.stale > 0, "batch published no stale manifest");
    assert!(
        totals.early_deletes > 0,
        "batch attempted no hot delete before publish"
    );
    assert!(totals.hot_delete_effects > 0, "batch deleted no hot keys");
    assert!(
        totals.passes >= BATCH_SEEDS,
        "each seed must complete at least one pass"
    );
}

#[test]
fn compactor_guard_uses_the_reexported_state_machine() {
    let mut lifecycle = Lifecycle::new();
    assert_eq!(
        lifecycle.apply(LifecycleEvent::SpanArrival),
        Ok(LifecyclePhase::Pending)
    );
    assert_eq!(
        lifecycle.apply(LifecycleEvent::PassStart),
        Ok(LifecyclePhase::Scan)
    );
    let before = lifecycle;
    let error = lifecycle
        .apply(LifecycleEvent::ManifestPublished)
        .expect_err("manifest cannot publish before a segment is staged");
    assert!(matches!(error, LifecycleError::IllegalTransition { .. }));
    assert_eq!(lifecycle, before);
    assert_eq!(
        lifecycle.apply(LifecycleEvent::SegmentStaged),
        Ok(LifecyclePhase::SegmentStaged)
    );
    assert_eq!(
        lifecycle.apply(LifecycleEvent::ManifestPublished),
        Ok(LifecyclePhase::ManifestPublished)
    );
    assert_eq!(
        lifecycle.apply(LifecycleEvent::HotDeleteBegin),
        Ok(LifecyclePhase::HotDeletePending)
    );
}
