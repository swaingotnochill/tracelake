//! Explicit state machine for the compaction lifecycle of one namespace pass.
//!
//! # Design note
//!
//! **Problem.** A compaction pass moves hot spans through staging segment
//! files, publishing a manifest, deleting hot keys, clearing the pending
//! deletion mark, and rewriting segments. The order is a safety contract: a
//! hot key must never be deleted before the manifest that names its segment
//! is published, and a segment must never be exposed before that publish.
//! This module models those phases and events in domain terms so the order
//! is checked by one deterministic transition function instead of scattered
//! control flow. It is single-threaded, pure, bounded, and has no clock,
//! randomness, I/O, or global state.
//!
//! **Limits table.**
//!
//! | Resource | Bound | Unit |
//! |---|---|---|
//! | Phases | 10 | phases |
//! | Events | 11 | events |
//! | Transitions per lifecycle | 4 096 | events |
//! | Pending spans tracked | 1 000 000 | spans |
//! | Retries per lifecycle | 64 | retries |
//! | Queues | 0 | unbounded queues |
//! | Recursion | 0 | frames |
//!
//! **Fault model.** The machine handles these failures explicitly:
//!
//! * Crash at any transition: `Crash` moves an active phase to `Failed` and
//!   records the durable resume point (`Scan`, `HotDeletePending`, or
//!   `RewritePending`). `Retry` resumes there after backoff.
//! * Operating failure: `Fail` follows the same route as `Crash`.
//! * Duplicate/replayed event: idempotent events (pass start in `Scan`,
//!   repeated span arrival in `Pending`, repeated staging/publish/hot-delete
//!   begin/hot-delete/rewrite/complete in their own phase) are accepted as
//!   self-loops; a stale replay in another phase is rejected with
//!   [`LifecycleError::IllegalTransition`] and leaves the state unchanged.
//! * Hot-delete before publish: `HotKeysDeleted` is illegal before the
//!   `ManifestPublished` phase and never mutates state.
//! * Stale manifest publish: the state machine exposes the generation-free
//!   phase ordering; manifest fencing belongs to the object store and is
//!   exercised by the deterministic simulator beside it.
//!
//! **Napkin math.** One transition is a match plus a handful of integer
//! compares: under 20 ns and under 64 bytes of memory, no heap allocation,
//! and no I/O. A real compaction pass performs about eight transitions, so
//! the lifecycle guard costs under 200 ns per namespace pass. At 100 000
//! namespace passes per second that is about 2% of one CPU core.
//!
//! **Interfaces.** The only non-deterministic inputs (wall clock, network,
//! disk, randomness) live outside this module. The caller feeds [`Event`]
//! values to [`Lifecycle::apply`] or the pure [`next_state`] function and
//! receives the next [`Phase`] or a [`LifecycleError`]. The object store's
//! generation fence is a separate boundary; this machine checks that the
//! phase order never asks it to delete or expose data too early.
//!
//! **Control plane vs data plane.** The state machine is control plane: one
//! transition per real phase boundary, outside the span data loop.

use thiserror::Error;

/// Maximum number of phases in the lifecycle.
pub const MAX_PHASES: u32 = 10;
/// Maximum number of events in the lifecycle alphabet.
pub const MAX_EVENTS: u32 = 11;
/// Maximum transitions one lifecycle may record.
pub const MAX_TRANSITIONS: u32 = 4_096;
/// Maximum pending hot spans one lifecycle tracks.
pub const MAX_PENDING_SPANS: u32 = 1_000_000;
/// Maximum retry attempts one lifecycle may record before giving up.
pub const MAX_RETRIES: u32 = 64;

/// One phase of the compaction pass lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Phase {
    /// No work is waiting and no pass is running.
    Idle,
    /// Hot spans arrived and wait for a pass to start scanning.
    Pending,
    /// The pass scans hot spans and tombstones.
    Scan,
    /// Segment files are staged but no manifest names them yet.
    SegmentStaged,
    /// The manifest was published and the segment is visible to readers.
    ManifestPublished,
    /// The published manifest lists a pending hot-key deletion.
    HotDeletePending,
    /// The hot keys and hot tombstones were deleted.
    HotDeleted,
    /// Segments that still list deleted traces are being rewritten.
    RewritePending,
    /// The pass finished and nothing is waiting.
    Clean,
    /// The pass failed or crashed and waits for backoff then retry.
    Failed,
}

impl Phase {
    /// Every phase in declaration order, for exhaustive checks.
    pub const ALL: [Phase; MAX_PHASES as usize] = [
        Phase::Idle,
        Phase::Pending,
        Phase::Scan,
        Phase::SegmentStaged,
        Phase::ManifestPublished,
        Phase::HotDeletePending,
        Phase::HotDeleted,
        Phase::RewritePending,
        Phase::Clean,
        Phase::Failed,
    ];

    /// Stable small code for deterministic tracing and hashing.
    pub const fn code(self) -> u8 {
        match self {
            Phase::Idle => 0,
            Phase::Pending => 1,
            Phase::Scan => 2,
            Phase::SegmentStaged => 3,
            Phase::ManifestPublished => 4,
            Phase::HotDeletePending => 5,
            Phase::HotDeleted => 6,
            Phase::RewritePending => 7,
            Phase::Clean => 8,
            Phase::Failed => 9,
        }
    }

    /// Human-readable phase name.
    pub const fn name(self) -> &'static str {
        match self {
            Phase::Idle => "idle",
            Phase::Pending => "pending",
            Phase::Scan => "scan",
            Phase::SegmentStaged => "segment_staged",
            Phase::ManifestPublished => "manifest_published",
            Phase::HotDeletePending => "hot_delete_pending",
            Phase::HotDeleted => "hot_deleted",
            Phase::RewritePending => "rewrite_pending",
            Phase::Clean => "clean",
            Phase::Failed => "failed",
        }
    }

    /// Whether this phase is part of an in-flight pass that a crash can
    /// resume.
    pub const fn is_active(self) -> bool {
        matches!(
            self,
            Phase::Pending
                | Phase::Scan
                | Phase::SegmentStaged
                | Phase::ManifestPublished
                | Phase::HotDeletePending
                | Phase::HotDeleted
                | Phase::RewritePending
        )
    }

    /// Whether this phase is a convergence point (nothing in flight).
    pub const fn is_quiescent(self) -> bool {
        matches!(self, Phase::Idle | Phase::Clean)
    }
}

/// One event that can happen to a namespace compaction pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Event {
    /// A hot span (or trace) arrived and needs compaction.
    SpanArrival,
    /// A pass starts scanning.
    PassStart,
    /// All files of a segment are staged, not yet named by a manifest.
    SegmentStaged,
    /// The manifest naming the staged segment is published.
    ManifestPublished,
    /// The pass starts deleting the hot keys of the published segment.
    HotDeleteBegin,
    /// The hot keys and hot tombstones are deleted.
    HotKeysDeleted,
    /// The manifest's pending deletion mark is cleared and rewrite starts.
    TombstoneRewrite,
    /// The pass finishes its current work.
    Complete,
    /// The process crashed at this transition boundary.
    Crash,
    /// An operating error aborted the pass.
    Fail,
    /// A failed pass retries after backoff.
    Retry,
}

impl Event {
    /// Every event in declaration order, for exhaustive checks.
    pub const ALL: [Event; MAX_EVENTS as usize] = [
        Event::SpanArrival,
        Event::PassStart,
        Event::SegmentStaged,
        Event::ManifestPublished,
        Event::HotDeleteBegin,
        Event::HotKeysDeleted,
        Event::TombstoneRewrite,
        Event::Complete,
        Event::Crash,
        Event::Fail,
        Event::Retry,
    ];

    /// Stable small code for deterministic tracing and hashing.
    pub const fn code(self) -> u8 {
        match self {
            Event::SpanArrival => 0,
            Event::PassStart => 1,
            Event::SegmentStaged => 2,
            Event::ManifestPublished => 3,
            Event::HotDeleteBegin => 4,
            Event::HotKeysDeleted => 5,
            Event::TombstoneRewrite => 6,
            Event::Complete => 7,
            Event::Crash => 8,
            Event::Fail => 9,
            Event::Retry => 10,
        }
    }

    /// Human-readable event name.
    pub const fn name(self) -> &'static str {
        match self {
            Event::SpanArrival => "span_arrival",
            Event::PassStart => "pass_start",
            Event::SegmentStaged => "segment_staged",
            Event::ManifestPublished => "manifest_published",
            Event::HotDeleteBegin => "hot_delete_begin",
            Event::HotKeysDeleted => "hot_keys_deleted",
            Event::TombstoneRewrite => "tombstone_rewrite",
            Event::Complete => "complete",
            Event::Crash => "crash",
            Event::Fail => "fail",
            Event::Retry => "retry",
        }
    }
}

/// Durable resume point recorded when a pass fails or a process crashes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ResumePoint {
    Idle,
    Scan,
    HotDeletePending,
    RewritePending,
}

impl ResumePoint {
    fn phase(self) -> Phase {
        let phase = match self {
            ResumePoint::Idle => Phase::Idle,
            ResumePoint::Scan => Phase::Scan,
            ResumePoint::HotDeletePending => Phase::HotDeletePending,
            ResumePoint::RewritePending => Phase::RewritePending,
        };
        assert!(phase != Phase::Failed, "a resume point is never failed");
        assert!(
            phase != Phase::Pending,
            "a resume point never waits on new mail"
        );
        phase
    }
}

fn resume_point(phase: Phase) -> ResumePoint {
    assert!(
        phase != Phase::Failed,
        "cannot compute a resume point for failed"
    );
    let point = match phase {
        Phase::Idle | Phase::Clean => ResumePoint::Idle,
        Phase::Pending | Phase::Scan | Phase::SegmentStaged => ResumePoint::Scan,
        Phase::ManifestPublished | Phase::HotDeletePending | Phase::HotDeleted => {
            ResumePoint::HotDeletePending
        }
        Phase::RewritePending => ResumePoint::RewritePending,
        Phase::Failed => {
            assert!(phase != Phase::Failed, "unreachable failed resume point");
            ResumePoint::Idle
        }
    };
    assert!(point.phase() != Phase::Failed);
    point
}

/// An illegal transition or a bound reached by the lifecycle state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum LifecycleError {
    /// The event is not allowed in the current phase.
    #[error("illegal transition: {event:?} from phase {phase:?}")]
    IllegalTransition {
        /// Current phase before the rejected event.
        phase: Phase,
        /// Rejected event.
        event: Event,
    },
    /// The phase cannot complete while acknowledged spans are pending.
    #[error("cannot complete {phase:?} with {pending_spans} pending spans")]
    PendingWork {
        /// Phase that refused to complete.
        phase: Phase,
        /// Pending span count that still needs compaction.
        pending_spans: u32,
    },
    /// The pending span queue reached its fixed bound.
    #[error("pending span limit {limit} reached")]
    PendingLimit {
        /// Maximum pending spans.
        limit: u32,
    },
    /// The retry budget was exhausted.
    #[error("retry limit {limit} reached")]
    RetryLimit {
        /// Maximum retries.
        limit: u32,
    },
    /// The transition budget was exhausted.
    #[error("transition limit {limit} reached")]
    StepLimit {
        /// Maximum transitions per lifecycle.
        limit: u32,
    },
}

/// Pure lifecycle state for one namespace compaction pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Lifecycle {
    phase: Phase,
    resume: ResumePoint,
    pending_spans: u32,
    retries: u32,
    transitions: u32,
}

impl Default for Lifecycle {
    fn default() -> Self {
        let lifecycle = Self::new();
        assert_eq!(lifecycle.phase, Phase::Idle);
        assert_eq!(lifecycle.pending_spans, 0);
        lifecycle
    }
}

impl Lifecycle {
    /// Starts at [`Phase::Idle`] with no pending spans, retries, or
    /// transitions.
    pub fn new() -> Self {
        let lifecycle = Self {
            phase: Phase::Idle,
            resume: ResumePoint::Idle,
            pending_spans: 0,
            retries: 0,
            transitions: 0,
        };
        lifecycle.assert_invariants();
        assert_eq!(lifecycle.phase, Phase::Idle);
        assert_eq!(lifecycle.transitions, 0);
        lifecycle
    }

    /// Current phase.
    pub fn phase(&self) -> Phase {
        self.assert_invariants();
        let phase = self.phase;
        assert!(Phase::ALL.contains(&phase));
        phase
    }

    /// Number of acknowledged spans waiting for compaction.
    pub fn pending_spans(&self) -> u32 {
        self.assert_invariants();
        let pending_spans = self.pending_spans;
        assert!(pending_spans <= MAX_PENDING_SPANS);
        pending_spans
    }

    /// Number of retry attempts used by this lifecycle.
    pub fn retries(&self) -> u32 {
        self.assert_invariants();
        let retries = self.retries;
        assert!(retries <= MAX_RETRIES);
        retries
    }

    /// Number of transitions applied to this lifecycle.
    pub fn transitions(&self) -> u32 {
        self.assert_invariants();
        let transitions = self.transitions;
        assert!(transitions <= MAX_TRANSITIONS);
        transitions
    }

    /// Phase that [`Event::Retry`] will resume after a failure.
    pub fn resume_phase(&self) -> Phase {
        self.assert_invariants();
        let phase = self.resume.phase();
        assert!(phase != Phase::Failed);
        phase
    }

    /// Panics when any state invariant is violated. Positive and negative
    /// checks pin both what a phase requires and what it forbids.
    pub fn assert_invariants(&self) {
        assert!(self.pending_spans <= MAX_PENDING_SPANS);
        assert!(self.retries <= MAX_RETRIES);
        assert!(self.transitions <= MAX_TRANSITIONS);
        assert!(Phase::ALL.contains(&self.phase));
        assert_eq!(Phase::ALL.len() as u32, MAX_PHASES);
        assert_eq!(Event::ALL.len() as u32, MAX_EVENTS);
        if self.phase == Phase::Pending {
            assert!(
                self.pending_spans > 0,
                "pending phase requires pending spans"
            );
        }
        if self.phase == Phase::Idle {
            assert_eq!(self.pending_spans, 0, "idle phase has no pending spans");
        }
        if self.phase == Phase::Clean {
            assert_eq!(self.pending_spans, 0, "clean phase has no pending spans");
        }
        if self.phase == Phase::SegmentStaged {
            assert!(self.pending_spans > 0, "staged segment requires spans");
        }
        if matches!(
            self.phase,
            Phase::ManifestPublished
                | Phase::HotDeletePending
                | Phase::HotDeleted
                | Phase::RewritePending
        ) {
            assert_eq!(
                self.pending_spans, 0,
                "published work consumed pending spans"
            );
        }
        if self.phase == Phase::Failed {
            assert!(self.resume.phase() != Phase::Failed);
            assert!(self.resume.phase() != Phase::Pending);
        } else {
            assert_eq!(
                self.resume,
                ResumePoint::Idle,
                "resume only armed when failed"
            );
        }
    }

    /// Applies one event and returns the next phase, or an error that leaves
    /// the state unchanged.
    pub fn apply(&mut self, event: Event) -> Result<Phase, LifecycleError> {
        self.assert_invariants();
        let before = *self;
        assert_eq!(before.phase, self.phase);
        let next = match next_state(before, event) {
            Ok(next) => next,
            Err(error) => {
                self.assert_invariants();
                assert_eq!(*self, before, "a rejected event must not mutate state");
                return Err(error);
            }
        };
        next.assert_invariants();
        *self = next;
        assert_eq!(self.transitions, before.transitions + 1);
        assert_eq!(self.phase, next.phase);
        Ok(self.phase)
    }
}

fn illegal(phase: Phase, event: Event) -> LifecycleError {
    assert!(Phase::ALL.contains(&phase));
    assert!(Event::ALL.contains(&event));
    LifecycleError::IllegalTransition { phase, event }
}

/// Deterministic transition function: returns the next state or an error
/// without touching global state, I/O, clock, or randomness.
pub fn next_state(state: Lifecycle, event: Event) -> Result<Lifecycle, LifecycleError> {
    state.assert_invariants();
    assert!(Phase::ALL.contains(&state.phase));
    assert!(Event::ALL.contains(&event));
    if state.transitions >= MAX_TRANSITIONS {
        return Err(LifecycleError::StepLimit {
            limit: MAX_TRANSITIONS,
        });
    }
    let mut next = state;
    next.transitions = state
        .transitions
        .checked_add(1)
        .ok_or(LifecycleError::StepLimit {
            limit: MAX_TRANSITIONS,
        })?;
    match event {
        Event::SpanArrival => apply_span_arrival(state, &mut next)?,
        Event::PassStart => apply_pass_start(state, &mut next)?,
        Event::SegmentStaged => apply_segment_staged(state, &mut next)?,
        Event::ManifestPublished => apply_manifest_published(state, &mut next)?,
        Event::HotDeleteBegin => apply_hot_delete_begin(state, &mut next)?,
        Event::HotKeysDeleted => apply_hot_keys_deleted(state, &mut next)?,
        Event::TombstoneRewrite => apply_tombstone_rewrite(state, &mut next)?,
        Event::Complete => apply_complete(state, &mut next)?,
        Event::Crash | Event::Fail => apply_failure(state, &mut next, event)?,
        Event::Retry => apply_retry(state, &mut next)?,
    }
    next.assert_invariants();
    assert_eq!(next.transitions, state.transitions + 1);
    assert!(next.transitions <= MAX_TRANSITIONS);
    Ok(next)
}

fn apply_span_arrival(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::Idle | Phase::Clean => {
            assert_eq!(state.pending_spans, 0);
            next.pending_spans = 1;
            next.phase = Phase::Pending;
            assert_eq!(next.phase, Phase::Pending);
            assert_eq!(next.pending_spans, 1);
        }
        Phase::Pending => {
            assert!(state.pending_spans > 0);
            if state.pending_spans >= MAX_PENDING_SPANS {
                return Err(LifecycleError::PendingLimit {
                    limit: MAX_PENDING_SPANS,
                });
            }
            next.pending_spans = state.pending_spans + 1;
            assert!(next.pending_spans > state.pending_spans);
            assert!(next.pending_spans <= MAX_PENDING_SPANS);
        }
        phase => return Err(illegal(phase, Event::SpanArrival)),
    }
    Ok(())
}

fn apply_pass_start(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::Idle | Phase::Clean | Phase::Pending | Phase::Scan => {
            assert!(state.phase != Phase::Idle || state.pending_spans == 0);
            next.phase = Phase::Scan;
            assert_eq!(next.phase, Phase::Scan);
            assert_eq!(next.pending_spans, state.pending_spans);
        }
        phase => return Err(illegal(phase, Event::PassStart)),
    }
    Ok(())
}

fn apply_segment_staged(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::Scan => {
            if state.pending_spans == 0 {
                return Err(illegal(state.phase, Event::SegmentStaged));
            }
            next.phase = Phase::SegmentStaged;
            assert!(next.pending_spans > 0);
            assert!(next.phase != Phase::Scan);
        }
        Phase::SegmentStaged => {
            assert_eq!(next.phase, Phase::SegmentStaged);
            assert!(next.pending_spans > 0);
            assert_ne!(next.phase, Phase::ManifestPublished);
        }
        phase => return Err(illegal(phase, Event::SegmentStaged)),
    }
    Ok(())
}

fn apply_manifest_published(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::SegmentStaged => {
            assert!(state.pending_spans > 0);
            next.pending_spans = 0;
            next.phase = Phase::ManifestPublished;
            assert_eq!(next.pending_spans, 0);
            assert!(next.phase != Phase::SegmentStaged);
        }
        Phase::ManifestPublished => {
            assert_eq!(next.phase, Phase::ManifestPublished);
            assert_eq!(next.pending_spans, 0);
            assert_ne!(next.phase, Phase::HotDeletePending);
        }
        phase => return Err(illegal(phase, Event::ManifestPublished)),
    }
    Ok(())
}

fn apply_hot_delete_begin(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::ManifestPublished => {
            next.phase = Phase::HotDeletePending;
            assert_eq!(next.phase, Phase::HotDeletePending);
            assert!(next.phase != Phase::ManifestPublished);
        }
        Phase::HotDeletePending => {
            assert_eq!(next.phase, Phase::HotDeletePending);
            assert_eq!(next.pending_spans, 0);
            assert_ne!(next.phase, Phase::HotDeleted);
        }
        phase => return Err(illegal(phase, Event::HotDeleteBegin)),
    }
    Ok(())
}

fn apply_hot_keys_deleted(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::HotDeletePending => {
            next.phase = Phase::HotDeleted;
            assert_eq!(next.pending_spans, 0);
            assert!(next.phase != Phase::HotDeletePending);
        }
        Phase::HotDeleted => {
            assert_eq!(next.phase, Phase::HotDeleted);
            assert_eq!(next.pending_spans, 0);
            assert_ne!(next.phase, Phase::RewritePending);
        }
        phase => return Err(illegal(phase, Event::HotKeysDeleted)),
    }
    Ok(())
}

fn apply_tombstone_rewrite(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::HotDeleted => {
            next.phase = Phase::RewritePending;
            assert_eq!(next.pending_spans, 0);
            assert!(next.phase != Phase::Clean);
        }
        Phase::RewritePending => {
            assert_eq!(next.phase, Phase::RewritePending);
            assert_eq!(next.pending_spans, 0);
            assert_ne!(next.phase, Phase::Clean);
        }
        phase => return Err(illegal(phase, Event::TombstoneRewrite)),
    }
    Ok(())
}

fn apply_complete(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    match state.phase {
        Phase::Scan => {
            if state.pending_spans != 0 {
                return Err(LifecycleError::PendingWork {
                    phase: state.phase,
                    pending_spans: state.pending_spans,
                });
            }
            next.phase = Phase::Clean;
            next.retries = 0;
            assert_eq!(next.pending_spans, 0);
            assert_eq!(next.phase, Phase::Clean);
        }
        Phase::HotDeleted | Phase::RewritePending => {
            next.phase = Phase::Clean;
            next.retries = 0;
            assert_eq!(next.pending_spans, 0);
            assert_eq!(next.phase, Phase::Clean);
        }
        Phase::Clean => {
            assert_eq!(next.phase, Phase::Clean);
            assert_eq!(next.pending_spans, 0);
            assert_ne!(next.phase, Phase::Failed);
        }
        phase => return Err(illegal(phase, Event::Complete)),
    }
    Ok(())
}

fn apply_failure(
    state: Lifecycle,
    next: &mut Lifecycle,
    event: Event,
) -> Result<(), LifecycleError> {
    assert!(matches!(event, Event::Crash | Event::Fail));
    assert!(Phase::ALL.contains(&state.phase));
    if state.phase == Phase::Failed {
        return Err(illegal(state.phase, event));
    }
    let resume = resume_point(state.phase);
    assert!(resume.phase() != Phase::Failed);
    next.resume = resume;
    next.phase = Phase::Failed;
    assert!(next.resume_phase() != Phase::Failed);
    assert!(next.phase == Phase::Failed);
    Ok(())
}

fn apply_retry(state: Lifecycle, next: &mut Lifecycle) -> Result<(), LifecycleError> {
    assert!(Phase::ALL.contains(&state.phase));
    assert_eq!(next.transitions, state.transitions + 1);
    if state.phase != Phase::Failed {
        return Err(illegal(state.phase, Event::Retry));
    }
    if state.retries >= MAX_RETRIES {
        return Err(LifecycleError::RetryLimit { limit: MAX_RETRIES });
    }
    next.retries = state.retries + 1;
    next.phase = state.resume.phase();
    next.resume = ResumePoint::Idle;
    assert!(next.phase != Phase::Failed);
    assert!(next.retries > state.retries);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drive(events: &[Event]) -> Lifecycle {
        let mut lifecycle = Lifecycle::new();
        for event in events {
            lifecycle.apply(*event).unwrap_or_else(|error| {
                panic!("event {event:?} failed at {:?}: {error}", lifecycle.phase)
            });
        }
        lifecycle
    }

    #[test]
    fn a_pass_runs_from_idle_to_clean_through_every_phase() {
        let lifecycle = drive(&[
            Event::SpanArrival,
            Event::PassStart,
            Event::SegmentStaged,
            Event::ManifestPublished,
            Event::HotDeleteBegin,
            Event::HotKeysDeleted,
            Event::TombstoneRewrite,
            Event::Complete,
        ]);
        assert_eq!(lifecycle.phase(), Phase::Clean);
        assert_eq!(lifecycle.pending_spans(), 0);
        assert_eq!(lifecycle.transitions(), 8);
        assert!(lifecycle.phase().is_quiescent());
        assert!(!lifecycle.phase().is_active());
    }

    #[test]
    fn hot_delete_without_publish_is_illegal_and_preserves_state() {
        let mut lifecycle = drive(&[Event::SpanArrival, Event::PassStart]);
        for event in [
            Event::HotDeleteBegin,
            Event::HotKeysDeleted,
            Event::TombstoneRewrite,
        ] {
            let before = lifecycle;
            let error = lifecycle
                .apply(event)
                .expect_err("delete before publish must fail");
            assert!(matches!(error, LifecycleError::IllegalTransition { .. }));
            assert_eq!(lifecycle, before);
        }
        let before = lifecycle;
        let error = lifecycle
            .apply(Event::Complete)
            .expect_err("full scan cannot complete with pending spans");
        assert!(matches!(error, LifecycleError::PendingWork { .. }));
        assert_eq!(lifecycle, before);
        assert_eq!(lifecycle.phase(), Phase::Scan);
        assert!(lifecycle.pending_spans() > 0);
    }

    #[test]
    fn crash_resumes_at_durable_phase() {
        let cases = [
            (vec![Event::SpanArrival], Phase::Scan),
            (vec![Event::SpanArrival, Event::PassStart], Phase::Scan),
            (
                vec![Event::SpanArrival, Event::PassStart, Event::SegmentStaged],
                Phase::Scan,
            ),
            (
                vec![
                    Event::SpanArrival,
                    Event::PassStart,
                    Event::SegmentStaged,
                    Event::ManifestPublished,
                ],
                Phase::HotDeletePending,
            ),
            (
                vec![
                    Event::SpanArrival,
                    Event::PassStart,
                    Event::SegmentStaged,
                    Event::ManifestPublished,
                    Event::HotDeleteBegin,
                    Event::HotKeysDeleted,
                ],
                Phase::HotDeletePending,
            ),
            (
                vec![
                    Event::SpanArrival,
                    Event::PassStart,
                    Event::SegmentStaged,
                    Event::ManifestPublished,
                    Event::HotDeleteBegin,
                    Event::HotKeysDeleted,
                    Event::TombstoneRewrite,
                ],
                Phase::RewritePending,
            ),
        ];
        for (events, expected) in cases {
            let mut lifecycle = drive(&events);
            assert_eq!(lifecycle.apply(Event::Crash), Ok(Phase::Failed));
            assert_eq!(lifecycle.resume_phase(), expected);
            assert_eq!(lifecycle.apply(Event::Retry), Ok(expected));
            assert_eq!(lifecycle.phase(), expected);
        }
    }

    #[test]
    fn duplicate_events_are_idempotent_only_within_their_phase() {
        let mut lifecycle = Lifecycle::new();
        assert_eq!(lifecycle.apply(Event::SpanArrival), Ok(Phase::Pending));
        assert_eq!(lifecycle.apply(Event::SpanArrival), Ok(Phase::Pending));
        assert_eq!(lifecycle.pending_spans(), 2);
        assert_eq!(lifecycle.apply(Event::PassStart), Ok(Phase::Scan));
        assert_eq!(lifecycle.apply(Event::PassStart), Ok(Phase::Scan));
        assert_eq!(
            lifecycle.apply(Event::SegmentStaged),
            Ok(Phase::SegmentStaged)
        );
        assert_eq!(
            lifecycle.apply(Event::SegmentStaged),
            Ok(Phase::SegmentStaged)
        );
        assert_eq!(
            lifecycle.apply(Event::ManifestPublished),
            Ok(Phase::ManifestPublished)
        );
        assert_eq!(
            lifecycle.apply(Event::ManifestPublished),
            Ok(Phase::ManifestPublished)
        );
        assert_eq!(
            lifecycle.apply(Event::HotDeleteBegin),
            Ok(Phase::HotDeletePending)
        );
        assert_eq!(
            lifecycle.apply(Event::HotDeleteBegin),
            Ok(Phase::HotDeletePending)
        );
        assert_eq!(
            lifecycle.apply(Event::HotKeysDeleted),
            Ok(Phase::HotDeleted)
        );
        assert_eq!(
            lifecycle.apply(Event::HotKeysDeleted),
            Ok(Phase::HotDeleted)
        );
        assert_eq!(
            lifecycle.apply(Event::TombstoneRewrite),
            Ok(Phase::RewritePending)
        );
        assert_eq!(
            lifecycle.apply(Event::TombstoneRewrite),
            Ok(Phase::RewritePending)
        );
        assert_eq!(lifecycle.apply(Event::Complete), Ok(Phase::Clean));
        assert_eq!(lifecycle.apply(Event::Complete), Ok(Phase::Clean));
        let replay = lifecycle.apply(Event::SegmentStaged);
        assert!(matches!(
            replay,
            Err(LifecycleError::IllegalTransition { .. })
        ));
        assert_eq!(lifecycle.phase(), Phase::Clean);
    }

    #[test]
    fn complete_with_pending_spans_is_refused() {
        let mut lifecycle = drive(&[Event::SpanArrival, Event::PassStart]);
        let pending = lifecycle.pending_spans();
        let before = lifecycle;
        let error = lifecycle
            .apply(Event::Complete)
            .expect_err("completing with pending spans loses work");
        assert_eq!(
            error,
            LifecycleError::PendingWork {
                phase: Phase::Scan,
                pending_spans: pending,
            }
        );
        assert_eq!(lifecycle, before);
    }

    #[test]
    fn limits_refuse_overflow_and_retry_spin() {
        let mut pending = Lifecycle::new();
        pending.pending_spans = MAX_PENDING_SPANS - 1;
        pending.phase = Phase::Pending;
        assert_eq!(pending.apply(Event::SpanArrival), Ok(Phase::Pending));
        let before = pending;
        assert_eq!(
            pending.apply(Event::SpanArrival),
            Err(LifecycleError::PendingLimit {
                limit: MAX_PENDING_SPANS
            })
        );
        assert_eq!(pending, before);

        let mut retry = Lifecycle::new();
        retry.apply(Event::Crash).unwrap();
        retry.retries = MAX_RETRIES;
        let before = retry;
        assert_eq!(
            retry.apply(Event::Retry),
            Err(LifecycleError::RetryLimit { limit: MAX_RETRIES })
        );
        assert_eq!(retry, before);

        let mut steps = Lifecycle::new();
        steps.transitions = MAX_TRANSITIONS;
        let before = steps;
        assert_eq!(
            steps.apply(Event::SpanArrival),
            Err(LifecycleError::StepLimit {
                limit: MAX_TRANSITIONS
            })
        );
        assert_eq!(steps, before);
    }

    #[test]
    fn failed_phase_rejects_crash_and_retry_requires_failure() {
        let mut lifecycle = Lifecycle::new();
        assert!(matches!(
            lifecycle.apply(Event::Retry),
            Err(LifecycleError::IllegalTransition { .. })
        ));
        assert_eq!(lifecycle.apply(Event::Crash), Ok(Phase::Failed));
        let before = lifecycle;
        assert!(matches!(
            lifecycle.apply(Event::Crash),
            Err(LifecycleError::IllegalTransition { .. })
        ));
        assert!(matches!(
            lifecycle.apply(Event::Fail),
            Err(LifecycleError::IllegalTransition { .. })
        ));
        assert_eq!(lifecycle, before);
        assert_eq!(lifecycle.resume_phase(), Phase::Idle);
    }

    #[test]
    fn every_phase_and_event_code_is_unique() {
        let mut phase_codes = std::collections::BTreeSet::new();
        for phase in Phase::ALL {
            assert!(phase_codes.insert(phase.code()));
            assert!(!phase.name().is_empty());
            assert!(phase.is_active() || phase.is_quiescent() || phase == Phase::Failed);
        }
        assert_eq!(phase_codes.len(), MAX_PHASES as usize);
        let mut event_codes = std::collections::BTreeSet::new();
        for event in Event::ALL {
            assert!(event_codes.insert(event.code()));
            assert!(!event.name().is_empty());
        }
        assert_eq!(event_codes.len(), MAX_EVENTS as usize);
    }
}
