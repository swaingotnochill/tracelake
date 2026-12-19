//! Deterministic simulator for the compaction lifecycle state machine.
//!
//! The simulator drives the real [`Lifecycle`] against a small durable-store
//! model and an independent per-record reference model. It uses logical
//! ticks, a seeded inline xorshift64*/splitmix64 PRNG, bounded storage and
//! bounded fault injection. Every seed is reproducible from the seed alone.

use std::collections::{BTreeMap, BTreeSet};
use tracelake_compact::lifecycle::{Event, Lifecycle, LifecycleError, Phase};

const MIN_TICKS: u32 = 96;
const MAX_TICKS: u32 = 1_024;
const LIVENESS_WINDOW_TICKS: u32 = 48;
const MAX_RECORDS: u32 = 64;
const MAX_MANIFEST_HISTORY: usize = 4;
const MAX_EVENT_HISTORY: usize = 8;
const MAX_CRASHES_PER_RUN: u32 = 16;
const MAX_BACKOFF_TICKS: u32 = 4;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Inline xorshift64* PRNG seeded through a splitmix64 mix, with no external
/// dependency and no OS randomness.
#[derive(Debug, Clone)]
struct Rng {
    state: u64,
}

impl Rng {
    fn new(seed: u64) -> Self {
        let mut z = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let state = if z == 0 { 0x9e37_79b9_7f4a_7c15 } else { z };
        let rng = Self { state };
        assert_ne!(rng.state, 0, "xorshift state is never zero");
        assert!(state != 0);
        rng
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        assert_ne!(x, 0, "xorshift state is never zero");
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        let value = x.wrapping_mul(0x2545_f491_4f6c_dd1d);
        assert_ne!(self.state, 0);
        assert!(self.state != 0);
        value
    }

    fn below(&mut self, bound: u64) -> u64 {
        let value = self.next_u64();
        if bound == 0 {
            return 0;
        }
        let result = ((u128::from(value) * u128::from(bound)) >> 64) as u64;
        assert!(result < bound);
        assert!(result <= bound.saturating_sub(1));
        result
    }

    fn range(&mut self, low: u64, high: u64) -> u64 {
        assert!(high >= low);
        if high <= low {
            let _ = self.next_u64();
            return low;
        }
        let result = low + self.below(high - low + 1);
        assert!(result >= low && result <= high);
        result
    }

    fn chance(&mut self, percent: u64) -> bool {
        assert!(percent <= 100);
        let rolled = self.below(100);
        assert!(rolled < 100);
        if rolled < percent {
            assert!(percent <= 100);
            true
        } else {
            assert!(rolled >= percent);
            false
        }
    }

    fn index(&mut self, len: usize) -> usize {
        assert!(len > 0, "index needs a non-empty collection");
        let result = self.below(len as u64) as usize;
        assert!(result < len);
        result
    }
}

#[derive(Debug, Clone)]
struct Options {
    ticks_max: u32,
    faults_stop_tick: u32,
    arrival_percent: u64,
    crash_percent: u64,
    duplicate_percent: u64,
    stale_percent: u64,
    early_delete_percent: u64,
    backoff_max: u32,
    crash_budget: u32,
}

impl Options {
    fn derive(rng: &mut Rng, ticks_max: u32) -> Self {
        assert!(
            (MIN_TICKS..=MAX_TICKS).contains(&ticks_max),
            "ticks_max {ticks_max} is outside {MIN_TICKS}..={MAX_TICKS}"
        );
        let faults_stop_tick = ticks_max / 2;
        let options = Self {
            ticks_max,
            faults_stop_tick,
            arrival_percent: rng.range(25, 65),
            crash_percent: rng.range(5, 20),
            duplicate_percent: rng.range(5, 18),
            stale_percent: rng.range(3, 12),
            early_delete_percent: rng.range(3, 12),
            backoff_max: rng.range(1, u64::from(MAX_BACKOFF_TICKS)) as u32,
            crash_budget: rng.range(6, u64::from(MAX_CRASHES_PER_RUN)) as u32,
        };
        assert!(options.faults_stop_tick <= options.ticks_max);
        assert!(options.faults_stop_tick + LIVENESS_WINDOW_TICKS <= options.ticks_max);
        assert!(options.backoff_max <= MAX_BACKOFF_TICKS);
        assert!(options.crash_budget <= MAX_CRASHES_PER_RUN);
        options
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Manifest {
    generation: u64,
    segments: BTreeSet<u32>,
    hot_deletes_pending: BTreeSet<u32>,
    highest_segment_number: u32,
}

impl Manifest {
    fn new() -> Self {
        let manifest = Self {
            generation: 0,
            segments: BTreeSet::new(),
            hot_deletes_pending: BTreeSet::new(),
            highest_segment_number: 0,
        };
        assert_eq!(manifest.generation, 0);
        assert!(manifest.segments.is_empty());
        assert!(manifest.hot_deletes_pending.is_empty());
        manifest
    }

    fn next_segment_id(&self) -> u32 {
        let id = self
            .highest_segment_number
            .checked_add(1)
            .expect("segment numbers stay below u32::MAX");
        assert!(id > self.highest_segment_number);
        assert!(id <= MAX_RECORDS + 1);
        id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StagedSegment {
    segment_id: u32,
    records: BTreeSet<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreError {
    StaleGeneration { base: u64, actual: u64 },
    NoStagedSegment,
    NoPendingDeletes,
    UnknownSegment { segment_id: u32 },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct DeleteSummary {
    processed: u32,
    removed: u32,
    idempotent: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DurableStore {
    hot: BTreeSet<u32>,
    published: BTreeMap<u32, BTreeSet<u32>>,
    manifest: Manifest,
    manifest_history: Vec<Manifest>,
    staged: Option<StagedSegment>,
}

impl DurableStore {
    fn new() -> Self {
        let store = Self {
            hot: BTreeSet::new(),
            published: BTreeMap::new(),
            manifest: Manifest::new(),
            manifest_history: Vec::with_capacity(MAX_MANIFEST_HISTORY),
            staged: None,
        };
        assert!(store.hot.is_empty());
        assert!(store.manifest_history.capacity() <= MAX_MANIFEST_HISTORY);
        assert_eq!(store.manifest.generation, 0);
        store
    }

    fn acknowledge(&mut self, record: u32) {
        assert!(record > 0);
        assert!(self.hot.len() < MAX_RECORDS as usize);
        assert!(!self.hot.contains(&record), "record {record} already hot");
        self.hot.insert(record);
        assert!(self.hot.contains(&record));
        assert!(self.hot.len() <= MAX_RECORDS as usize);
    }

    fn stage(&mut self, segment_id: u32, records: BTreeSet<u32>) {
        assert!(!records.is_empty());
        assert!(self.staged.is_none(), "a staged segment already exists");
        assert!(!self.manifest.segments.contains(&segment_id));
        assert_eq!(self.manifest.hot_deletes_pending.len(), 0);
        let staged = StagedSegment {
            segment_id,
            records,
        };
        assert_eq!(staged.segment_id, segment_id);
        assert!(!staged.records.is_empty());
        self.staged = Some(staged);
        assert!(self.staged.is_some());
    }

    fn fenced_publish_generation(&self, base_generation: u64) -> Result<u64, StoreError> {
        assert!(self.manifest.generation < u64::MAX);
        if base_generation != self.manifest.generation {
            return Err(StoreError::StaleGeneration {
                base: base_generation,
                actual: self.manifest.generation,
            });
        }
        let next = self.manifest.generation + 1;
        assert_eq!(next, base_generation + 1);
        assert!(next > base_generation);
        Ok(next)
    }

    fn push_history(&mut self, manifest: Manifest) {
        assert!(manifest.generation < self.manifest.generation + 1);
        if self.manifest_history.len() == MAX_MANIFEST_HISTORY {
            let removed = self.manifest_history.remove(0);
            assert!(removed.generation < self.manifest.generation);
        }
        self.manifest_history.push(manifest);
        assert!(self.manifest_history.len() <= MAX_MANIFEST_HISTORY);
    }

    fn publish_staged(
        &mut self,
        base_generation: u64,
        reference: &mut Reference,
    ) -> Result<(), StoreError> {
        let new_generation = self.fenced_publish_generation(base_generation)?;
        let Some(staged) = self.staged.clone() else {
            return Err(StoreError::NoStagedSegment);
        };
        assert!(!staged.records.is_empty());
        assert!(!self.manifest.segments.contains(&staged.segment_id));
        assert_eq!(staged.segment_id, self.manifest.next_segment_id());
        let old = self.manifest.clone();
        let mut next = old.clone();
        next.generation = new_generation;
        next.highest_segment_number = staged.segment_id;
        next.segments.insert(staged.segment_id);
        next.hot_deletes_pending.insert(staged.segment_id);
        self.push_history(old);
        let inserted = self
            .published
            .insert(staged.segment_id, staged.records.clone());
        assert!(inserted.is_none(), "a segment id is never published twice");
        self.manifest = next;
        self.staged = None;
        reference.publish(staged.segment_id, &staged.records, new_generation);
        assert!(
            self.manifest
                .hot_deletes_pending
                .contains(&staged.segment_id)
        );
        assert!(!self.manifest.segments.is_empty());
        Ok(())
    }

    fn delete_hot_for_pending(
        &mut self,
        reference: &mut Reference,
    ) -> Result<DeleteSummary, StoreError> {
        if self.manifest.hot_deletes_pending.is_empty() {
            return Err(StoreError::NoPendingDeletes);
        }
        let mut summary = DeleteSummary::default();
        let pending: Vec<u32> = self.manifest.hot_deletes_pending.iter().copied().collect();
        assert!(!pending.is_empty());
        for segment_id in pending {
            let records = self
                .published
                .get(&segment_id)
                .ok_or(StoreError::UnknownSegment { segment_id })?
                .clone();
            assert!(!records.is_empty());
            for record in records {
                let was_hot = self.hot.remove(&record);
                if was_hot {
                    summary.removed += 1;
                } else {
                    summary.idempotent += 1;
                }
                reference.delete_hot(segment_id, record, was_hot);
                summary.processed += 1;
            }
        }
        assert_eq!(summary.processed, summary.removed + summary.idempotent);
        assert!(summary.processed > 0);
        Ok(summary)
    }

    fn clear_pending(
        &mut self,
        base_generation: u64,
        reference: &mut Reference,
    ) -> Result<(), StoreError> {
        let new_generation = self.fenced_publish_generation(base_generation)?;
        if self.manifest.hot_deletes_pending.is_empty() {
            return Err(StoreError::NoPendingDeletes);
        }
        let pending: Vec<u32> = self.manifest.hot_deletes_pending.iter().copied().collect();
        for segment_id in &pending {
            let records = self
                .published
                .get(segment_id)
                .ok_or(StoreError::UnknownSegment {
                    segment_id: *segment_id,
                })?
                .clone();
            reference.assert_segment_deleted(*segment_id, &records);
        }
        let old = self.manifest.clone();
        let mut next = old.clone();
        next.generation = new_generation;
        next.hot_deletes_pending.clear();
        self.push_history(old);
        self.manifest = next;
        reference.advance_generation(new_generation);
        assert!(self.manifest.hot_deletes_pending.is_empty());
        assert_eq!(reference.generation, new_generation);
        Ok(())
    }

    fn stale_publish_attempt(&mut self, rng: &mut Rng, reference: &mut Reference) -> bool {
        assert!(!self.manifest_history.is_empty());
        let index = rng.index(self.manifest_history.len());
        let stale = self.manifest_history[index].clone();
        assert!(stale.generation < self.manifest.generation);
        let before_manifest = self.manifest.clone();
        let before_published = self.published.clone();
        let result = self.fenced_publish_generation(stale.generation);
        assert!(
            matches!(result, Err(StoreError::StaleGeneration { .. })),
            "a stale manifest generation must be rejected"
        );
        assert_eq!(self.manifest, before_manifest);
        assert_eq!(self.published, before_published);
        reference.stale_rejections += 1;
        assert!(reference.stale_rejections > 0);
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefRecord {
    Hot,
    PublishedPendingDelete { segment_id: u32 },
    PublishedDeleted { segment_id: u32 },
}

impl RefRecord {
    const fn code(self) -> u8 {
        match self {
            RefRecord::Hot => 0,
            RefRecord::PublishedPendingDelete { .. } => 1,
            RefRecord::PublishedDeleted { .. } => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Reference {
    records: BTreeMap<u32, RefRecord>,
    visible_segments: BTreeMap<u32, BTreeSet<u32>>,
    owner_of_record: BTreeMap<u32, u32>,
    generation: u64,
    hot_deletes_effects: u32,
    stale_rejections: u32,
    published_segments: u32,
}

impl Reference {
    fn new() -> Self {
        let reference = Self {
            records: BTreeMap::new(),
            visible_segments: BTreeMap::new(),
            owner_of_record: BTreeMap::new(),
            generation: 0,
            hot_deletes_effects: 0,
            stale_rejections: 0,
            published_segments: 0,
        };
        assert_eq!(reference.generation, 0);
        assert!(reference.records.is_empty());
        assert!(reference.visible_segments.is_empty());
        reference
    }

    fn acknowledge(&mut self, record: u32) {
        assert!(!self.records.contains_key(&record), "acknowledged twice");
        assert!(self.records.len() < MAX_RECORDS as usize);
        let inserted = self.records.insert(record, RefRecord::Hot);
        assert!(inserted.is_none());
        assert_eq!(self.records.get(&record), Some(&RefRecord::Hot));
    }

    fn publish(&mut self, segment_id: u32, records: &BTreeSet<u32>, generation: u64) {
        assert_eq!(generation, self.generation + 1);
        assert!(!records.is_empty());
        assert!(!self.visible_segments.contains_key(&segment_id));
        for record in records {
            let state = self
                .records
                .get(record)
                .copied()
                .expect("published record was acknowledged");
            assert_eq!(
                state,
                RefRecord::Hot,
                "record {record} must not be published twice"
            );
            assert!(!self.owner_of_record.contains_key(record));
            let inserted = self.owner_of_record.insert(*record, segment_id);
            assert!(inserted.is_none());
            let updated = self
                .records
                .insert(*record, RefRecord::PublishedPendingDelete { segment_id });
            assert_eq!(updated, Some(RefRecord::Hot));
        }
        let inserted = self.visible_segments.insert(segment_id, records.clone());
        assert!(inserted.is_none());
        self.generation = generation;
        self.published_segments += 1;
        assert!(self.published_segments > 0);
        assert_eq!(self.generation, generation);
    }

    fn delete_hot(&mut self, segment_id: u32, record: u32, was_hot: bool) {
        let state = self
            .records
            .get(&record)
            .copied()
            .expect("deleted record was acknowledged");
        match state {
            RefRecord::PublishedPendingDelete { segment_id: owner } => {
                assert_eq!(
                    owner, segment_id,
                    "record {record} belongs to another segment"
                );
                assert!(was_hot, "record {record} vanished from hot before delete");
                self.records
                    .insert(record, RefRecord::PublishedDeleted { segment_id: owner });
                self.hot_deletes_effects += 1;
                assert!(self.hot_deletes_effects > 0);
            }
            RefRecord::PublishedDeleted { segment_id: owner } => {
                assert_eq!(owner, segment_id);
                assert!(!was_hot, "record {record} was deleted from hot twice");
            }
            RefRecord::Hot => {
                panic!("hot delete before publish for record {record} in segment {segment_id}");
            }
        }
    }

    fn assert_segment_deleted(&self, segment_id: u32, records: &BTreeSet<u32>) {
        assert!(!records.is_empty());
        for record in records {
            let state = self.records.get(record).copied();
            assert_eq!(
                state,
                Some(RefRecord::PublishedDeleted { segment_id }),
                "pending marker cleared before record {record} was deleted"
            );
        }
    }

    fn advance_generation(&mut self, generation: u64) {
        assert_eq!(generation, self.generation + 1);
        self.generation = generation;
        assert!(self.generation > 0);
    }

    fn check(&self, store: &DurableStore, lifecycle: &Lifecycle) {
        lifecycle.assert_invariants();
        assert_eq!(self.generation, store.manifest.generation);
        assert_eq!(self.visible_segments.len(), store.manifest.segments.len());
        assert_eq!(self.visible_segments.len(), store.published.len());
        for segment_id in &store.manifest.segments {
            let visible = self
                .visible_segments
                .get(segment_id)
                .expect("manifest segment is visible");
            assert_eq!(visible, &store.published[segment_id]);
        }
        assert!(
            store
                .manifest
                .hot_deletes_pending
                .is_subset(&store.manifest.segments)
        );
        for (record, state) in &self.records {
            match *state {
                RefRecord::Hot => {
                    assert!(store.hot.contains(record), "hot record {record} lost");
                    assert!(!self.owner_of_record.contains_key(record));
                }
                RefRecord::PublishedPendingDelete { segment_id } => {
                    assert!(store.hot.contains(record));
                    assert_eq!(self.owner_of_record.get(record), Some(&segment_id));
                }
                RefRecord::PublishedDeleted { segment_id } => {
                    assert!(!store.hot.contains(record));
                    assert_eq!(self.owner_of_record.get(record), Some(&segment_id));
                }
            }
        }
        for segment_id in self.visible_segments.keys() {
            assert!(
                self.owner_of_record
                    .values()
                    .any(|owner| owner == segment_id)
            );
        }
        assert_eq!(
            self.hot_deletes_effects as usize,
            self.records
                .values()
                .filter(|state| matches!(state, RefRecord::PublishedDeleted { .. }))
                .count()
        );
        self.check_phase(store, lifecycle.phase());
    }

    fn check_phase(&self, store: &DurableStore, phase: Phase) {
        match phase {
            Phase::Idle => {
                assert!(store.hot.is_empty(), "idle with hot records");
                assert!(store.staged.is_none());
                assert!(store.manifest.hot_deletes_pending.is_empty());
            }
            Phase::Pending => {
                assert!(!store.hot.is_empty(), "pending with empty hot store");
                assert!(store.staged.is_none());
                assert!(store.manifest.hot_deletes_pending.is_empty());
            }
            Phase::Scan => {
                assert!(store.staged.is_none());
                assert!(store.manifest.hot_deletes_pending.is_empty());
            }
            Phase::SegmentStaged => {
                let staged = store.staged.as_ref().expect("staged files exist");
                assert_eq!(staged.records, store.hot);
                assert!(!store.manifest.segments.contains(&staged.segment_id));
                assert!(store.manifest.hot_deletes_pending.is_empty());
                for record in &staged.records {
                    assert_eq!(self.records.get(record), Some(&RefRecord::Hot));
                }
            }
            Phase::ManifestPublished | Phase::HotDeletePending | Phase::HotDeleted => {
                assert!(store.staged.is_none());
                assert!(!store.manifest.hot_deletes_pending.is_empty());
            }
            Phase::RewritePending | Phase::Clean => {
                assert!(store.staged.is_none());
                assert!(store.manifest.hot_deletes_pending.is_empty());
                assert!(store.hot.is_empty());
                assert!(
                    self.records
                        .values()
                        .all(|state| matches!(state, RefRecord::PublishedDeleted { .. }))
                );
            }
            Phase::Failed => {
                assert!(store.staged.is_none() || !store.manifest.segments.is_empty());
            }
        }
    }
}

/// Result of one deterministic simulation run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimResult {
    /// Seed used for the run.
    pub seed: u64,
    /// Tick budget of the run.
    pub ticks_max: u32,
    /// Phase reached at the end of the run.
    pub final_phase: Phase,
    /// First tick after faults stopped where the run converged.
    pub converged_tick: u32,
    /// Hash of every state and event trace seen during the run.
    pub trace_hash: u64,
    /// Acknowledged records created by the workload.
    pub records: u32,
    /// Compaction passes that reached clean.
    pub passes: u32,
    /// Crashes injected into active phases.
    pub crashes: u32,
    /// Retries executed after failures.
    pub retries: u32,
    /// Duplicate or replayed events attempted.
    pub duplicate_checks: u32,
    /// Stale manifest publish attempts rejected by the generation fence.
    pub stale_publish_checks: u32,
    /// Hot-delete attempts before manifest publish that were refused.
    pub early_delete_checks: u32,
    /// Unique hot keys deleted from the hot store.
    pub hot_delete_effects: u32,
}

struct Sim {
    seed: u64,
    rng: Rng,
    options: Options,
    lifecycle: Lifecycle,
    store: DurableStore,
    reference: Reference,
    history: Vec<Event>,
    retry_at_tick: Option<u32>,
    next_record_id: u32,
    crash_budget: u32,
    trace_hash: u64,
    records: u32,
    passes: u32,
    crashes: u32,
    retries: u32,
    duplicate_checks: u32,
    stale_publish_checks: u32,
    early_delete_checks: u32,
    hot_delete_effects: u32,
}

impl Sim {
    fn new(seed: u64, ticks_max: u32) -> Self {
        let mut option_rng = Rng::new(seed ^ 0xa5a5_5a5a_f0f0_0f0f);
        let options = Options::derive(&mut option_rng, ticks_max);
        let crash_budget = options.crash_budget;
        let rng = Rng::new(seed);
        let sim = Self {
            seed,
            rng,
            options,
            lifecycle: Lifecycle::new(),
            store: DurableStore::new(),
            reference: Reference::new(),
            history: Vec::with_capacity(MAX_EVENT_HISTORY),
            retry_at_tick: None,
            next_record_id: 1,
            crash_budget,
            trace_hash: FNV_OFFSET,
            records: 0,
            passes: 0,
            crashes: 0,
            retries: 0,
            duplicate_checks: 0,
            stale_publish_checks: 0,
            early_delete_checks: 0,
            hot_delete_effects: 0,
        };
        assert!(sim.history.capacity() <= MAX_EVENT_HISTORY);
        assert_eq!(sim.lifecycle.phase(), Phase::Idle);
        assert_eq!(sim.store.manifest.generation, 0);
        sim
    }

    fn hash_u64(&mut self, value: u64) {
        self.trace_hash = mix_hash(self.trace_hash, value);
        assert_ne!(self.trace_hash, 0);
    }

    fn hash_event(&mut self, tick: u32, event: Event, result: &Result<Phase, LifecycleError>) {
        let outcome = match result {
            Ok(phase) => 1 + u64::from(phase.code()),
            Err(error) => 100 + u64::from(error_code(*error)),
        };
        let header = (u64::from(tick) << 16) | u64::from(event.code());
        self.hash_u64(header);
        self.hash_u64(outcome);
        assert!(outcome != 0);
        assert!(u64::from(event.code()) <= u64::from(u8::MAX));
    }

    fn apply_event(&mut self, event: Event, tick: u32) -> Result<Phase, LifecycleError> {
        let before = self.lifecycle;
        let result = self.lifecycle.apply(event);
        self.hash_event(tick, event, &result);
        match result {
            Ok(phase) => {
                assert_eq!(self.lifecycle.phase(), phase);
                assert_eq!(self.lifecycle.transitions(), before.transitions() + 1);
                assert_ne!(self.lifecycle, before);
                Ok(phase)
            }
            Err(error) => {
                assert_eq!(
                    self.lifecycle, before,
                    "seed={} tick={tick}: rejected {event:?} mutated state",
                    self.seed
                );
                assert_eq!(self.lifecycle.transitions(), before.transitions());
                Err(error)
            }
        }
    }

    fn push_history(&mut self, event: Event) {
        assert!(self.history.len() <= MAX_EVENT_HISTORY);
        if self.history.len() == MAX_EVENT_HISTORY {
            self.history.remove(0);
        }
        self.history.push(event);
        assert!(self.history.len() <= MAX_EVENT_HISTORY);
        assert!(self.history.last() == Some(&event));
    }

    fn transition(&mut self, event: Event, tick: u32) {
        let before = self.lifecycle.phase();
        let result = self.apply_event(event, tick);
        assert!(
            result.is_ok(),
            "seed={} tick={tick}: driver event {event:?} failed: {result:?}",
            self.seed
        );
        let replayable = matches!(
            event,
            Event::PassStart
                | Event::SegmentStaged
                | Event::ManifestPublished
                | Event::HotDeleteBegin
                | Event::HotKeysDeleted
                | Event::TombstoneRewrite
                | Event::Complete
        );
        if replayable {
            self.push_history(event);
        }
        if event == Event::Complete && before != Phase::Clean {
            assert_eq!(self.lifecycle.phase(), Phase::Clean);
            self.passes += 1;
        }
    }

    fn maybe_arrive(&mut self, tick: u32) {
        if tick >= self.options.faults_stop_tick {
            return;
        }
        let phase = self.lifecycle.phase();
        let can_arrive = matches!(phase, Phase::Idle | Phase::Clean | Phase::Pending);
        if !can_arrive || self.records >= MAX_RECORDS {
            return;
        }
        let must_arrive = tick == 0 && self.records == 0;
        if !must_arrive && !self.rng.chance(self.options.arrival_percent) {
            return;
        }
        if matches!(phase, Phase::Idle | Phase::Clean) {
            self.history.clear();
        }
        let record = self.next_record_id;
        self.next_record_id += 1;
        assert!(record <= MAX_RECORDS);
        self.store.acknowledge(record);
        self.reference.acknowledge(record);
        self.records += 1;
        let result = self.apply_event(Event::SpanArrival, tick);
        assert!(
            result.is_ok(),
            "seed={} tick={tick}: span arrival failed: {result:?}",
            self.seed
        );
        assert_eq!(result, Ok(Phase::Pending));
        assert!(self.records > 0);
    }

    fn maybe_crash(&mut self, tick: u32) -> bool {
        let phase = self.lifecycle.phase();
        if phase == Phase::Failed || self.crash_budget == 0 {
            return false;
        }
        if !self.rng.chance(self.options.crash_percent) {
            return false;
        }
        let result = self.apply_event(Event::Crash, tick);
        assert_eq!(
            result,
            Ok(Phase::Failed),
            "seed={} tick={tick}: crash failed from {phase:?}",
            self.seed
        );
        self.crash_budget -= 1;
        self.crashes += 1;
        self.store.staged = None;
        self.history.clear();
        let backoff = self.rng.range(1, u64::from(self.options.backoff_max)) as u32;
        assert!((1..=MAX_BACKOFF_TICKS).contains(&backoff));
        self.retry_at_tick = Some(tick + backoff);
        true
    }

    fn maybe_stale_publish(&mut self, tick: u32) {
        if self.store.manifest_history.is_empty() {
            return;
        }
        if !self.rng.chance(self.options.stale_percent) {
            return;
        }
        let rejected = self
            .store
            .stale_publish_attempt(&mut self.rng, &mut self.reference);
        assert!(
            rejected,
            "seed={} tick={tick}: stale publish was not exercised",
            self.seed
        );
        self.stale_publish_checks += 1;
    }

    fn maybe_early_delete(&mut self, tick: u32) {
        let phase = self.lifecycle.phase();
        let before_publish = matches!(phase, Phase::Pending | Phase::Scan | Phase::SegmentStaged);
        if !before_publish || !self.rng.chance(self.options.early_delete_percent) {
            return;
        }
        let before = self.lifecycle;
        let result = self.apply_event(Event::HotKeysDeleted, tick);
        assert!(
            matches!(result, Err(LifecycleError::IllegalTransition { .. })),
            "seed={} tick={tick}: early hot delete was accepted: {result:?}",
            self.seed
        );
        assert_eq!(self.lifecycle, before);
        let hot_before = self.store.hot.clone();
        let world = self.store.delete_hot_for_pending(&mut self.reference);
        assert!(
            matches!(world, Err(StoreError::NoPendingDeletes)),
            "seed={} tick={tick}: store deleted hot keys before publish: {world:?}",
            self.seed
        );
        assert_eq!(self.store.hot, hot_before);
        self.early_delete_checks += 1;
    }

    fn maybe_duplicate(&mut self, tick: u32) {
        if self.history.is_empty() || !self.rng.chance(self.options.duplicate_percent) {
            return;
        }
        let index = self.rng.index(self.history.len());
        let event = self.history[index];
        let before = self.lifecycle;
        let result = self.apply_event(event, tick);
        match result {
            Ok(phase) => {
                let same_phase = phase == before.phase();
                let benign_clean_start = before.phase() == Phase::Clean
                    && event == Event::PassStart
                    && phase == Phase::Scan;
                assert!(
                    same_phase || benign_clean_start,
                    "seed={} tick={tick}: duplicate {event:?} moved phase from {:?} to {phase:?}",
                    self.seed,
                    before.phase()
                );
                assert!(self.lifecycle.pending_spans() >= before.pending_spans());
                if event == Event::HotKeysDeleted && same_phase {
                    let hot_before = self.store.hot.clone();
                    let summary = self
                        .store
                        .delete_hot_for_pending(&mut self.reference)
                        .expect("pending marker remains while hot delete is replayed");
                    assert_eq!(
                        summary.removed, 0,
                        "seed={} tick={tick}: duplicate hot delete removed records",
                        self.seed
                    );
                    assert_eq!(self.store.hot, hot_before);
                }
            }
            Err(error) => {
                assert!(
                    matches!(
                        error,
                        LifecycleError::IllegalTransition { .. }
                            | LifecycleError::PendingWork { .. }
                    ),
                    "seed={} tick={tick}: unexpected duplicate error {error:?}",
                    self.seed
                );
                assert_eq!(self.lifecycle, before);
            }
        }
        self.duplicate_checks += 1;
        assert!(self.duplicate_checks <= tick + 1);
    }

    fn maybe_inject_fault(&mut self, tick: u32) -> bool {
        if tick >= self.options.faults_stop_tick {
            return false;
        }
        if self.lifecycle.phase() == Phase::Failed {
            return false;
        }
        if self.maybe_crash(tick) {
            return true;
        }
        self.maybe_stale_publish(tick);
        self.maybe_early_delete(tick);
        self.maybe_duplicate(tick);
        false
    }

    fn advance(&mut self, tick: u32) {
        let phase = self.lifecycle.phase();
        match phase {
            Phase::Idle | Phase::Clean => {
                assert_eq!(self.lifecycle.pending_spans(), 0);
                assert!(self.store.hot.is_empty());
            }
            Phase::Pending => self.transition(Event::PassStart, tick),
            Phase::Scan => {
                if self.store.hot.is_empty() {
                    self.transition(Event::Complete, tick);
                } else {
                    let segment_id = self.store.manifest.next_segment_id();
                    let records = self.store.hot.clone();
                    self.store.stage(segment_id, records);
                    self.transition(Event::SegmentStaged, tick);
                }
            }
            Phase::SegmentStaged => {
                let generation = self.store.manifest.generation;
                let result = self.store.publish_staged(generation, &mut self.reference);
                assert!(
                    result.is_ok(),
                    "seed={} tick={tick}: publish failed: {result:?}",
                    self.seed
                );
                self.transition(Event::ManifestPublished, tick);
            }
            Phase::ManifestPublished => self.transition(Event::HotDeleteBegin, tick),
            Phase::HotDeletePending => {
                let summary = self
                    .store
                    .delete_hot_for_pending(&mut self.reference)
                    .expect("pending marker exists in hot_delete_pending");
                assert!(summary.processed > 0);
                self.hot_delete_effects += summary.removed;
                self.transition(Event::HotKeysDeleted, tick);
            }
            Phase::HotDeleted => {
                let generation = self.store.manifest.generation;
                let result = self.store.clear_pending(generation, &mut self.reference);
                assert!(
                    result.is_ok(),
                    "seed={} tick={tick}: clear pending failed: {result:?}",
                    self.seed
                );
                self.transition(Event::TombstoneRewrite, tick);
            }
            Phase::RewritePending => self.transition(Event::Complete, tick),
            Phase::Failed => {
                let retry_at = self.retry_at_tick.expect("failed phase has a retry tick");
                if tick >= retry_at {
                    self.transition(Event::Retry, tick);
                    self.retry_at_tick = None;
                    self.retries += 1;
                    assert!(self.retries <= self.crashes);
                }
            }
        }
    }

    fn step(&mut self, tick: u32) {
        self.maybe_arrive(tick);
        if !self.maybe_inject_fault(tick) {
            self.advance(tick);
        }
        self.check_safety(tick);
        self.hash_tick(tick);
    }

    fn check_safety(&self, tick: u32) {
        self.lifecycle.assert_invariants();
        self.reference.check(&self.store, &self.lifecycle);
        assert_eq!(
            self.store.manifest.generation, self.reference.generation,
            "seed={} tick={tick}: generation diverged",
            self.seed
        );
        if let Some(staged) = &self.store.staged {
            assert!(!self.store.manifest.segments.contains(&staged.segment_id));
            assert_eq!(
                staged.segment_id,
                self.store.manifest.highest_segment_number + 1
            );
        }
        if self.lifecycle.phase().is_quiescent() {
            assert!(self.store.hot.is_empty());
            assert!(self.store.staged.is_none());
        }
        assert!(self.next_record_id <= MAX_RECORDS + 1);
    }

    fn hash_tick(&mut self, tick: u32) {
        let mut hash = self.trace_hash;
        let phase = self.lifecycle.phase();
        hash = mix_hash(hash, u64::from(tick));
        hash = mix_hash(hash, u64::from(phase.code()));
        hash = mix_hash(hash, u64::from(self.lifecycle.pending_spans()));
        hash = mix_hash(hash, u64::from(self.lifecycle.transitions()));
        hash = mix_hash(hash, u64::from(self.lifecycle.retries()));
        hash = mix_hash(hash, self.store.manifest.generation);
        hash = mix_hash(hash, self.store.manifest.segments.len() as u64);
        hash = mix_hash(hash, self.store.manifest.hot_deletes_pending.len() as u64);
        for record in &self.store.hot {
            hash = mix_hash(hash, u64::from(*record));
        }
        for segment_id in &self.store.manifest.segments {
            hash = mix_hash(hash, u64::from(*segment_id));
        }
        for (record, state) in &self.reference.records {
            let packed = (u64::from(*record) << 8) | u64::from(state.code());
            hash = mix_hash(hash, packed);
        }
        assert_ne!(hash, 0);
        self.trace_hash = hash;
    }

    fn is_converged(&self) -> bool {
        let converged = self.lifecycle.phase().is_quiescent()
            && self.store.hot.is_empty()
            && self.store.staged.is_none()
            && self.store.manifest.hot_deletes_pending.is_empty();
        if converged {
            assert_eq!(self.lifecycle.pending_spans(), 0);
            assert!(self.store.manifest.hot_deletes_pending.is_empty());
        } else {
            assert!(self.retry_at_tick.is_some() || !self.lifecycle.phase().is_quiescent());
        }
        converged
    }

    fn finish(self, converged_tick: Option<u32>) -> SimResult {
        let phase = self.lifecycle.phase();
        assert!(
            phase.is_quiescent(),
            "seed={}: ended in {phase:?}",
            self.seed
        );
        assert_eq!(self.store.manifest.generation, self.reference.generation);
        let converged_tick = converged_tick.expect("simulation converged");
        assert!(converged_tick <= self.options.ticks_max);
        assert!(converged_tick >= self.options.faults_stop_tick);
        SimResult {
            seed: self.seed,
            ticks_max: self.options.ticks_max,
            final_phase: phase,
            converged_tick,
            trace_hash: self.trace_hash,
            records: self.records,
            passes: self.passes,
            crashes: self.crashes,
            retries: self.retries,
            duplicate_checks: self.duplicate_checks,
            stale_publish_checks: self.stale_publish_checks,
            early_delete_checks: self.early_delete_checks,
            hot_delete_effects: self.hot_delete_effects,
        }
    }
}

fn error_code(error: LifecycleError) -> u8 {
    let code = match error {
        LifecycleError::IllegalTransition { .. } => 1,
        LifecycleError::PendingWork { .. } => 2,
        LifecycleError::PendingLimit { .. } => 3,
        LifecycleError::RetryLimit { .. } => 4,
        LifecycleError::StepLimit { .. } => 5,
    };
    assert!((1..=5).contains(&code));
    code
}

fn mix_hash(hash: u64, value: u64) -> u64 {
    let mixed = hash ^ value;
    let result = mixed.wrapping_mul(FNV_PRIME);
    assert_ne!(result, 0);
    assert_ne!(result, FNV_OFFSET);
    result
}

/// Runs one seed and asserts safety and liveness at every tick.
///
/// Panics with the seed when a safety check, liveness bound, or invariant
/// fails.
pub fn run_seed(seed: u64, ticks_max: u32) -> SimResult {
    assert!(
        (MIN_TICKS..=MAX_TICKS).contains(&ticks_max),
        "ticks_max {ticks_max} is outside {MIN_TICKS}..={MAX_TICKS}"
    );
    let mut sim = Sim::new(seed, ticks_max);
    sim.lifecycle.assert_invariants();
    assert!(sim.options.faults_stop_tick + LIVENESS_WINDOW_TICKS <= ticks_max);
    let mut converged_tick = None;
    for tick in 0..ticks_max {
        sim.step(tick);
        let healed = tick >= sim.options.faults_stop_tick;
        if healed && sim.is_converged() && converged_tick.is_none() {
            converged_tick = Some(tick);
            let elapsed = tick - sim.options.faults_stop_tick;
            assert!(
                elapsed <= LIVENESS_WINDOW_TICKS,
                "seed={seed} tick={tick}: convergence took {elapsed} ticks after healing"
            );
        }
    }
    let result = sim.finish(converged_tick);
    assert!(
        result.converged_tick <= result.ticks_max,
        "seed={seed} did not converge in {} ticks",
        result.ticks_max
    );
    assert!(result.records > 0, "seed={seed} did no work");
    assert!(result.passes > 0, "seed={seed} ran no pass");
    assert!(
        result.hot_delete_effects > 0,
        "seed={seed} deleted no hot keys"
    );
    assert!(
        sim_metric_check(&result),
        "seed={seed} metric bounds failed"
    );
    result
}

fn sim_metric_check(result: &SimResult) -> bool {
    let consistent = result.retries <= result.crashes
        && result.crashes <= MAX_CRASHES_PER_RUN
        && result.early_delete_checks <= result.ticks_max
        && result.duplicate_checks <= result.ticks_max
        && result.stale_publish_checks <= result.ticks_max;
    assert!(consistent, "metrics out of bounds");
    assert!(result.trace_hash != 0);
    consistent
}

/// Runs one seed under a panic guard that prints the seed and tick budget on
/// any safety, liveness, or determinism failure.
pub fn run_checked(seed: u64, ticks_max: u32) -> SimResult {
    let outcome =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run_seed(seed, ticks_max)));
    match outcome {
        Ok(result) => result,
        Err(payload) => {
            eprintln!("lifecycle DST failed: seed={seed} ticks_max={ticks_max}");
            std::panic::resume_unwind(payload);
        }
    }
}

/// Runs one seed twice and requires identical results and trace hashes.
///
/// Panics with the seed when the two runs differ.
pub fn run_seed_twice(seed: u64, ticks_max: u32) -> SimResult {
    let first = run_checked(seed, ticks_max);
    let second = run_checked(seed, ticks_max);
    assert_eq!(
        first.trace_hash, second.trace_hash,
        "seed={seed} is non-deterministic: trace hashes differ"
    );
    assert_eq!(
        first, second,
        "seed={seed} is non-deterministic: results differ"
    );
    assert_eq!(first.seed, seed);
    first
}
