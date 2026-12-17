//! What must be stored: the harness's own record of every write the server
//! acknowledged, and the rules for the one request a kill cuts off.
//!
//! A write is *recognised* once the server answered 200 for it. The request
//! in flight when the server dies is *in doubt*: the server may have stored
//! it or not. After the restart the harness reads the traces the request
//! touched once, adopts what it finds, and from then on that outcome is as
//! binding as an acknowledgement: a span found stored must stay, a span
//! found absent must stay absent until the harness sends it again.

use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};
use tracelake_core::Span;

use crate::check::{Absence, ExpectedRow, Fetched, Invariant, Violation, status_name};
use crate::spans::{Family, Namespace};

/// The expected content of one namespace.
#[derive(Debug, Clone, PartialEq)]
pub struct NamespaceModel {
    pub namespace: Namespace,
    /// Live traces: trace id, then span id, then the span as the server must
    /// return it.
    pub live: BTreeMap<String, BTreeMap<String, Span>>,
    /// Traces removed by DELETE or retention. They must answer 404 for the
    /// rest of the run, and the harness never writes to them again: a later
    /// write of a deleted id is a new write that may legitimately show up.
    pub gone: BTreeSet<String>,
    /// Every trace id the harness ever sent a span of.
    pub sent: BTreeSet<String>,
    /// Whether `GET /v1/namespaces` may report more spans than are live: a
    /// span id was written again (see "List namespaces" in `docs/api.md`).
    pub count_may_exceed: bool,
}

impl NamespaceModel {
    /// An empty namespace.
    pub fn new(namespace: Namespace) -> Self {
        Self {
            namespace,
            live: BTreeMap::new(),
            gone: BTreeSet::new(),
            sent: BTreeSet::new(),
            count_may_exceed: false,
        }
    }

    /// The spans of a batch the harness may send: those whose trace was not
    /// deleted.
    pub fn writable(&self, spans: &[Span]) -> Vec<Span> {
        spans
            .iter()
            .filter(|span| !self.gone.contains(&span.trace_id))
            .cloned()
            .collect()
    }

    /// Records an acknowledged write: each span is now the expected version
    /// of its span id.
    pub fn apply_write(&mut self, spans: &[Span], family: Family) {
        for span in spans {
            self.store(span, family);
        }
    }

    fn store(&mut self, span: &Span, family: Family) {
        self.sent.insert(span.trace_id.clone());
        let trace = self.live.entry(span.trace_id.clone()).or_default();
        if let Some(previous) = trace.get(&span.span_id) {
            // An identical OTLP export writes nothing; every other repeated
            // write of a span id may leave a second counted copy.
            if family == Family::Json || previous != span {
                self.count_may_exceed = true;
            }
        }
        trace.insert(span.span_id.clone(), span.clone());
    }

    /// Records an acknowledged delete of one trace.
    pub fn apply_delete(&mut self, trace_id: &str) {
        self.live.remove(trace_id);
        self.gone.insert(trace_id.to_string());
        self.sent.insert(trace_id.to_string());
    }

    /// The live traces a retention run with this cutoff must delete: those
    /// whose latest span starts before it.
    pub fn retention_candidates(&self, before: DateTime<Utc>) -> Vec<String> {
        self.live
            .iter()
            .filter(|(_, spans)| spans.values().all(|span| span.start_time < before))
            .map(|(trace_id, _)| trace_id.clone())
            .collect()
    }

    /// Number of live spans.
    pub fn live_spans(&self) -> u64 {
        self.live.values().map(|spans| spans.len() as u64).sum()
    }

    /// The search row every live trace must have.
    pub fn expected_rows(&self) -> BTreeMap<String, ExpectedRow> {
        self.live
            .iter()
            .map(|(trace_id, spans)| (trace_id.clone(), ExpectedRow::of(spans.values())))
            .collect()
    }

    /// Live spans per trace id, as an aggregation grouped by trace must
    /// count them.
    pub fn spans_per_trace(&self) -> BTreeMap<String, u64> {
        self.live
            .iter()
            .map(|(trace_id, spans)| (trace_id.clone(), spans.len() as u64))
            .collect()
    }

    /// Live spans per status name.
    pub fn spans_per_status(&self) -> BTreeMap<String, u64> {
        let mut counts = BTreeMap::new();
        for span in self.live.values().flat_map(BTreeMap::values) {
            *counts
                .entry(status_name(&span.status).to_string())
                .or_default() += 1;
        }
        counts
    }

    /// Every trace id that must answer 404, with the reason.
    pub fn absent(&self) -> Vec<(String, Absence)> {
        self.sent
            .iter()
            .filter(|trace_id| !self.live.contains_key(*trace_id))
            .map(|trace_id| {
                let why = if self.gone.contains(trace_id) {
                    Absence::Deleted
                } else {
                    Absence::NeverStored
                };
                (trace_id.clone(), why)
            })
            .collect()
    }
}

/// The request that was in flight when the server died.
#[derive(Debug, Clone, PartialEq)]
pub enum InDoubt {
    /// A span batch, through either route.
    Write {
        namespace: usize,
        family: Family,
        spans: Vec<Span>,
    },
    /// `DELETE` of one trace.
    Delete { namespace: usize, trace_id: String },
    /// `POST /v1/retention`; `candidates` are the live traces it had to
    /// delete.
    Retention {
        namespace: usize,
        before: DateTime<Utc>,
        candidates: Vec<String>,
        /// Whether the run is one atomic write that takes all of its
        /// candidates or none. False only for a server from before
        /// retention covered compacted traces, where `candidates` is every
        /// live trace and each may be gone or not.
        atomic: bool,
    },
}

impl InDoubt {
    /// Index of the namespace the request wrote to.
    pub fn namespace(&self) -> usize {
        match self {
            InDoubt::Write { namespace, .. }
            | InDoubt::Delete { namespace, .. }
            | InDoubt::Retention { namespace, .. } => *namespace,
        }
    }

    /// The trace ids whose state after the restart settles the request.
    pub fn traces(&self) -> BTreeSet<String> {
        match self {
            InDoubt::Write { spans, .. } => {
                spans.iter().map(|span| span.trace_id.clone()).collect()
            }
            InDoubt::Delete { trace_id, .. } => [trace_id.clone()].into(),
            InDoubt::Retention { candidates, .. } => candidates.iter().cloned().collect(),
        }
    }
}

/// What the one read after the restart showed about an in-doubt request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settled {
    /// Spans, or traces for a delete or retention, on which the request
    /// took effect.
    pub applied: usize,
    /// Spans or traces it left untouched.
    pub not_applied: usize,
    pub violations: Vec<Violation>,
}

impl NamespaceModel {
    /// Settles an in-doubt request from the traces read after the restart
    /// (`fetched` holds every id of [`InDoubt::traces`]) and adopts the
    /// outcome.
    pub fn settle(&mut self, in_doubt: &InDoubt, fetched: &BTreeMap<String, Fetched>) -> Settled {
        match in_doubt {
            InDoubt::Write { spans, family, .. } => self.settle_write(spans, *family, fetched),
            InDoubt::Delete { trace_id, .. } => {
                let mut settled = Settled::default();
                self.settle_delete(trace_id, fetched, &mut settled);
                settled
            }
            InDoubt::Retention {
                candidates, atomic, ..
            } => self.settle_retention(candidates, *atomic, fetched),
        }
    }

    /// Each span of the batch is either stored exactly as sent, or not
    /// stored: then the version acknowledged before, if any, must still be
    /// there (the ordinary check of the trace verifies that).
    fn settle_write(
        &mut self,
        spans: &[Span],
        family: Family,
        fetched: &BTreeMap<String, Fetched>,
    ) -> Settled {
        let mut settled = Settled::default();
        for span in spans {
            self.sent.insert(span.trace_id.clone());
            let found = fetched
                .get(&span.trace_id)
                .and_then(|trace| trace.span(&span.span_id));
            let previous = self
                .live
                .get(&span.trace_id)
                .and_then(|trace| trace.get(&span.span_id));
            match found {
                Some(found) if found == span => {
                    // Identical to the acknowledged version as well: the
                    // write changed nothing either way.
                    if previous != Some(span) {
                        self.store(span, family);
                    } else if family == Family::Json {
                        // A repeated JSON write that may have been stored:
                        // the server may count its key a second time.
                        self.count_may_exceed = true;
                    }
                    settled.applied += 1;
                }
                Some(found) if previous == Some(found) => settled.not_applied += 1,
                Some(found) => {
                    settled.violations.push(self.neither_version(span, found));
                    // Expect what was sent from here on, so that the same
                    // difference is not reported again as a different one.
                    self.store(span, family);
                    settled.applied += 1;
                }
                None => settled.not_applied += 1,
            }
        }
        settled
    }

    fn neither_version(&self, sent: &Span, found: &Span) -> Violation {
        Violation::of_span(
            Invariant::InDoubt,
            &self.namespace,
            &sent.trace_id,
            &sent.span_id,
            format!(
                "the write that got no answer (cut off by a kill, or abandoned by the harness) left a span that is neither what was sent nor what was stored before: {}",
                crate::check::span_difference(sent, found)
            ),
        )
    }

    /// A delete took effect entirely (404) or not at all (the trace is still
    /// there, which the ordinary check then compares span by span).
    fn settle_delete(
        &mut self,
        trace_id: &str,
        fetched: &BTreeMap<String, Fetched>,
        settled: &mut Settled,
    ) {
        let still_there = matches!(fetched.get(trace_id), Some(Fetched::Found(_)));
        if still_there && self.live.contains_key(trace_id) {
            settled.not_applied += 1;
            return;
        }
        // Gone, or a trace that was never stored: either way the harness
        // must not write this id again, because a tombstone may exist.
        self.apply_delete(trace_id);
        settled.applied += 1;
    }

    /// Retention is one atomic write: all of its traces are gone or none.
    fn settle_retention(
        &mut self,
        candidates: &[String],
        atomic: bool,
        fetched: &BTreeMap<String, Fetched>,
    ) -> Settled {
        let mut settled = Settled::default();
        for trace_id in candidates {
            self.settle_delete(trace_id, fetched, &mut settled);
        }
        if atomic && settled.applied > 0 && settled.not_applied > 0 {
            settled.violations.push(Violation::of_namespace(
                Invariant::InDoubt,
                &self.namespace,
                format!(
                    "the retention run that got no answer (cut off by a kill, or abandoned by the harness) deleted {} of its {} traces; it is one atomic write and must delete all or none",
                    settled.applied,
                    candidates.len()
                ),
            ));
        }
        settled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;
    use crate::spans::{BASE_TIME_NS, Seat, TRACE_SLOT_NS, json_span, revised, trace_id};
    use tracelake_core::Trace;

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "alpha".to_string(),
        }
    }

    fn spans_of(trace_no: u32, count: u32) -> Vec<Span> {
        let namespace = namespace();
        let id = trace_id(1, 0, trace_no);
        let mut rng = Rng::new(u64::from(trace_no));
        (1..=count)
            .map(|span_no| {
                let seat = Seat {
                    namespace: &namespace,
                    trace_id: &id,
                    trace_no,
                    span_no,
                    start_ns: BASE_TIME_NS
                        + i64::from(trace_no) * TRACE_SLOT_NS
                        + i64::from(span_no),
                };
                json_span(&mut rng, &seat)
            })
            .collect()
    }

    fn found(spans: &[Span]) -> Fetched {
        Fetched::Found(Trace {
            tenant_id: spans[0].tenant_id.clone(),
            namespace: spans[0].namespace.clone(),
            trace_id: spans[0].trace_id.clone(),
            spans: spans.to_vec(),
        })
    }

    fn write(spans: &[Span]) -> InDoubt {
        InDoubt::Write {
            namespace: 0,
            family: Family::Json,
            spans: spans.to_vec(),
        }
    }

    #[test]
    fn acknowledged_writes_become_the_expected_content() {
        let mut model = NamespaceModel::new(namespace());
        let spans = spans_of(1, 3);
        model.apply_write(&spans, Family::Json);
        assert_eq!(model.live_spans(), 3);
        assert_eq!(model.expected_rows()[&spans[0].trace_id].span_count, 3);
        assert!(!model.count_may_exceed);
        assert!(model.absent().is_empty());
    }

    #[test]
    fn a_repeated_json_write_makes_the_namespace_count_inexact() {
        let mut model = NamespaceModel::new(namespace());
        let spans = spans_of(1, 2);
        model.apply_write(&spans, Family::Otlp);
        model.apply_write(&spans, Family::Otlp);
        assert!(
            !model.count_may_exceed,
            "an identical OTLP export writes nothing"
        );
        model.apply_write(&spans, Family::Json);
        assert!(model.count_may_exceed);
        assert_eq!(model.live_spans(), 2);
    }

    #[test]
    fn a_deleted_trace_is_absent_and_no_longer_writable() {
        let mut model = NamespaceModel::new(namespace());
        let kept = spans_of(1, 2);
        let deleted = spans_of(2, 2);
        model.apply_write(&kept, Family::Json);
        model.apply_write(&deleted, Family::Json);
        model.apply_delete(&deleted[0].trace_id);

        assert_eq!(
            model.absent(),
            vec![(deleted[0].trace_id.clone(), Absence::Deleted)]
        );
        let mut batch = kept.clone();
        batch.extend(deleted.clone());
        assert_eq!(model.writable(&batch), kept);
    }

    #[test]
    fn retention_takes_the_traces_whose_latest_span_is_before_the_cutoff() {
        let mut model = NamespaceModel::new(namespace());
        let old = spans_of(1, 2);
        let mut rescued = spans_of(2, 2);
        let new = spans_of(9, 2);
        // A late span moves trace 2 behind the cutoff.
        rescued[1].start_time = new[0].start_time;
        for spans in [&old, &rescued, &new] {
            model.apply_write(spans, Family::Json);
        }
        let cutoff = DateTime::from_timestamp_nanos(BASE_TIME_NS + 5 * TRACE_SLOT_NS);
        assert_eq!(
            model.retention_candidates(cutoff),
            vec![old[0].trace_id.clone()]
        );
    }

    #[test]
    fn an_in_doubt_write_is_adopted_span_by_span() {
        let mut model = NamespaceModel::new(namespace());
        let spans = spans_of(1, 3);
        let fetched = [(spans[0].trace_id.clone(), found(&spans[..2]))].into();
        let settled = model.settle(&write(&spans), &fetched);
        assert_eq!((settled.applied, settled.not_applied), (2, 1));
        assert!(settled.violations.is_empty());
        assert_eq!(
            model.live_spans(),
            2,
            "the span that was not stored must stay absent"
        );
    }

    #[test]
    fn an_in_doubt_write_that_stored_nothing_leaves_a_trace_that_must_stay_absent() {
        let mut model = NamespaceModel::new(namespace());
        let spans = spans_of(1, 2);
        let fetched = [(spans[0].trace_id.clone(), Fetched::Missing)].into();
        let settled = model.settle(&write(&spans), &fetched);
        assert_eq!((settled.applied, settled.not_applied), (0, 2));
        assert_eq!(
            model.absent(),
            vec![(spans[0].trace_id.clone(), Absence::NeverStored)]
        );

        // Sent again and acknowledged, it is recognised like any write.
        model.apply_write(&spans, Family::Json);
        assert_eq!(model.live_spans(), 2);
        assert!(model.absent().is_empty());
        assert!(!model.count_may_exceed);
    }

    #[test]
    fn an_in_doubt_update_leaves_the_old_or_the_new_version() {
        let spans = spans_of(1, 2);
        let mut rng = Rng::new(4);
        let newer = revised(&mut rng, &spans[0], Family::Json, 1);

        let mut model = NamespaceModel::new(namespace());
        model.apply_write(&spans, Family::Json);
        let kept_old = [(spans[0].trace_id.clone(), found(&spans))].into();
        let settled = model.settle(&write(std::slice::from_ref(&newer)), &kept_old);
        assert_eq!((settled.applied, settled.not_applied), (0, 1));
        assert_eq!(model.live[&spans[0].trace_id][&spans[0].span_id], spans[0]);

        let took_new = [(
            spans[0].trace_id.clone(),
            found(&[newer.clone(), spans[1].clone()]),
        )]
        .into();
        let settled = model.settle(&write(std::slice::from_ref(&newer)), &took_new);
        assert_eq!((settled.applied, settled.not_applied), (1, 0));
        assert_eq!(model.live[&spans[0].trace_id][&spans[0].span_id], newer);
        assert!(model.count_may_exceed);
    }

    #[test]
    fn an_in_doubt_write_that_left_a_third_version_is_a_violation() {
        let spans = spans_of(1, 1);
        let mut damaged = spans[0].clone();
        damaged.name = "half written".to_string();
        let mut model = NamespaceModel::new(namespace());
        let fetched = [(spans[0].trace_id.clone(), found(&[damaged]))].into();
        let settled = model.settle(&write(&spans), &fetched);
        assert_eq!(settled.violations.len(), 1);
        assert_eq!(settled.violations[0].invariant, Invariant::InDoubt);
        assert!(settled.violations[0].detail.contains("half written"));
    }

    #[test]
    fn an_in_doubt_delete_is_adopted_as_found() {
        let spans = spans_of(1, 2);
        let delete = InDoubt::Delete {
            namespace: 0,
            trace_id: spans[0].trace_id.clone(),
        };

        let mut model = NamespaceModel::new(namespace());
        model.apply_write(&spans, Family::Json);
        let survived = [(spans[0].trace_id.clone(), found(&spans))].into();
        assert_eq!(model.settle(&delete, &survived).not_applied, 1);
        assert_eq!(model.live_spans(), 2);

        let gone = [(spans[0].trace_id.clone(), Fetched::Missing)].into();
        assert_eq!(model.settle(&delete, &gone).applied, 1);
        assert_eq!(
            model.absent(),
            vec![(spans[0].trace_id.clone(), Absence::Deleted)]
        );
    }

    #[test]
    fn an_in_doubt_retention_must_take_all_of_its_traces_or_none() {
        let first = spans_of(1, 1);
        let second = spans_of(2, 1);
        let mut model = NamespaceModel::new(namespace());
        model.apply_write(&first, Family::Json);
        model.apply_write(&second, Family::Json);
        let retention = |atomic| InDoubt::Retention {
            namespace: 0,
            before: DateTime::from_timestamp_nanos(BASE_TIME_NS + 5 * TRACE_SLOT_NS),
            candidates: vec![first[0].trace_id.clone(), second[0].trace_id.clone()],
            atomic,
        };

        let half = [
            (first[0].trace_id.clone(), Fetched::Missing),
            (second[0].trace_id.clone(), found(&second)),
        ]
        .into();
        let settled = model.clone().settle(&retention(true), &half);
        assert_eq!(settled.violations.len(), 1);
        assert_eq!(settled.violations[0].invariant, Invariant::InDoubt);

        // A server whose retention is not one write over all of them may
        // take some.
        let settled = model.clone().settle(&retention(false), &half);
        assert!(settled.violations.is_empty());
        assert_eq!((settled.applied, settled.not_applied), (1, 1));

        let all = [
            (first[0].trace_id.clone(), Fetched::Missing),
            (second[0].trace_id.clone(), Fetched::Missing),
        ]
        .into();
        let settled = model.settle(&retention(true), &all);
        assert!(settled.violations.is_empty());
        assert_eq!(settled.applied, 2);
        assert_eq!(model.live_spans(), 0);
    }
}
