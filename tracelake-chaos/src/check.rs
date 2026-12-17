//! The invariants, as pure functions over what the server answered.
//!
//! Each function compares an answer with what the model says must be there
//! and returns one [`Violation`] per difference, so the checkers can be
//! tested with made-up answers (a missing span, a changed span, a duplicate,
//! a resurrected trace, a wrong count) without a server.

use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use tracelake_core::{Span, SpanStatus, Trace};

use crate::spans::Namespace;

/// Longest value shown in a violation's detail.
const MAX_SHOWN_CHARS: usize = 160;

/// The invariant a violation breaks. The letters are those of
/// `docs/chaos.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Invariant {
    /// (a) Every recognised span is returned by a trace fetch, identical,
    /// and nothing else is.
    RecognisedSpans,
    /// (b) No span id twice in a trace, no trace twice in a search, every
    /// span counted once by aggregation.
    NoDuplicates,
    /// (c) A deleted or expired trace never comes back.
    DeletedStaysDeleted,
    /// (d) Every manifest on disk is well-formed and every file it names
    /// exists with the recorded size and checksum.
    Manifest,
    /// (e) Search and aggregation show exactly the live traces and spans.
    Counts,
    /// The server came back and answered: no unexpected exit, no 5xx other
    /// than the documented temporary ones, no hung request.
    Availability,
    /// The request in flight at a kill left something that is neither its
    /// full effect nor none of it, or its outcome changed later.
    InDoubt,
    /// A retention run deletes exactly the traces whose latest span starts
    /// before its cutoff.
    Retention,
    /// After the final compaction nothing is left half done.
    Settled,
    /// Unreferenced files under `segments/` are removed after the grace
    /// period, and nothing else is.
    Orphans,
    /// Of two compactors on one directory only one ever publishes.
    OneCompactor,
    /// A hot span that cannot be read neither stops the server nor is
    /// destroyed: it is kept in the quarantine, byte for byte.
    UnreadableSpans,
    /// A crash-point run whose server never reached its crash point. This is
    /// a defect of the harness's plan, not of the server.
    FailpointNotReached,
    /// The harness could not do its own work (a file it could not write, a
    /// span it could not encode).
    Harness,
}

impl Invariant {
    /// One line saying what the invariant demands, for the report.
    pub fn describe(self) -> &'static str {
        match self {
            Invariant::RecognisedSpans => {
                "every recognised span can be retrieved and is identical; nothing else is returned"
            }
            Invariant::NoDuplicates => "no duplicate spans in retrieval, search, or aggregation",
            Invariant::DeletedStaysDeleted => "previously deleted traces are permanently deleted",
            Invariant::Manifest => {
                "the manifest is correctly formatted and all files it references exist"
            }
            Invariant::Counts => "search and aggregation show the right count of recognised spans",
            Invariant::Availability => "the server restarts and answers after every kill",
            Invariant::InDoubt => {
                "a request that got no answer (cut off by a kill, or abandoned) took effect entirely or not at all, and stays so"
            }
            Invariant::Retention => {
                "a retention run deletes exactly the traces whose latest span starts before the cutoff"
            }
            Invariant::Settled => "after the final compaction nothing is left half done",
            Invariant::Orphans => {
                "unreferenced files in segments/ are removed after the grace period, nothing else"
            }
            Invariant::OneCompactor => "of two compactors in one directory only one ever publishes",
            Invariant::UnreadableSpans => {
                "an unreadable hot span does not stop the server and is kept, not destroyed"
            }
            Invariant::FailpointNotReached => {
                "the plan of a crash-point run reaches its crash point (harness defect otherwise)"
            }
            Invariant::Harness => "the harness can do its own work",
        }
    }
}

/// One broken invariant, with what is needed to look for the cause.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Violation {
    pub invariant: Invariant,
    /// `tenant/namespace`, when the violation belongs to one.
    pub namespace: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    /// Expected against found, in words.
    pub detail: String,
    /// Whether the same difference was still there when the check was
    /// repeated a moment later: `false` means a read saw a state that did
    /// not last (it still fails the run), `None` that it was not repeated.
    pub persistent: Option<bool>,
}

impl Violation {
    /// A violation that belongs to no namespace.
    pub fn general(invariant: Invariant, detail: impl Into<String>) -> Self {
        Self {
            invariant,
            namespace: None,
            trace_id: None,
            span_id: None,
            detail: detail.into(),
            persistent: None,
        }
    }

    /// A violation in one namespace.
    pub fn of_namespace(
        invariant: Invariant,
        namespace: &Namespace,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            namespace: Some(namespace.path()),
            ..Self::general(invariant, detail)
        }
    }

    /// A violation about one trace.
    pub fn of_trace(
        invariant: Invariant,
        namespace: &Namespace,
        trace_id: &str,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            trace_id: Some(trace_id.to_string()),
            ..Self::of_namespace(invariant, namespace, detail)
        }
    }

    /// A violation about one span.
    pub fn of_span(
        invariant: Invariant,
        namespace: &Namespace,
        trace_id: &str,
        span_id: &str,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            span_id: Some(span_id.to_string()),
            ..Self::of_trace(invariant, namespace, trace_id, detail)
        }
    }

    /// Whether `other` reports the same difference (the flag aside).
    pub fn same_finding(&self, other: &Violation) -> bool {
        self.invariant == other.invariant
            && self.namespace == other.namespace
            && self.trace_id == other.trace_id
            && self.span_id == other.span_id
            && self.detail == other.detail
    }
}

/// Marks each violation of a first check as persistent when a second check
/// found it again, and adds what only the second check found.
pub fn classify_by_second_look(first: Vec<Violation>, second: Vec<Violation>) -> Vec<Violation> {
    let mut classified: Vec<Violation> = first
        .into_iter()
        .map(|mut violation| {
            let again = second.iter().any(|other| other.same_finding(&violation));
            violation.persistent = Some(again);
            violation
        })
        .collect();
    for violation in second {
        if !classified
            .iter()
            .any(|known| known.same_finding(&violation))
        {
            classified.push(violation);
        }
    }
    classified
}

/// The answer to `GET /v1/traces/{tenant}/{namespace}/{trace_id}`.
#[derive(Debug, Clone, PartialEq)]
pub enum Fetched {
    /// 404.
    Missing,
    /// 200 with this body.
    Found(Trace),
}

impl Fetched {
    /// The spans of the answer; none for a 404.
    pub fn spans(&self) -> &[Span] {
        match self {
            Fetched::Missing => &[],
            Fetched::Found(trace) => &trace.spans,
        }
    }

    /// The first returned span with this id.
    pub fn span(&self, span_id: &str) -> Option<&Span> {
        self.spans().iter().find(|span| span.span_id == span_id)
    }
}

/// Why a trace id must answer 404.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Absence {
    /// An acknowledged DELETE or retention removed it, or it was found gone
    /// after one that a kill cut off.
    Deleted,
    /// Its only writes got no answer (cut off by a kill, or abandoned) and
    /// were found not stored.
    NeverStored,
}

/// One trace of one namespace, as the place a violation is reported at.
#[derive(Clone, Copy)]
struct Place<'a> {
    namespace: &'a Namespace,
    trace_id: &'a str,
}

impl Place<'_> {
    fn trace(&self, invariant: Invariant, detail: impl Into<String>) -> Violation {
        Violation::of_trace(invariant, self.namespace, self.trace_id, detail)
    }

    fn span(&self, invariant: Invariant, span_id: &str, detail: impl Into<String>) -> Violation {
        Violation::of_span(invariant, self.namespace, self.trace_id, span_id, detail)
    }
}

/// Invariants a and b for one live trace: every expected span is there and
/// identical, no other span is, no span id is returned twice, and the spans
/// come sorted by start time as `docs/api.md` promises.
pub fn check_trace(
    namespace: &Namespace,
    trace_id: &str,
    expected: &BTreeMap<String, Span>,
    fetched: &Fetched,
) -> Vec<Violation> {
    let place = Place {
        namespace,
        trace_id,
    };
    let trace = match fetched {
        Fetched::Found(trace) => trace,
        Fetched::Missing => {
            return vec![place.trace(
                Invariant::RecognisedSpans,
                format!(
                    "fetch answers 404; expected {} recognised spans",
                    expected.len()
                ),
            )];
        }
    };
    let mut violations = Vec::new();
    if trace.tenant_id != namespace.tenant_id
        || trace.namespace != namespace.namespace
        || trace.trace_id != trace_id
    {
        violations.push(place.trace(
            Invariant::RecognisedSpans,
            format!(
                "the answer is labelled {}/{}/{}",
                trace.tenant_id, trace.namespace, trace.trace_id
            ),
        ));
    }
    violations.extend(returned_span_violations(place, expected, &trace.spans));
    violations.extend(expected_span_violations(place, expected, &trace.spans));
    if trace
        .spans
        .windows(2)
        .any(|pair| pair[0].start_time > pair[1].start_time)
    {
        violations.push(place.trace(
            Invariant::RecognisedSpans,
            "spans are not sorted by start time",
        ));
    }
    violations
}

/// What is wrong with the span ids a fetch returned: one returned more than
/// once, or one the harness holds no acknowledged write of.
fn returned_span_violations(
    place: Place<'_>,
    expected: &BTreeMap<String, Span>,
    returned: &[Span],
) -> Vec<Violation> {
    let mut times: BTreeMap<&str, usize> = BTreeMap::new();
    for span in returned {
        *times.entry(span.span_id.as_str()).or_default() += 1;
    }
    let mut violations = Vec::new();
    for (span_id, times) in times {
        if times > 1 {
            violations.push(place.span(
                Invariant::NoDuplicates,
                span_id,
                format!("span id returned {times} times in one trace fetch"),
            ));
        }
        if !expected.contains_key(span_id) {
            violations.push(place.span(
                Invariant::RecognisedSpans,
                span_id,
                "returned but not expected: the harness holds no acknowledged write of this span",
            ));
        }
    }
    violations
}

/// The expected spans a fetch did not return, or returned changed.
fn expected_span_violations(
    place: Place<'_>,
    expected: &BTreeMap<String, Span>,
    returned: &[Span],
) -> Vec<Violation> {
    let found = |span_id: &str| returned.iter().find(|span| span.span_id == span_id);
    let present = expected.keys().filter(|id| found(id).is_some()).count();
    let mut violations = Vec::new();
    for (span_id, wanted) in expected {
        match found(span_id) {
            None => violations.push(place.span(
                Invariant::RecognisedSpans,
                span_id,
                format!(
                    "recognised span is missing ({present} of {} expected spans returned)",
                    expected.len()
                ),
            )),
            Some(found) if found != wanted => violations.push(place.span(
                Invariant::RecognisedSpans,
                span_id,
                format!("span is not identical: {}", span_difference(wanted, found)),
            )),
            Some(_) => {}
        }
    }
    violations
}

/// Invariant c, and the fixed outcome of in-doubt writes, for one trace id
/// that must answer 404.
pub fn check_absent(
    namespace: &Namespace,
    trace_id: &str,
    why: Absence,
    fetched: &Fetched,
) -> Vec<Violation> {
    let Fetched::Found(trace) = fetched else {
        return Vec::new();
    };
    let (invariant, story) = match why {
        Absence::Deleted => (
            Invariant::DeletedStaysDeleted,
            "deleted trace is readable again",
        ),
        Absence::NeverStored => (
            Invariant::InDoubt,
            "trace whose only writes were cut off (by a kill, or given up on by the harness), and which was not stored when that was settled, is readable now",
        ),
    };
    vec![Violation::of_trace(
        invariant,
        namespace,
        trace_id,
        format!(
            "{story}: fetch returns {} spans, expected 404",
            trace.spans.len()
        ),
    )]
}

/// The fields in which two spans differ, each as expected against found.
pub fn span_difference(expected: &Span, found: &Span) -> String {
    let (Ok(Value::Object(expected)), Ok(Value::Object(found))) =
        (serde_json::to_value(expected), serde_json::to_value(found))
    else {
        return "spans do not serialize".to_string();
    };
    let keys: BTreeSet<&String> = expected.keys().chain(found.keys()).collect();
    let differences: Vec<String> = keys
        .into_iter()
        .filter(|key| expected.get(*key) != found.get(*key))
        .map(|key| {
            format!(
                "{key}: expected {}, found {}",
                shown(expected.get(key)),
                shown(found.get(key))
            )
        })
        .collect();
    differences.join("; ")
}

fn shown(value: Option<&Value>) -> String {
    let text = value.map_or("nothing".to_string(), Value::to_string);
    if text.chars().count() <= MAX_SHOWN_CHARS {
        return text;
    }
    let cut: String = text.chars().take(MAX_SHOWN_CHARS).collect();
    format!("{cut}... ({} bytes)", text.len())
}

/// What a search row must say about a live trace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedRow {
    pub span_count: u64,
    /// The worst span status: `error`, then `timeout`, then `ok`.
    pub status: &'static str,
}

impl ExpectedRow {
    /// The row of a trace with these spans.
    pub fn of<'a>(spans: impl IntoIterator<Item = &'a Span>) -> Self {
        let mut span_count = 0;
        let mut worst = 0;
        for span in spans {
            span_count += 1;
            worst = worst.max(match span.status {
                SpanStatus::Ok => 0,
                SpanStatus::Timeout => 1,
                SpanStatus::Error => 2,
            });
        }
        Self {
            span_count,
            status: ["ok", "timeout", "error"][worst],
        }
    }
}

/// The API name of a span status.
pub fn status_name(status: &SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Timeout => "timeout",
        SpanStatus::Error => "error",
    }
}

/// One row of a search page, as far as the checks read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchRow {
    pub trace_id: String,
    pub span_count: u64,
    pub status: String,
}

/// One page of `POST /v1/traces/search`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchPage {
    pub rows: Vec<SearchRow>,
    pub total: u64,
}

/// Invariants b, c and e for a search paged to its end: no trace twice,
/// exactly the live traces, each with the right span count and status, and
/// the right total on every page.
pub fn check_search(
    namespace: &Namespace,
    expected: &BTreeMap<String, ExpectedRow>,
    gone: &BTreeSet<String>,
    pages: &[SearchPage],
) -> Vec<Violation> {
    let mut violations = Vec::new();
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for row in pages.iter().flat_map(|page| &page.rows) {
        let place = Place {
            namespace,
            trace_id: &row.trace_id,
        };
        if !seen.insert(row.trace_id.as_str()) {
            violations.push(place.trace(
                Invariant::NoDuplicates,
                "trace listed more than once by a paged search",
            ));
            continue;
        }
        violations.extend(search_row_violations(place, expected, gone, row));
    }
    for trace_id in expected.keys() {
        if !seen.contains(trace_id.as_str()) {
            violations.push(Violation::of_trace(
                Invariant::Counts,
                namespace,
                trace_id,
                "live trace is not listed by search",
            ));
        }
    }
    for (index, page) in pages.iter().enumerate() {
        if page.total != expected.len() as u64 {
            violations.push(Violation::of_namespace(
                Invariant::Counts,
                namespace,
                format!(
                    "search total on page {} is {}, expected {} live traces",
                    index + 1,
                    page.total,
                    expected.len()
                ),
            ));
        }
    }
    violations
}

/// What is wrong with one search row: a trace that must not be listed, or
/// a live one with another span count or status.
fn search_row_violations(
    place: Place<'_>,
    expected: &BTreeMap<String, ExpectedRow>,
    gone: &BTreeSet<String>,
    row: &SearchRow,
) -> Vec<Violation> {
    let Some(wanted) = expected.get(&row.trace_id) else {
        let (invariant, story) = if gone.contains(&row.trace_id) {
            (
                Invariant::DeletedStaysDeleted,
                "deleted trace is listed by search",
            )
        } else {
            (
                Invariant::Counts,
                "search lists a trace the harness holds no acknowledged span of",
            )
        };
        return vec![place.trace(invariant, story)];
    };
    let mut violations = Vec::new();
    if row.span_count != wanted.span_count {
        violations.push(place.trace(
            Invariant::Counts,
            format!(
                "search span_count is {}, expected {}",
                row.span_count, wanted.span_count
            ),
        ));
    }
    if row.status != wanted.status {
        violations.push(place.trace(
            Invariant::Counts,
            format!(
                "search status is {}, expected {}",
                row.status, wanted.status
            ),
        ));
    }
    violations
}

/// Invariant e for `POST /v1/spans/aggregate` with the metric `count` and no
/// grouping: the one row counts every live span once. No row at all means 0.
pub fn check_aggregate_total(
    namespace: &Namespace,
    expected: u64,
    rows: &[Value],
) -> Vec<Violation> {
    let counted = match rows {
        [] => Some(0),
        [row] => row.get("count").and_then(Value::as_u64),
        _ => None,
    };
    if counted == Some(expected) {
        return Vec::new();
    }
    let mut violations = vec![Violation::of_namespace(
        Invariant::Counts,
        namespace,
        format!(
            "aggregate count is {}, expected {expected} live spans",
            counted.map_or_else(
                || format!("unreadable ({rows:?})"),
                |count| count.to_string()
            )
        ),
    )];
    if let Some(counted) = counted.filter(|counted| *counted > expected) {
        violations.push(Violation::of_namespace(
            Invariant::NoDuplicates,
            namespace,
            too_many(counted, expected),
        ));
    }
    violations
}

/// An aggregation that counts more spans than are stored has counted a
/// span twice (or a span nobody acknowledged): that is invariant b as well
/// as e.
fn too_many(counted: u64, stored: u64) -> String {
    format!(
        "aggregate counts {counted} spans where {stored} are stored: a span is counted more than once, or a span that was never acknowledged is counted"
    )
}

/// Invariants b, c and e for an aggregation grouped by one field: each group
/// appears once with the expected count, and no other group appears. With
/// `gone` (grouping by trace id), a group of a deleted trace is reported as
/// a deleted trace that came back.
pub fn check_aggregate_groups(
    namespace: &Namespace,
    field: &str,
    expected: &BTreeMap<String, u64>,
    gone: Option<&BTreeSet<String>>,
    rows: &[Value],
) -> Vec<Violation> {
    let (seen, mut violations) = aggregate_groups(namespace, field, rows);
    let fail = |invariant, group: &str, detail| {
        group_violation(invariant, namespace, field, group, detail)
    };
    for (group, count) in &seen {
        match expected.get(group) {
            Some(wanted) if wanted == count => {}
            Some(wanted) => {
                violations.push(fail(
                    Invariant::Counts,
                    group,
                    format!("aggregate counts {count} spans, expected {wanted}"),
                ));
                if field == "trace_id" && count > wanted {
                    violations.push(fail(
                        Invariant::NoDuplicates,
                        group,
                        too_many(*count, *wanted),
                    ));
                }
            }
            None if gone.is_some_and(|gone| gone.contains(group)) => violations.push(fail(
                Invariant::DeletedStaysDeleted,
                group,
                format!("aggregate counts {count} spans of a deleted trace"),
            )),
            None => violations.push(fail(
                Invariant::Counts,
                group,
                format!("aggregate counts {count} spans, expected none"),
            )),
        }
    }
    for (group, wanted) in expected {
        if !seen.contains_key(group) {
            violations.push(fail(
                Invariant::Counts,
                group,
                format!("aggregate has no row, expected {wanted} spans"),
            ));
        }
    }
    violations
}

/// Invariants b, c and e for one aggregation grouped by trace id and status
/// together, which answers in one query what the two single groupings
/// answer in two: every pair of trace and status appears once, and the rows
/// add up to the expected count of every trace and of every status.
pub fn check_aggregate_pairs(
    namespace: &Namespace,
    per_trace: &BTreeMap<String, u64>,
    per_status: &BTreeMap<String, u64>,
    gone: &BTreeSet<String>,
    rows: &[Value],
) -> Vec<Violation> {
    let ((by_trace, by_status), mut violations) = aggregate_pairs(namespace, rows);
    let as_rows = |field: &str, sums: &BTreeMap<&str, u64>| -> Vec<Value> {
        sums.iter()
            .map(|(group, count)| serde_json::json!({ field: group, "count": count }))
            .collect()
    };
    violations.extend(check_aggregate_groups(
        namespace,
        "trace_id",
        per_trace,
        Some(gone),
        &as_rows("trace_id", &by_trace),
    ));
    violations.extend(check_aggregate_groups(
        namespace,
        "status",
        per_status,
        None,
        &as_rows("status", &by_status),
    ));
    violations
}

/// Span counts per trace id and per status.
type PairSums<'a> = (BTreeMap<&'a str, u64>, BTreeMap<&'a str, u64>);

/// Adds the rows of an aggregation by trace id and status up per trace and
/// per status, and reports rows that cannot be read and pairs that appear
/// twice.
fn aggregate_pairs<'a>(namespace: &Namespace, rows: &'a [Value]) -> (PairSums<'a>, Vec<Violation>) {
    let mut violations = Vec::new();
    let mut pairs = BTreeSet::new();
    let (mut by_trace, mut by_status): PairSums<'a> = Default::default();
    for row in rows {
        let (Some(trace_id), Some(status), Some(count)) = (
            row.get("trace_id").and_then(Value::as_str),
            row.get("status").and_then(Value::as_str),
            row.get("count").and_then(Value::as_u64),
        ) else {
            violations.push(Violation::of_namespace(
                Invariant::Counts,
                namespace,
                format!("aggregate by trace_id and status returned a row without its groups or count: {row}"),
            ));
            continue;
        };
        if !pairs.insert((trace_id, status)) {
            violations.push(Violation::of_trace(
                Invariant::NoDuplicates,
                namespace,
                trace_id,
                format!(
                    "aggregate by trace_id and status returned the group with status {status} twice"
                ),
            ));
        }
        *by_trace.entry(trace_id).or_default() += count;
        *by_status.entry(status).or_default() += count;
    }
    ((by_trace, by_status), violations)
}

/// Reads the rows of a grouped aggregation into a count per group, and
/// reports rows that cannot be read and groups that appear twice.
fn aggregate_groups(
    namespace: &Namespace,
    field: &str,
    rows: &[Value],
) -> (BTreeMap<String, u64>, Vec<Violation>) {
    let mut violations = Vec::new();
    let mut seen: BTreeMap<String, u64> = BTreeMap::new();
    for row in rows {
        let (Some(group), Some(count)) = (
            row.get(field).and_then(Value::as_str),
            row.get("count").and_then(Value::as_u64),
        ) else {
            violations.push(Violation::of_namespace(
                Invariant::Counts,
                namespace,
                format!("aggregate by {field} returned a row without a group or count: {row}"),
            ));
            continue;
        };
        if seen.insert(group.to_string(), count).is_some() {
            violations.push(Violation::of_namespace(
                Invariant::NoDuplicates,
                namespace,
                format!("aggregate by {field} returned the group {group} twice"),
            ));
        }
    }
    (seen, violations)
}

/// A violation about one aggregation group; a `trace_id` group names its
/// trace.
fn group_violation(
    invariant: Invariant,
    namespace: &Namespace,
    field: &str,
    group: &str,
    detail: String,
) -> Violation {
    if field == "trace_id" {
        Violation::of_trace(invariant, namespace, group, detail)
    } else {
        Violation::of_namespace(invariant, namespace, format!("{field} = {group}: {detail}"))
    }
}

/// Invariant e for `GET /v1/namespaces`: `span_count` never shows fewer
/// spans than are live, and shows exactly that many when `exact` (see
/// `docs/chaos.md` for when the server's own documentation allows more).
pub fn check_namespace_count(
    namespace: &Namespace,
    expected: u64,
    listed: Option<u64>,
    exact: bool,
) -> Vec<Violation> {
    let problem = match listed {
        None if expected > 0 => Some("the namespace is not listed".to_string()),
        None => None,
        Some(count) if count < expected => Some(format!("span_count is {count}")),
        Some(count) if exact && count != expected => Some(format!("span_count is {count}")),
        Some(_) => None,
    };
    problem
        .map(|problem| {
            let bound = if exact { "exactly" } else { "at least" };
            Violation::of_namespace(
                Invariant::Counts,
                namespace,
                format!("GET /v1/namespaces: {problem}, expected {bound} {expected} live spans"),
            )
        })
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rng::Rng;
    use crate::spans::{BASE_TIME_NS, Seat, json_span, trace_id};
    use serde_json::json;

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "alpha".to_string(),
        }
    }

    /// A trace of `count` spans as the model holds it, and its id.
    fn expected_trace(count: u32) -> (String, BTreeMap<String, Span>) {
        let namespace = namespace();
        let id = trace_id(1, 0, 1);
        let mut rng = Rng::new(21);
        let spans = (1..=count)
            .map(|span_no| {
                let seat = Seat {
                    namespace: &namespace,
                    trace_id: &id,
                    trace_no: 1,
                    span_no,
                    start_ns: BASE_TIME_NS + i64::from(span_no) * 1000,
                };
                let span = json_span(&mut rng, &seat);
                (span.span_id.clone(), span)
            })
            .collect();
        (id, spans)
    }

    fn answer(trace_id: &str, spans: Vec<Span>) -> Fetched {
        let namespace = namespace();
        Fetched::Found(Trace {
            tenant_id: namespace.tenant_id,
            namespace: namespace.namespace,
            trace_id: trace_id.to_string(),
            spans,
        })
    }

    fn invariants(violations: &[Violation]) -> Vec<Invariant> {
        violations
            .iter()
            .map(|violation| violation.invariant)
            .collect()
    }

    #[test]
    fn a_complete_identical_trace_passes() {
        let (id, expected) = expected_trace(5);
        let fetched = answer(&id, expected.values().cloned().collect());
        assert_eq!(
            check_trace(&namespace(), &id, &expected, &fetched),
            Vec::new()
        );
    }

    #[test]
    fn a_missing_span_is_flagged() {
        let (id, expected) = expected_trace(5);
        let mut spans: Vec<Span> = expected.values().cloned().collect();
        let lost = spans.remove(2);
        let violations = check_trace(&namespace(), &id, &expected, &answer(&id, spans));
        assert_eq!(invariants(&violations), vec![Invariant::RecognisedSpans]);
        assert_eq!(
            violations[0].span_id.as_deref(),
            Some(lost.span_id.as_str())
        );
        assert!(
            violations[0].detail.contains("missing"),
            "{}",
            violations[0].detail
        );
    }

    #[test]
    fn a_trace_that_answers_404_is_flagged() {
        let (id, expected) = expected_trace(3);
        let violations = check_trace(&namespace(), &id, &expected, &Fetched::Missing);
        assert_eq!(invariants(&violations), vec![Invariant::RecognisedSpans]);
        assert!(violations[0].detail.contains("404"));
    }

    #[test]
    fn a_changed_span_is_flagged_with_the_field_that_differs() {
        let (id, expected) = expected_trace(4);
        let mut spans: Vec<Span> = expected.values().cloned().collect();
        spans[1].name = "something else".to_string();
        let violations = check_trace(&namespace(), &id, &expected, &answer(&id, spans));
        assert_eq!(invariants(&violations), vec![Invariant::RecognisedSpans]);
        assert!(
            violations[0].detail.contains("name: expected"),
            "{}",
            violations[0].detail
        );
        assert!(violations[0].detail.contains("something else"));
    }

    #[test]
    fn a_changed_payload_is_flagged() {
        let (id, expected) = expected_trace(2);
        let mut spans: Vec<Span> = expected.values().cloned().collect();
        spans[0].output = Some(json!({"text": "rewritten"}));
        let violations = check_trace(&namespace(), &id, &expected, &answer(&id, spans));
        assert_eq!(invariants(&violations), vec![Invariant::RecognisedSpans]);
        assert!(violations[0].detail.contains("output"));
    }

    #[test]
    fn a_duplicate_span_is_flagged() {
        let (id, expected) = expected_trace(3);
        let mut spans: Vec<Span> = expected.values().cloned().collect();
        spans.push(spans[0].clone());
        spans.sort_by_key(|span| span.start_time);
        let violations = check_trace(&namespace(), &id, &expected, &answer(&id, spans));
        assert_eq!(invariants(&violations), vec![Invariant::NoDuplicates]);
        assert!(violations[0].detail.contains("2 times"));
    }

    #[test]
    fn an_extra_span_is_flagged() {
        let (id, mut expected) = expected_trace(3);
        let all: Vec<Span> = expected.values().cloned().collect();
        let (extra_id, _) = expected.pop_last().expect("a span");
        let violations = check_trace(&namespace(), &id, &expected, &answer(&id, all));
        assert_eq!(invariants(&violations), vec![Invariant::RecognisedSpans]);
        assert_eq!(violations[0].span_id, Some(extra_id));
        assert!(violations[0].detail.contains("not expected"));
    }

    #[test]
    fn spans_out_of_order_and_a_wrong_label_are_flagged() {
        let (id, expected) = expected_trace(3);
        let mut spans: Vec<Span> = expected.values().cloned().collect();
        spans.reverse();
        let violations = check_trace(&namespace(), &id, &expected, &answer(&id, spans));
        assert!(violations[0].detail.contains("not sorted"));

        let other = answer("another-trace", expected.values().cloned().collect());
        let violations = check_trace(&namespace(), &id, &expected, &other);
        assert!(violations[0].detail.contains("labelled"));
    }

    #[test]
    fn a_resurrected_trace_is_flagged_as_deleted_data_coming_back() {
        let (id, expected) = expected_trace(2);
        let fetched = answer(&id, expected.values().cloned().collect());
        let violations = check_absent(&namespace(), &id, Absence::Deleted, &fetched);
        assert_eq!(
            invariants(&violations),
            vec![Invariant::DeletedStaysDeleted]
        );

        let violations = check_absent(&namespace(), &id, Absence::NeverStored, &fetched);
        assert_eq!(invariants(&violations), vec![Invariant::InDoubt]);

        assert!(check_absent(&namespace(), &id, Absence::Deleted, &Fetched::Missing).is_empty());
    }

    fn rows(entries: &[(&str, u64, &'static str)]) -> BTreeMap<String, ExpectedRow> {
        entries
            .iter()
            .map(|(id, span_count, status)| {
                (
                    (*id).to_string(),
                    ExpectedRow {
                        span_count: *span_count,
                        status,
                    },
                )
            })
            .collect()
    }

    fn page(entries: &[(&str, u64, &str)], total: u64) -> SearchPage {
        SearchPage {
            rows: entries
                .iter()
                .map(|(id, span_count, status)| SearchRow {
                    trace_id: (*id).to_string(),
                    span_count: *span_count,
                    status: (*status).to_string(),
                })
                .collect(),
            total,
        }
    }

    #[test]
    fn a_search_that_lists_exactly_the_live_traces_passes() {
        let expected = rows(&[("t1", 3, "ok"), ("t2", 1, "error"), ("t3", 2, "timeout")]);
        let pages = [
            page(&[("t3", 2, "timeout"), ("t2", 1, "error")], 3),
            page(&[("t1", 3, "ok")], 3),
        ];
        assert_eq!(
            check_search(&namespace(), &expected, &BTreeSet::new(), &pages),
            Vec::new()
        );
    }

    #[test]
    fn search_flags_duplicates_missing_traces_and_wrong_counts() {
        let expected = rows(&[("t1", 3, "ok"), ("t2", 1, "error")]);

        let twice = [
            page(&[("t1", 3, "ok"), ("t2", 1, "error")], 2),
            page(&[("t1", 3, "ok")], 2),
        ];
        let violations = check_search(&namespace(), &expected, &BTreeSet::new(), &twice);
        assert_eq!(invariants(&violations), vec![Invariant::NoDuplicates]);

        let missing = [page(&[("t1", 3, "ok")], 1)];
        let violations = check_search(&namespace(), &expected, &BTreeSet::new(), &missing);
        assert_eq!(
            invariants(&violations),
            vec![Invariant::Counts, Invariant::Counts]
        );
        assert!(violations[0].detail.contains("not listed"));
        assert!(violations[1].detail.contains("total"));

        let wrong = [page(&[("t1", 4, "ok"), ("t2", 1, "ok")], 2)];
        let violations = check_search(&namespace(), &expected, &BTreeSet::new(), &wrong);
        assert_eq!(
            invariants(&violations),
            vec![Invariant::Counts, Invariant::Counts]
        );
        assert!(violations[0].detail.contains("span_count is 4, expected 3"));
        assert!(
            violations[1]
                .detail
                .contains("status is ok, expected error")
        );
    }

    #[test]
    fn search_flags_a_deleted_trace_that_is_listed_again() {
        let expected = rows(&[("t1", 3, "ok")]);
        let gone: BTreeSet<String> = ["t9".to_string()].into();
        let pages = [page(
            &[("t1", 3, "ok"), ("t9", 2, "ok"), ("t8", 1, "ok")],
            3,
        )];
        let violations = check_search(&namespace(), &expected, &gone, &pages);
        assert_eq!(
            invariants(&violations),
            vec![
                Invariant::DeletedStaysDeleted,
                Invariant::Counts,
                Invariant::Counts
            ]
        );
    }

    #[test]
    fn the_aggregate_total_must_equal_the_live_spans() {
        let namespace = namespace();
        assert!(check_aggregate_total(&namespace, 7, &[json!({"count": 7})]).is_empty());
        assert!(check_aggregate_total(&namespace, 0, &[]).is_empty());
        assert!(check_aggregate_total(&namespace, 0, &[json!({"count": 0})]).is_empty());

        let double_counted = check_aggregate_total(&namespace, 7, &[json!({"count": 8})]);
        // Counting too many is a duplicate (b) as well as a wrong count (e).
        assert_eq!(
            invariants(&double_counted),
            vec![Invariant::Counts, Invariant::NoDuplicates]
        );
        assert!(double_counted[0].detail.contains("is 8, expected 7"));
        let too_few = check_aggregate_total(&namespace, 7, &[json!({"count": 6})]);
        assert_eq!(invariants(&too_few), vec![Invariant::Counts]);
        assert_eq!(check_aggregate_total(&namespace, 7, &[]).len(), 1);
        assert_eq!(
            check_aggregate_total(&namespace, 7, &[json!({"n": 7})]).len(),
            1
        );
    }

    #[test]
    fn grouped_aggregates_flag_wrong_missing_extra_and_deleted_groups() {
        let namespace = namespace();
        let expected: BTreeMap<String, u64> = [("t1".to_string(), 3), ("t2".to_string(), 1)].into();
        let gone: BTreeSet<String> = ["t9".to_string()].into();
        let good = [
            json!({"trace_id": "t1", "count": 3}),
            json!({"trace_id": "t2", "count": 1}),
        ];
        assert!(
            check_aggregate_groups(&namespace, "trace_id", &expected, Some(&gone), &good)
                .is_empty()
        );

        let bad = [
            json!({"trace_id": "t1", "count": 4}),
            json!({"trace_id": "t9", "count": 2}),
            json!({"trace_id": "t7", "count": 1}),
        ];
        let violations =
            check_aggregate_groups(&namespace, "trace_id", &expected, Some(&gone), &bad);
        assert_eq!(
            invariants(&violations),
            vec![
                Invariant::Counts,
                Invariant::NoDuplicates,
                Invariant::Counts,
                Invariant::DeletedStaysDeleted,
                Invariant::Counts
            ]
        );
        assert_eq!(violations[0].trace_id.as_deref(), Some("t1"));
        assert!(violations[1].detail.contains("counted more than once"));
        assert!(violations[4].detail.contains("no row"));

        let repeated = [
            json!({"status": "ok", "count": 2}),
            json!({"status": "ok", "count": 2}),
        ];
        let by_status: BTreeMap<String, u64> = [("ok".to_string(), 2)].into();
        let violations = check_aggregate_groups(&namespace, "status", &by_status, None, &repeated);
        assert_eq!(invariants(&violations), vec![Invariant::NoDuplicates]);
    }

    /// Checks rows of an aggregation by trace id and status against two
    /// live traces (t1: two ok spans and one error span; t2: one ok span)
    /// and the deleted trace t9.
    fn check_pairs(rows: &[Value]) -> Vec<Invariant> {
        let per_trace: BTreeMap<String, u64> =
            [("t1".to_string(), 3), ("t2".to_string(), 1)].into();
        let per_status: BTreeMap<String, u64> =
            [("ok".to_string(), 3), ("error".to_string(), 1)].into();
        let gone: BTreeSet<String> = ["t9".to_string()].into();
        invariants(&check_aggregate_pairs(
            &namespace(),
            &per_trace,
            &per_status,
            &gone,
            rows,
        ))
    }

    #[test]
    fn an_aggregate_by_trace_and_status_is_checked_per_trace_and_per_status() {
        let check = check_pairs;
        let good = [
            json!({"trace_id": "t1", "status": "ok", "count": 2}),
            json!({"trace_id": "t1", "status": "error", "count": 1}),
            json!({"trace_id": "t2", "status": "ok", "count": 1}),
        ];
        assert!(check(&good).is_empty());

        // A span counted twice shows in its trace and in its status.
        let mut double_counted = good.clone();
        double_counted[2] = json!({"trace_id": "t2", "status": "ok", "count": 2});
        assert_eq!(
            check(&double_counted),
            vec![
                Invariant::Counts,
                Invariant::NoDuplicates,
                Invariant::Counts
            ]
        );

        // The same pair twice is a duplicate, and its counts add up wrongly.
        let mut repeated = good.to_vec();
        repeated.push(good[2].clone());
        assert_eq!(
            check(&repeated),
            vec![
                Invariant::NoDuplicates,
                Invariant::Counts,
                Invariant::NoDuplicates,
                Invariant::Counts
            ]
        );

        // A deleted trace that is counted, and a live one that is not.
        let mut came_back = good[..2].to_vec();
        came_back.push(json!({"trace_id": "t9", "status": "ok", "count": 1}));
        assert_eq!(
            check(&came_back),
            vec![Invariant::DeletedStaysDeleted, Invariant::Counts]
        );

        assert_eq!(
            check(&[json!({"trace_id": "t1", "count": 3})])[0],
            Invariant::Counts
        );
    }

    #[test]
    fn the_namespace_count_may_exceed_only_when_it_is_not_exact() {
        let namespace = namespace();
        assert!(check_namespace_count(&namespace, 5, Some(5), true).is_empty());
        assert!(check_namespace_count(&namespace, 5, Some(9), false).is_empty());
        assert!(check_namespace_count(&namespace, 0, None, true).is_empty());
        assert_eq!(check_namespace_count(&namespace, 5, Some(9), true).len(), 1);
        assert_eq!(
            check_namespace_count(&namespace, 5, Some(4), false).len(),
            1
        );
        assert_eq!(check_namespace_count(&namespace, 5, None, false).len(), 1);
    }

    #[test]
    fn the_worst_status_of_a_trace_is_its_row_status() {
        let (_, mut spans) = expected_trace(3);
        for span in spans.values_mut() {
            span.status = SpanStatus::Ok;
        }
        assert_eq!(ExpectedRow::of(spans.values()).status, "ok");
        spans.values_mut().next().expect("a span").status = SpanStatus::Timeout;
        assert_eq!(ExpectedRow::of(spans.values()).status, "timeout");
        spans.values_mut().last().expect("a span").status = SpanStatus::Error;
        let row = ExpectedRow::of(spans.values());
        assert_eq!((row.status, row.span_count), ("error", 3));
    }

    #[test]
    fn a_second_look_separates_lasting_from_passing_differences() {
        let namespace = namespace();
        let lasting = Violation::of_trace(Invariant::RecognisedSpans, &namespace, "t1", "missing");
        let passing = Violation::of_trace(Invariant::Counts, &namespace, "t2", "count");
        let late = Violation::of_trace(Invariant::Counts, &namespace, "t3", "late");
        let classified = classify_by_second_look(
            vec![lasting.clone(), passing.clone()],
            vec![lasting.clone(), late.clone()],
        );
        assert_eq!(classified.len(), 3);
        assert_eq!(classified[0].persistent, Some(true));
        assert_eq!(classified[1].persistent, Some(false));
        assert_eq!(classified[2].persistent, None);
    }
}
