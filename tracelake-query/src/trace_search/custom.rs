//! Custom path filters evaluated per span, without decoding payloads.
//!
//! Every predicate of the filter tree is classified once per search:
//!
//! - a span predicate (`attributes.*` with scope `any`, `span`, `all`, or
//!   `root`; `trace.attributes.*` becomes a `root` predicate) is answered
//!   per span from a set of span ordinals, read from the segment's path index
//!   or, where the index cannot answer, from the path's values decoded once
//!   per segment and cached;
//! - a built-in trace field (`trace.span_count`, `trace.status`, ...) is
//!   computed from the trace's summary rows;
//! - anything else (a declared rollup) needs the trace's spans, which are then
//!   decoded without payloads.
//!
//! The tree is evaluated with three values; `None` means a predicate could
//! not be answered and the trace has to be decided from its decoded spans.

use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use tracelake_core::{
    EvalScore, NamespaceSchema, Path, PathComparison, PathEntry, PathScalar, PathSegment, Span,
    SpanStatus, SpanType, SummaryTable, TokenUsage,
};

use super::cache::Bits;
use crate::path_filter::{
    FilterScope, PathFilter, PathOperator, PathPredicate, resolve_trace_path,
};
use crate::trace_fetch::QueryError;

/// Nanoseconds per millisecond.
const NANOS_PER_MILLI: i64 = 1_000_000;

/// Trace view fields computed from summary rows. `attributes` is answered
/// from the root span instead.
const TRACE_FIELDS: [&str; 14] = [
    "trace_id",
    "span_count",
    "status",
    "error",
    "error_count",
    "has_error",
    "models",
    "span_types",
    "tool_calls",
    "total_cost",
    "total_tokens",
    "duration_ms",
    "max_latency_ms",
    "max_score",
];

/// The trace view field `min_score`, listed apart to keep the array short.
const MIN_SCORE_FIELD: &str = "min_score";

/// How one predicate of a filter is answered.
#[derive(Debug, Clone)]
pub enum PredicateKind {
    /// Per span, with this scope; the predicate's path is an `attributes`
    /// path.
    Span(PathPredicate),
    /// From the trace's summary rows.
    TraceField(PathPredicate, String),
    /// Only from the trace's decoded spans.
    Opaque,
}

/// Classifies the predicates of a filter tree in depth-first order, the
/// order [`evaluate`] consumes them in.
pub fn classify(filter: &PathFilter, schema: Option<&NamespaceSchema>) -> Vec<PredicateKind> {
    let mut out = Vec::new();
    collect(filter, schema, &mut out);
    out
}

fn collect(filter: &PathFilter, schema: Option<&NamespaceSchema>, out: &mut Vec<PredicateKind>) {
    match filter {
        PathFilter::Predicate(predicate) => out.push(kind_of(predicate, schema)),
        PathFilter::And(filters) | PathFilter::Or(filters) => {
            filters
                .iter()
                .for_each(|filter| collect(filter, schema, out));
        }
        PathFilter::Not(filter) => collect(filter, schema, out),
    }
}

fn kind_of(predicate: &PathPredicate, schema: Option<&NamespaceSchema>) -> PredicateKind {
    if predicate.scope != FilterScope::Trace {
        return PredicateKind::Span(predicate.clone());
    }
    let Some(field) = trace_field_name(&predicate.path) else {
        return PredicateKind::Opaque;
    };
    let declared = schema.is_some_and(|schema| {
        schema
            .paths
            .get(&format!("trace.{field}"))
            .is_some_and(|path| path.rollup.is_some())
    });
    if declared {
        return PredicateKind::Opaque;
    }
    if field == "attributes" {
        let mut root = predicate.clone();
        root.scope = FilterScope::Root;
        root.path = predicate.path.replacen("trace.", "", 1);
        return PredicateKind::Span(root);
    }
    if TRACE_FIELDS.contains(&field.as_str()) || field == MIN_SCORE_FIELD {
        return PredicateKind::TraceField(predicate.clone(), field);
    }
    PredicateKind::Opaque
}

/// The trace view field a `trace.*` path starts with.
fn trace_field_name(path: &str) -> Option<String> {
    let path = Path::parse(path).ok()?;
    match path.segments() {
        [PathSegment::Key(root), PathSegment::Key(field), ..] if root == "trace" => {
            Some(field.clone())
        }
        _ => None,
    }
}

/// The spans of one trace, as the evaluation sees them.
pub struct TraceSpans<'a> {
    /// Per live span, whether it satisfies each span predicate (`None`:
    /// unknown), indexed `[span][predicate]`.
    pub answers: &'a dyn Fn(usize, usize) -> Option<bool>,
    /// Number of live spans.
    pub live: usize,
    /// Position of the root span among the live spans.
    pub root: Option<usize>,
    /// The table and trace ordinal that hold the trace's derived values.
    pub summary: (&'a SummaryTable, u32),
}

/// Evaluates the filter for one trace. `None` when the answer depends on a
/// predicate that needs the trace's decoded spans.
pub fn evaluate(
    filter: &PathFilter,
    kinds: &[PredicateKind],
    trace: &TraceSpans<'_>,
) -> Option<bool> {
    let mut next = 0;
    evaluate_node(filter, kinds, trace, &mut next)
}

fn evaluate_node(
    filter: &PathFilter,
    kinds: &[PredicateKind],
    trace: &TraceSpans<'_>,
    next: &mut usize,
) -> Option<bool> {
    match filter {
        PathFilter::Predicate(_) => {
            let index = *next;
            *next += 1;
            evaluate_predicate(index, kinds.get(index)?, trace)
        }
        PathFilter::And(filters) => {
            let results: Vec<Option<bool>> = filters
                .iter()
                .map(|filter| evaluate_node(filter, kinds, trace, next))
                .collect();
            combine(&results, false)
        }
        PathFilter::Or(filters) => {
            let results: Vec<Option<bool>> = filters
                .iter()
                .map(|filter| evaluate_node(filter, kinds, trace, next))
                .collect();
            combine(&results, true)
        }
        PathFilter::Not(filter) => evaluate_node(filter, kinds, trace, next).map(|result| !result),
    }
}

/// AND (`decisive` = false) or OR (`decisive` = true) over three values: the
/// decisive value wins, otherwise any unknown makes the result unknown.
fn combine(results: &[Option<bool>], decisive: bool) -> Option<bool> {
    if results.contains(&Some(decisive)) {
        Some(decisive)
    } else if results.iter().all(Option::is_some) {
        Some(!decisive)
    } else {
        None
    }
}

fn evaluate_predicate(index: usize, kind: &PredicateKind, trace: &TraceSpans<'_>) -> Option<bool> {
    match kind {
        PredicateKind::Span(predicate) => {
            let answer = |span: usize| (trace.answers)(span, index);
            match predicate.scope {
                FilterScope::Span | FilterScope::Any => {
                    let answers: Vec<Option<bool>> = (0..trace.live).map(answer).collect();
                    combine(&answers, true)
                }
                FilterScope::All => {
                    let answers: Vec<Option<bool>> = (0..trace.live).map(answer).collect();
                    combine(&answers, false).map(|all| all && trace.live > 0)
                }
                FilterScope::Root => trace.root.map_or(Some(false), answer),
                FilterScope::Trace => None,
            }
        }
        PredicateKind::TraceField(predicate, field) => {
            let (table, ordinal) = trace.summary;
            let value = trace_field_value(table, ordinal, field)?;
            let view = json!({ field.as_str(): value });
            let path = Path::parse(&predicate.path).ok()?;
            Some(predicate.matches_values(&resolve_trace_path(&view, &path)))
        }
        PredicateKind::Opaque => None,
    }
}

/// One built-in trace view field computed from a trace's summary rows, with
/// the same value the view built from spans holds.
pub fn trace_field_value(table: &SummaryTable, trace: u32, field: &str) -> Option<Value> {
    let index = trace as usize;
    let spans = table.trace_spans(trace);
    let value = match field {
        "trace_id" => json!(table.traces.trace_id.get(index)),
        "span_count" => json!(spans.len()),
        "status" => json!(table.traces.status.get(index)?.as_str()),
        "error" => json!(
            spans
                .iter()
                .find_map(|span| table.spans.error.get(*span as usize))
        ),
        "error_count" => json!(table.traces.error_count.get(index)?),
        "has_error" => json!(*table.traces.error_count.get(index)? > 0),
        "models" => json!(names(table, table.traces.models.get(index))),
        "span_types" => json!(view_span_types(table, spans)),
        "tool_calls" => json!(
            spans
                .iter()
                .filter(|span| span_type(table, **span) == "tool")
                .count()
        ),
        "total_cost" => json!(
            table
                .traces
                .cost_usd
                .get(index)
                .copied()
                .flatten()
                .unwrap_or(0.0)
        ),
        "total_tokens" => json!(
            table
                .traces
                .tokens
                .get(index)
                .copied()
                .flatten()
                .unwrap_or(0)
        ),
        "duration_ms" => json!(view_duration_ms(table, spans)),
        "max_latency_ms" => json!(max_latency_ms(table, spans)),
        "max_score" => json!(score_bound(table, trace, true)),
        "min_score" => json!(score_bound(table, trace, false)),
        _ => return None,
    };
    Some(value)
}

fn names(table: &SummaryTable, ids: &[u32]) -> Vec<String> {
    ids.iter()
        .map(|id| table.dict.get(*id).to_string())
        .collect()
}

fn span_type(table: &SummaryTable, span: u32) -> &str {
    table
        .spans
        .span_type
        .get(span as usize)
        .map_or("", |id| table.dict.get(*id))
}

/// Span types as the trace view names them: a custom type is `custom`.
fn view_span_types(table: &SummaryTable, spans: &[u32]) -> BTreeSet<String> {
    spans
        .iter()
        .map(|span| {
            let name = span_type(table, *span);
            match name.starts_with(super::request::CUSTOM_SPAN_TYPE_PREFIX) {
                true => "custom".to_string(),
                false => name.to_string(),
            }
        })
        .collect()
}

/// Whole milliseconds from the earliest start to the latest end, a span
/// without an end counting as ending when it starts.
fn view_duration_ms(table: &SummaryTable, spans: &[u32]) -> i64 {
    let starts = spans
        .iter()
        .filter_map(|span| table.spans.start_ns.get(*span as usize).copied());
    let ends = spans.iter().filter_map(|span| {
        let index = *span as usize;
        let start = *table.spans.start_ns.get(index)?;
        Some(
            table
                .spans
                .end_ns
                .get(index)
                .copied()
                .flatten()
                .unwrap_or(start),
        )
    });
    match (starts.min(), ends.max()) {
        (Some(start), Some(end)) => (end - start) / NANOS_PER_MILLI,
        _ => 0,
    }
}

fn max_latency_ms(table: &SummaryTable, spans: &[u32]) -> i64 {
    spans
        .iter()
        .filter_map(|span| table.span_duration_ns(*span))
        .map(|duration| duration / NANOS_PER_MILLI)
        .max()
        .unwrap_or(0)
}

fn score_bound(table: &SummaryTable, trace: u32, highest: bool) -> Option<f64> {
    let stats = table.traces.scores.get(trace as usize).iter();
    match highest {
        true => stats.map(|stat| stat.max).reduce(f64::max),
        false => stats.map(|stat| stat.min).reduce(f64::min),
    }
}

/// Whether the path index can answer `predicate` per span.
pub fn index_can_answer(predicate: &PathPredicate) -> bool {
    !matches!(
        predicate.op,
        PathOperator::ContainsAny | PathOperator::ContainsAll | PathOperator::Text
    )
}

/// The span ordinals of a segment whose span satisfies `predicate` (scope
/// ignored), from one path index entry. `None` when the entry cannot
/// answer exactly: only presence was recorded, or the operator is not one
/// the index supports.
pub fn entry_spans(
    predicate: &PathPredicate,
    entry: &PathEntry,
    span_count: usize,
) -> Option<Bits> {
    if !index_can_answer(predicate) {
        return None;
    }
    let docs = entry_docs(predicate, entry)?;
    let mut bits = Bits::new(span_count);
    docs.into_iter().for_each(|doc| bits.set(doc as usize));
    Some(bits)
}

fn entry_docs(predicate: &PathPredicate, entry: &PathEntry) -> Option<BTreeSet<u32>> {
    let scalar = || predicate.value.as_ref().and_then(PathScalar::from_json);
    let compare = |comparison, target: &PathScalar| {
        entry
            .matching_docs(comparison, target)
            .map(|docs| docs.into_iter().collect::<BTreeSet<u32>>())
    };
    match predicate.op {
        PathOperator::Exists => Some(entry.column.distinct_docs()),
        PathOperator::Eq => compare(PathComparison::Eq, &scalar()?),
        PathOperator::Gt => compare(PathComparison::Gt, &scalar()?),
        PathOperator::Ge => compare(PathComparison::Ge, &scalar()?),
        PathOperator::Lt => compare(PathComparison::Lt, &scalar()?),
        PathOperator::Le => compare(PathComparison::Le, &scalar()?),
        PathOperator::Ne => {
            let equal = compare(PathComparison::Eq, &scalar()?)?;
            Some(
                entry
                    .column
                    .distinct_docs()
                    .difference(&equal)
                    .copied()
                    .collect(),
            )
        }
        PathOperator::In => {
            let mut docs = BTreeSet::new();
            for target in predicate.value.as_ref()?.as_array()? {
                docs.extend(compare(
                    PathComparison::Eq,
                    &PathScalar::from_json(target)?,
                )?);
            }
            Some(docs)
        }
        PathOperator::Contains => contains_docs(predicate.value.as_ref()?, entry),
        PathOperator::ContainsAny | PathOperator::ContainsAll | PathOperator::Text => None,
    }
}

/// `contains` over a scalar column: a string column holds the text; a
/// column of other scalars never contains anything. Array paths keep only
/// presence in the index, so they are not answerable here.
fn contains_docs(target: &Value, entry: &PathEntry) -> Option<BTreeSet<u32>> {
    use tracelake_core::PathColumn;
    match &entry.column {
        PathColumn::String(values) => {
            let Some(needle) = target.as_str() else {
                return Some(BTreeSet::new());
            };
            Some(
                values
                    .iter()
                    .filter(|(_, text)| text.contains(needle))
                    .map(|(doc, _)| *doc)
                    .collect(),
            )
        }
        PathColumn::Presence(_) => None,
        _ => Some(BTreeSet::new()),
    }
}

/// A stored span without its input and output: what a custom filter reads
/// when it needs a trace's spans. Decoding into this skips the payloads.
#[derive(Debug, Deserialize)]
pub struct SpanWithoutPayload {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    span_type: SpanType,
    name: String,
    start_time: chrono::DateTime<chrono::Utc>,
    end_time: Option<chrono::DateTime<chrono::Utc>>,
    status: SpanStatus,
    #[serde(default)]
    attributes: Value,
    tokens: Option<TokenUsage>,
    cost_usd: Option<f64>,
    model: Option<String>,
    provider: Option<String>,
    error: Option<String>,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    scores: Vec<EvalScore>,
}

impl SpanWithoutPayload {
    /// An ordinary span with no input or output.
    pub fn into_span(self) -> Span {
        Span {
            tenant_id: String::new(),
            namespace: String::new(),
            trace_id: self.trace_id,
            span_id: self.span_id,
            parent_span_id: self.parent_span_id,
            span_type: self.span_type,
            name: self.name,
            start_time: self.start_time,
            end_time: self.end_time,
            status: self.status,
            attributes: self.attributes,
            input: None,
            output: None,
            tokens: self.tokens,
            cost_usd: self.cost_usd,
            model: self.model,
            provider: self.provider,
            error: self.error,
            tags: self.tags,
            scores: self.scores,
        }
    }
}

/// Decodes a span's stored JSON without building its input and output.
pub fn decode_without_payload(raw: &[u8]) -> Result<Span, QueryError> {
    let span: SpanWithoutPayload = serde_json::from_slice(raw).map_err(QueryError::SpanDecode)?;
    Ok(span.into_span())
}
