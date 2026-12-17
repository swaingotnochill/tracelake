//! Trace-level filters over custom span paths.
//!
//! A predicate names a path, a scope, an operator, and a value. Scopes decide
//! whether one span, the root span, every span, any span, or the derived trace
//! view is tested.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use tracelake_core::{
    NamespaceSchema, Path, PathComparison, PathEntry, PathIndex, PathScalar, PathSegment, Rollup,
    SegmentStats, Span, SpanStatus, Trace,
};

use crate::trace_fetch::QueryError;

/// Which part of a trace a predicate applies to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterScope {
    /// The span itself. In trace search this behaves like `any`.
    Span,
    /// The trace's root span.
    Root,
    /// At least one span.
    #[default]
    Any,
    /// Every span.
    All,
    /// A field on the derived trace view.
    Trace,
}

/// The comparison a path predicate performs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PathOperator {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    In,
    Exists,
    ContainsAny,
    ContainsAll,
    Text,
    /// A string value holds the given text (case-sensitive), or an array
    /// value has an element equal to the given scalar.
    Contains,
}

/// One path predicate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PathPredicate {
    #[serde(default)]
    pub scope: FilterScope,
    pub path: String,
    pub op: PathOperator,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

/// A boolean tree of path predicates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PathFilter {
    Predicate(PathPredicate),
    And(Vec<PathFilter>),
    Or(Vec<PathFilter>),
    Not(Box<PathFilter>),
}

impl PathFilter {
    /// Validates paths, scopes, and operator values before any segment is read.
    pub fn validate(&self) -> Result<(), QueryError> {
        match self {
            PathFilter::Predicate(predicate) => predicate.validate(),
            PathFilter::And(filters) | PathFilter::Or(filters) => {
                if filters.is_empty() {
                    return Err(invalid("and/or filter cannot be empty"));
                }
                filters.iter().try_for_each(PathFilter::validate)
            }
            PathFilter::Not(filter) => filter.validate(),
        }
    }

    /// Whether a trace's spans satisfy the filter.
    pub fn matches_trace_spans(&self, spans: &[&Span]) -> bool {
        self.matches_trace_spans_with_schema(spans, None)
    }

    /// Whether a trace's spans satisfy the filter, using declared trace
    /// rollups from `schema` when present.
    pub fn matches_trace_spans_with_schema(
        &self,
        spans: &[&Span],
        schema: Option<&NamespaceSchema>,
    ) -> bool {
        if spans.is_empty() {
            return false;
        }
        let view = self.uses_trace_scope().then(|| trace_view(spans, schema));
        self.matches_with_view(spans, view.as_ref())
    }

    /// Whether one trace satisfies the filter.
    pub fn matches_trace(&self, trace: &Trace) -> bool {
        let spans: Vec<&Span> = trace.spans.iter().collect();
        self.matches_trace_spans(&spans)
    }

    /// Whether a segment's manifest bounds leave any possibility of a match.
    pub fn may_match_segment(&self, stats: &SegmentStats) -> bool {
        match self {
            PathFilter::Predicate(predicate) => predicate.may_match_segment(stats),
            PathFilter::And(filters) => {
                filters.iter().all(|filter| filter.may_match_segment(stats))
            }
            PathFilter::Or(filters) => filters.iter().any(|filter| filter.may_match_segment(stats)),
            // A negated predicate can match a span that has no path at all, so
            // segment bounds cannot prune it.
            PathFilter::Not(_) => true,
        }
    }

    /// Trace ids the path index can prove match, or `None` when the index
    /// cannot answer and the caller must scan the pack.
    pub fn matching_trace_ids(&self, index: &PathIndex) -> Option<BTreeSet<String>> {
        let docs = self.matching_docs(index)?;
        let mut trace_ids = BTreeSet::new();
        for doc in docs {
            trace_ids.insert(index.trace_for_doc(doc)?.to_string());
        }
        Some(trace_ids)
    }

    /// The predicate when the whole filter is one span-scoped predicate that a
    /// single path entry can answer. A composite or trace-scoped filter needs
    /// the whole index or the pack.
    pub fn single_path_predicate(&self) -> Option<&PathPredicate> {
        match self {
            PathFilter::Predicate(predicate) => Some(predicate),
            PathFilter::And(_) | PathFilter::Or(_) | PathFilter::Not(_) => None,
        }
    }

    fn matching_docs(&self, index: &PathIndex) -> Option<BTreeSet<u32>> {
        match self {
            PathFilter::Predicate(predicate) => predicate.matching_docs(index),
            PathFilter::And(filters) => {
                let mut docs = filters.first()?.matching_docs(index)?;
                for filter in &filters[1..] {
                    let next = filter.matching_docs(index)?;
                    docs.retain(|doc| next.contains(doc));
                }
                Some(docs)
            }
            PathFilter::Or(filters) => {
                let mut docs = BTreeSet::new();
                for filter in filters {
                    docs.extend(filter.matching_docs(index)?);
                }
                Some(docs)
            }
            PathFilter::Not(_) => None,
        }
    }

    fn matches_with_view(&self, spans: &[&Span], view: Option<&Value>) -> bool {
        match self {
            PathFilter::Predicate(predicate) => predicate.matches_trace(spans, view),
            PathFilter::And(filters) => filters
                .iter()
                .all(|filter| filter.matches_with_view(spans, view)),
            PathFilter::Or(filters) => filters
                .iter()
                .any(|filter| filter.matches_with_view(spans, view)),
            PathFilter::Not(filter) => !filter.matches_with_view(spans, view),
        }
    }

    fn uses_trace_scope(&self) -> bool {
        match self {
            PathFilter::Predicate(predicate) => predicate.scope == FilterScope::Trace,
            PathFilter::And(filters) | PathFilter::Or(filters) => {
                filters.iter().any(PathFilter::uses_trace_scope)
            }
            PathFilter::Not(filter) => filter.uses_trace_scope(),
        }
    }
}

impl PathPredicate {
    fn validate(&self) -> Result<(), QueryError> {
        let path = Path::parse(&self.path)
            .map_err(|error| invalid(format!("invalid path '{}': {error}", self.path)))?;
        let Some(PathSegment::Key(root)) = path.segments().first() else {
            return Err(invalid(format!("path '{}' has no root", self.path)));
        };

        match self.scope {
            FilterScope::Trace if root != "trace" => {
                return Err(invalid(format!(
                    "trace-scoped path '{}' must start with 'trace'",
                    self.path
                )));
            }
            FilterScope::Trace => {}
            _ if !matches!(root.as_str(), "attributes" | "input" | "output") => {
                return Err(invalid(format!(
                    "span-scoped path '{}' must start with attributes, input, or output",
                    self.path
                )));
            }
            _ => {}
        }

        match self.op {
            PathOperator::Exists => {
                if self.value.is_some() {
                    return Err(invalid("exists does not take a value"));
                }
            }
            PathOperator::Eq
            | PathOperator::Ne
            | PathOperator::Gt
            | PathOperator::Ge
            | PathOperator::Lt
            | PathOperator::Le => {
                if self
                    .value
                    .as_ref()
                    .and_then(PathScalar::from_json)
                    .is_none()
                {
                    return Err(invalid(format!(
                        "operator {:?} on '{}' needs a scalar value",
                        self.op, self.path
                    )));
                }
            }
            PathOperator::Contains => self.validate_contains()?,
            PathOperator::Text => {
                if self
                    .value
                    .as_ref()
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty)
                {
                    return Err(invalid(format!(
                        "operator text on '{}' needs a non-empty string",
                        self.path
                    )));
                }
            }
            PathOperator::In | PathOperator::ContainsAny | PathOperator::ContainsAll => {
                let Some(values) = self.value.as_ref().and_then(Value::as_array) else {
                    return Err(invalid(format!(
                        "operator {:?} on '{}' needs an array value",
                        self.op, self.path
                    )));
                };
                if values.is_empty() {
                    return Err(invalid(format!(
                        "operator {:?} on '{}' needs a non-empty array",
                        self.op, self.path
                    )));
                }
                if values
                    .iter()
                    .any(|value| PathScalar::from_json(value).is_none())
                {
                    return Err(invalid(format!(
                        "operator {:?} on '{}' only accepts scalar array values",
                        self.op, self.path
                    )));
                }
            }
        }

        Ok(())
    }

    fn validate_contains(&self) -> Result<(), QueryError> {
        if self
            .value
            .as_ref()
            .and_then(PathScalar::from_json)
            .is_none()
        {
            return Err(invalid(format!(
                "operator contains on '{}' needs a string or scalar value",
                self.path
            )));
        }
        Ok(())
    }

    fn matches_trace(&self, spans: &[&Span], view: Option<&Value>) -> bool {
        match self.scope {
            FilterScope::Span | FilterScope::Any => {
                spans.iter().any(|span| self.matches_span(span))
            }
            FilterScope::Root => root_span(spans).is_some_and(|span| self.matches_span(span)),
            FilterScope::All => spans.iter().all(|span| self.matches_span(span)),
            FilterScope::Trace => view.is_some_and(|view| {
                let Ok(path) = Path::parse(&self.path) else {
                    return false;
                };
                self.matches_values(&resolve_trace_path(view, &path))
            }),
        }
    }

    /// Whether one span satisfies the predicate's path and operator; the
    /// scope is not applied.
    pub(crate) fn matches_span(&self, span: &Span) -> bool {
        let Ok(path) = Path::parse(&self.path) else {
            return false;
        };
        self.matches_span_values(&resolve_span_path(span, &path))
    }

    /// Whether a span path's resolved values satisfy the operator. Values
    /// without data (see [`has_data`]) are ignored, so an empty array or
    /// object is treated like a missing path.
    pub(crate) fn matches_span_values(&self, values: &[&Value]) -> bool {
        let values: Vec<&Value> = values
            .iter()
            .copied()
            .filter(|value| has_data(value))
            .collect();
        self.matches_values(&values)
    }

    /// Whether resolved path values satisfy the operator. Nulls are ignored;
    /// no values never match.
    pub(crate) fn matches_values(&self, values: &[&Value]) -> bool {
        let values: Vec<&Value> = values
            .iter()
            .copied()
            .filter(|value| !value.is_null())
            .collect();

        match self.op {
            PathOperator::Exists => !values.is_empty(),
            PathOperator::Eq => {
                let Some(target) = self.value.as_ref().and_then(PathScalar::from_json) else {
                    return false;
                };
                values
                    .iter()
                    .copied()
                    .filter_map(PathScalar::from_json)
                    .any(|value| value.compare(&target) == Some(Ordering::Equal))
            }
            PathOperator::Ne => {
                let Some(target) = self.value.as_ref().and_then(PathScalar::from_json) else {
                    return false;
                };
                !values.is_empty()
                    && !values
                        .iter()
                        .copied()
                        .filter_map(PathScalar::from_json)
                        .any(|value| value.compare(&target) == Some(Ordering::Equal))
            }
            PathOperator::Gt | PathOperator::Ge | PathOperator::Lt | PathOperator::Le => {
                let Some(target) = self.value.as_ref().and_then(PathScalar::from_json) else {
                    return false;
                };
                let comparison = comparison_for(self.op);
                values
                    .iter()
                    .copied()
                    .filter_map(PathScalar::from_json)
                    .any(|value| {
                        value
                            .compare(&target)
                            .is_some_and(|ordering| comparison_matches(ordering, comparison))
                    })
            }
            PathOperator::In => {
                let targets: Vec<PathScalar> = self
                    .value
                    .as_ref()
                    .and_then(Value::as_array)
                    .map(|values| values.iter().filter_map(PathScalar::from_json).collect())
                    .unwrap_or_default();
                values
                    .iter()
                    .copied()
                    .filter_map(PathScalar::from_json)
                    .any(|value| {
                        targets
                            .iter()
                            .any(|target| value.compare(target) == Some(Ordering::Equal))
                    })
            }
            PathOperator::ContainsAny | PathOperator::ContainsAll => {
                let targets: Vec<PathScalar> = self
                    .value
                    .as_ref()
                    .and_then(Value::as_array)
                    .map(|values| values.iter().filter_map(PathScalar::from_json).collect())
                    .unwrap_or_default();
                let elements: Vec<PathScalar> = values
                    .iter()
                    .flat_map(|value| match value {
                        Value::Array(items) => items.iter().collect::<Vec<_>>(),
                        _ => vec![*value],
                    })
                    .filter_map(PathScalar::from_json)
                    .collect();

                if elements.is_empty() {
                    return false;
                }

                match self.op {
                    PathOperator::ContainsAny => targets.iter().any(|target| {
                        elements
                            .iter()
                            .any(|element| element.compare(target) == Some(Ordering::Equal))
                    }),
                    PathOperator::ContainsAll => targets.iter().all(|target| {
                        elements
                            .iter()
                            .any(|element| element.compare(target) == Some(Ordering::Equal))
                    }),
                    _ => false,
                }
            }
            PathOperator::Contains => self
                .value
                .as_ref()
                .is_some_and(|target| values.iter().any(|value| value_contains(value, target))),
            PathOperator::Text => {
                let Some(query) = self.value.as_ref().and_then(Value::as_str) else {
                    return false;
                };
                let tokens = text_tokens(query);
                if tokens.is_empty() {
                    return false;
                }
                values.iter().any(|value| match value {
                    Value::String(text) => text_has_tokens(text, &tokens),
                    Value::Array(items) => items.iter().any(|item| {
                        item.as_str()
                            .is_some_and(|text| text_has_tokens(text, &tokens))
                    }),
                    _ => false,
                })
            }
        }
    }

    fn may_match_segment(&self, stats: &SegmentStats) -> bool {
        if self.scope == FilterScope::Trace {
            // Trace fields are derived from the whole span set, not from one
            // span path, so span path bounds cannot prune them.
            return true;
        }

        match self.op {
            PathOperator::Exists => stats.path_may_exist(&self.path),
            PathOperator::Ne => stats.path_may_exist(&self.path),
            PathOperator::Eq
            | PathOperator::Gt
            | PathOperator::Ge
            | PathOperator::Lt
            | PathOperator::Le => {
                let Some(target) = self.value.as_ref().and_then(PathScalar::from_json) else {
                    return true;
                };
                stats.path_may_match(&self.path, comparison_for(self.op), &target)
            }
            PathOperator::In => {
                self.value
                    .as_ref()
                    .and_then(Value::as_array)
                    .is_none_or(|values| {
                        values
                            .iter()
                            .filter_map(PathScalar::from_json)
                            .any(|target| {
                                stats.path_may_match(&self.path, PathComparison::Eq, &target)
                            })
                    })
            }
            // Each of these needs a value at the path.
            PathOperator::Contains
            | PathOperator::ContainsAny
            | PathOperator::ContainsAll
            | PathOperator::Text => stats.path_may_exist(&self.path),
        }
    }

    fn matching_docs(&self, index: &PathIndex) -> Option<BTreeSet<u32>> {
        if !matches!(self.scope, FilterScope::Span | FilterScope::Any) {
            return None;
        }

        match self.op {
            PathOperator::Exists => index
                .present_docs(&self.path)
                .map(|docs| docs.into_iter().collect()),
            PathOperator::Eq
            | PathOperator::Gt
            | PathOperator::Ge
            | PathOperator::Lt
            | PathOperator::Le => {
                let target = self.value.as_ref().and_then(PathScalar::from_json)?;
                index
                    .matching_docs(&self.path, comparison_for(self.op), &target)
                    .map(|docs| docs.into_iter().collect())
            }
            PathOperator::In => {
                let targets = self.value.as_ref().and_then(Value::as_array)?;
                let mut docs = BTreeSet::new();
                for target in targets {
                    let target = PathScalar::from_json(target)?;
                    docs.extend(index.matching_docs(&self.path, PathComparison::Eq, &target)?);
                }
                Some(docs)
            }
            PathOperator::Ne => {
                let target = self.value.as_ref().and_then(PathScalar::from_json)?;
                let present: BTreeSet<u32> = index.present_docs(&self.path)?.into_iter().collect();
                let equal: BTreeSet<u32> = index
                    .matching_docs(&self.path, PathComparison::Eq, &target)?
                    .into_iter()
                    .collect();
                Some(present.difference(&equal).copied().collect())
            }
            PathOperator::ContainsAny
            | PathOperator::ContainsAll
            | PathOperator::Text
            | PathOperator::Contains => None,
        }
    }

    /// Documents that satisfy this predicate when only one path entry was
    /// read. `None` means the predicate shape is not answerable from one
    /// entry and the caller must fall back.
    pub(crate) fn matching_entry_docs(&self, entry: &PathEntry) -> Option<BTreeSet<u32>> {
        if !matches!(self.scope, FilterScope::Span | FilterScope::Any) {
            return None;
        }

        match self.op {
            PathOperator::Exists => Some(entry.column.distinct_docs()),
            PathOperator::Eq
            | PathOperator::Gt
            | PathOperator::Ge
            | PathOperator::Lt
            | PathOperator::Le => {
                let target = self.value.as_ref().and_then(PathScalar::from_json)?;
                entry
                    .matching_docs(comparison_for(self.op), &target)
                    .map(|docs| docs.into_iter().collect())
            }
            PathOperator::In => {
                let targets = self.value.as_ref().and_then(Value::as_array)?;
                let mut docs = BTreeSet::new();
                for target in targets {
                    let target = PathScalar::from_json(target)?;
                    docs.extend(entry.matching_docs(PathComparison::Eq, &target)?);
                }
                Some(docs)
            }
            PathOperator::Ne => {
                let target = self.value.as_ref().and_then(PathScalar::from_json)?;
                let present = entry.column.distinct_docs();
                let equal: BTreeSet<u32> = entry
                    .matching_docs(PathComparison::Eq, &target)?
                    .into_iter()
                    .collect();
                Some(present.difference(&equal).copied().collect())
            }
            PathOperator::ContainsAny
            | PathOperator::ContainsAll
            | PathOperator::Text
            | PathOperator::Contains => None,
        }
    }
}

fn comparison_for(operator: PathOperator) -> PathComparison {
    match operator {
        PathOperator::Gt => PathComparison::Gt,
        PathOperator::Ge => PathComparison::Ge,
        PathOperator::Lt => PathComparison::Lt,
        PathOperator::Le => PathComparison::Le,
        _ => PathComparison::Eq,
    }
}

fn comparison_matches(ordering: Ordering, comparison: PathComparison) -> bool {
    match comparison {
        PathComparison::Eq => ordering == Ordering::Equal,
        PathComparison::Gt => ordering == Ordering::Greater,
        PathComparison::Ge => ordering != Ordering::Less,
        PathComparison::Lt => ordering == Ordering::Less,
        PathComparison::Le => ordering != Ordering::Greater,
    }
}

/// The values a span path resolves to: `attributes`, `input`, or
/// `output` followed by keys, indexes, and `[]` wildcards.
pub(crate) fn resolve_span_path<'a>(span: &'a Span, path: &Path) -> Vec<&'a Value> {
    let Some(PathSegment::Key(root)) = path.segments().first() else {
        return Vec::new();
    };
    let value = match root.as_str() {
        "attributes" => &span.attributes,
        "input" => match &span.input {
            Some(value) => value,
            None => return Vec::new(),
        },
        "output" => match &span.output {
            Some(value) => value,
            None => return Vec::new(),
        },
        _ => return Vec::new(),
    };
    resolve_value(value, &path.segments()[1..])
}

/// The values a `trace.*` path resolves to in a trace view object.
pub(crate) fn resolve_trace_path<'a>(view: &'a Value, path: &Path) -> Vec<&'a Value> {
    let Some(PathSegment::Key(root)) = path.segments().first() else {
        return Vec::new();
    };
    if root != "trace" {
        return Vec::new();
    }
    resolve_value(view, &path.segments()[1..])
}

/// The values a path's remaining segments resolve to inside `value`.
pub(crate) fn resolve_value<'a>(value: &'a Value, segments: &[PathSegment]) -> Vec<&'a Value> {
    let Some((segment, rest)) = segments.split_first() else {
        return vec![value];
    };

    match segment {
        PathSegment::Key(key) => match value {
            Value::Object(map) => map
                .get(key)
                .map(|value| resolve_value(value, rest))
                .unwrap_or_default(),
            _ => Vec::new(),
        },
        PathSegment::Index(index) => match value {
            Value::Array(items) => items
                .get(*index)
                .map(|value| resolve_value(value, rest))
                .unwrap_or_default(),
            _ => Vec::new(),
        },
        PathSegment::Wildcard => match value {
            Value::Array(items) => items
                .iter()
                .flat_map(|value| resolve_value(value, rest))
                .collect(),
            _ => Vec::new(),
        },
    }
}

/// The root span: the earliest span (ties by smallest span_id) without a
/// parent; else the earliest whose parent is not a span of the trace; else
/// (a cycle) the earliest span. This is the root a search summary reports.
fn root_span<'a>(spans: &[&'a Span]) -> Option<&'a Span> {
    let earliest = |candidates: &mut dyn Iterator<Item = &'a Span>| {
        candidates.min_by(|a, b| {
            a.start_time
                .cmp(&b.start_time)
                .then_with(|| a.span_id.cmp(&b.span_id))
        })
    };
    let ids: BTreeSet<&str> = spans.iter().map(|span| span.span_id.as_str()).collect();
    earliest(
        &mut spans
            .iter()
            .copied()
            .filter(|span| span.parent_span_id.is_none()),
    )
    .or_else(|| {
        earliest(&mut spans.iter().copied().filter(|span| {
            span.parent_span_id
                .as_deref()
                .is_some_and(|parent| !ids.contains(parent))
        }))
    })
    .or_else(|| earliest(&mut spans.iter().copied()))
}

fn trace_view(spans: &[&Span], schema: Option<&NamespaceSchema>) -> Value {
    let root = root_span(spans);
    let status = spans
        .iter()
        .map(|span| &span.status)
        .max_by_key(|status| status_rank(status))
        .map(status_name)
        .unwrap_or("ok");
    let models: BTreeSet<String> = spans.iter().filter_map(|span| span.model.clone()).collect();
    let total_cost: f64 = spans.iter().filter_map(|span| span.cost_usd).sum();
    let total_tokens: u64 = spans
        .iter()
        .filter_map(|span| span.tokens.as_ref())
        .map(|tokens| u64::from(tokens.total))
        .sum();
    let duration_ms = match (
        spans.iter().map(|span| span.start_time).min(),
        spans
            .iter()
            .map(|span| span.end_time.unwrap_or(span.start_time))
            .max(),
    ) {
        (Some(start), Some(end)) => (end - start).num_milliseconds(),
        _ => 0,
    };
    let error_count = spans
        .iter()
        .filter(|span| span.status == SpanStatus::Error)
        .count();
    let has_error = error_count > 0;
    let scores: Vec<f64> = spans
        .iter()
        .flat_map(|span| span.scores.iter())
        .map(|score| score.value)
        .collect();
    let max_score = scores.iter().copied().reduce(f64::max);
    let min_score = scores.iter().copied().reduce(f64::min);
    let max_latency_ms = spans
        .iter()
        .filter_map(|span| {
            span.end_time
                .map(|end| (end - span.start_time).num_milliseconds())
        })
        .max()
        .unwrap_or(0);
    let tool_calls = spans
        .iter()
        .filter(|span| span.span_type == tracelake_core::SpanType::Tool)
        .count();
    let span_types: BTreeSet<String> = spans
        .iter()
        .map(|span| span_type_name(&span.span_type).to_string())
        .collect();

    let mut view = json!({
        "trace_id": spans.first().map(|span| span.trace_id.clone()).unwrap_or_default(),
        "span_count": spans.len(),
        "status": status,
        "error": spans.iter().find_map(|span| span.error.clone()),
        "error_count": error_count,
        "has_error": has_error,
        "models": models,
        "span_types": span_types,
        "tool_calls": tool_calls,
        "total_cost": total_cost,
        "total_tokens": total_tokens,
        "duration_ms": duration_ms,
        "max_latency_ms": max_latency_ms,
        "max_score": max_score,
        "min_score": min_score,
        "attributes": root.map(|span| span.attributes.clone()).unwrap_or(Value::Null),
    });

    if let Some(schema) = schema
        && let Value::Object(map) = &mut view
    {
        for (path, definition) in &schema.paths {
            let Some(rollup) = &definition.rollup else {
                continue;
            };
            let Some(name) = path.strip_prefix("trace.") else {
                continue;
            };
            map.insert(name.to_string(), compute_rollup(rollup, spans));
        }
    }

    view
}

fn compute_rollup(rollup: &Rollup, spans: &[&Span]) -> Value {
    let source = match rollup {
        Rollup::Root { source }
        | Rollup::Max { source }
        | Rollup::Min { source }
        | Rollup::Sum { source }
        | Rollup::Count { source } => source,
    };
    let Ok(path) = Path::parse(source) else {
        return Value::Null;
    };

    match rollup {
        Rollup::Root { .. } => root_span(spans)
            .and_then(|span| {
                resolve_span_path(span, &path)
                    .into_iter()
                    .find(|value| !value.is_null())
                    .cloned()
            })
            .unwrap_or(Value::Null),
        Rollup::Max { .. } | Rollup::Min { .. } | Rollup::Sum { .. } => {
            let values: Vec<f64> = spans
                .iter()
                .flat_map(|span| resolve_span_path(span, &path))
                .filter_map(Value::as_f64)
                .collect();
            if values.is_empty() {
                return Value::Null;
            }
            let value = match rollup {
                Rollup::Max { .. } => values.into_iter().reduce(f64::max),
                Rollup::Min { .. } => values.into_iter().reduce(f64::min),
                Rollup::Sum { .. } => Some(values.into_iter().sum()),
                _ => None,
            };
            value.map(Value::from).unwrap_or(Value::Null)
        }
        Rollup::Count { .. } => Value::from(
            spans
                .iter()
                .filter(|span| {
                    resolve_span_path(span, &path)
                        .into_iter()
                        .any(|value| !value.is_null())
                })
                .count(),
        ),
    }
}

fn span_type_name(span_type: &tracelake_core::SpanType) -> &'static str {
    match span_type {
        tracelake_core::SpanType::Llm => "llm",
        tracelake_core::SpanType::Tool => "tool",
        tracelake_core::SpanType::Retriever => "retriever",
        tracelake_core::SpanType::Agent => "agent",
        tracelake_core::SpanType::Chain => "chain",
        tracelake_core::SpanType::Eval => "eval",
        tracelake_core::SpanType::System => "system",
        tracelake_core::SpanType::Custom(_) => "custom",
    }
}

fn status_rank(status: &SpanStatus) -> u8 {
    match status {
        SpanStatus::Ok => 0,
        SpanStatus::Timeout => 1,
        SpanStatus::Error => 2,
    }
}

fn status_name(status: &SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Timeout => "timeout",
        SpanStatus::Error => "error",
    }
}

/// Validates paths requested through `TraceSearch.include_paths`.
pub fn validate_projection(paths: &[String]) -> Result<(), QueryError> {
    for path in paths {
        let parsed = Path::parse(path)
            .map_err(|error| invalid(format!("invalid projection path '{path}': {error}")))?;
        let Some(PathSegment::Key(root)) = parsed.segments().first() else {
            return Err(invalid(format!("projection path '{path}' has no root")));
        };
        if root != "trace" && !matches!(root.as_str(), "attributes" | "input" | "output") {
            return Err(invalid(format!(
                "projection path '{path}' must start with attributes, input, output, or trace"
            )));
        }
    }
    Ok(())
}

/// Projects selected paths from every span of one trace. Values are
/// deduplicated and nulls are omitted.
pub fn project_trace_paths(
    spans: &[&Span],
    paths: &[String],
) -> Result<BTreeMap<String, Vec<Value>>, QueryError> {
    project_trace_paths_with_schema(spans, paths, None)
}

/// Projects selected paths, including declared trace rollups.
pub fn project_trace_paths_with_schema(
    spans: &[&Span],
    paths: &[String],
    schema: Option<&NamespaceSchema>,
) -> Result<BTreeMap<String, Vec<Value>>, QueryError> {
    let mut projected = BTreeMap::new();
    if paths.is_empty() {
        return Ok(projected);
    }

    let uses_trace = paths
        .iter()
        .any(|path| path == "trace" || path.starts_with("trace."));
    let view = uses_trace.then(|| trace_view(spans, schema));

    for path_text in paths {
        let path = Path::parse(path_text)
            .map_err(|error| invalid(format!("invalid projection path '{path_text}': {error}")))?;
        let values: Vec<&Value> = if path_text == "trace" || path_text.starts_with("trace.") {
            let Some(view) = &view else {
                continue;
            };
            resolve_trace_path(view, &path)
        } else {
            spans
                .iter()
                .flat_map(|span| resolve_span_path(span, &path))
                .collect()
        };

        let mut unique: Vec<Value> = Vec::new();
        for value in values {
            if value.is_null() || unique.iter().any(|seen| seen == value) {
                continue;
            }
            unique.push(value.clone());
        }
        if !unique.is_empty() {
            projected.insert(path_text.clone(), unique);
        }
    }

    Ok(projected)
}

fn text_tokens(text: &str) -> Vec<String> {
    text.split(|character: char| !character.is_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(str::to_lowercase)
        .collect()
}

/// Whether a value holds data: a scalar, or an array or object with a
/// value holding data inside. `null`, `[]`, `[null]`, and `{}` do not, which
/// is also what the segment path index records, so a path "exists" on a span
/// exactly when the index lists the span under it.
fn has_data(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Array(items) => items.iter().any(has_data),
        Value::Object(map) => map.values().any(has_data),
        _ => true,
    }
}

/// Whether one path value satisfies `contains`: a string holds the target
/// string, or an array has an element equal to the target scalar.
fn value_contains(value: &Value, target: &Value) -> bool {
    match value {
        Value::String(text) => target.as_str().is_some_and(|needle| text.contains(needle)),
        Value::Array(items) => {
            let Some(target) = PathScalar::from_json(target) else {
                return false;
            };
            items
                .iter()
                .filter_map(PathScalar::from_json)
                .any(|item| item.compare(&target) == Some(Ordering::Equal))
        }
        _ => false,
    }
}

fn text_has_tokens(text: &str, tokens: &[String]) -> bool {
    let present: BTreeSet<String> = text_tokens(text).into_iter().collect();
    tokens.iter().all(|token| present.contains(token))
}

/// A single-token, `attributes.*` text predicate that the segment JSON index
/// can prefilter. Anything else falls back to the exact span scan.
pub(crate) fn indexed_text_filter(filter: &PathFilter) -> Option<(&str, &str)> {
    let PathFilter::Predicate(predicate) = filter else {
        return None;
    };
    if predicate.op != PathOperator::Text
        || !matches!(predicate.scope, FilterScope::Span | FilterScope::Any)
        || !predicate.path.starts_with("attributes.")
        || predicate.path.contains(['[', ']', '"', ':'])
    {
        return None;
    }
    let text = predicate.value.as_ref()?.as_str()?;
    if text.is_empty()
        || !text
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_')
    {
        return None;
    }
    Some((&predicate.path, text))
}

fn invalid(reason: impl Into<String>) -> QueryError {
    QueryError::InvalidQuery {
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use tracelake_core::{
        EvalScore, PathDeclaration, PathStats, PathType, SegmentStats, SpanStatus, SpanType,
    };

    fn span(
        trace_id: &str,
        span_id: &str,
        parent: Option<&str>,
        attributes: Value,
        status: SpanStatus,
    ) -> Span {
        Span {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: parent.map(str::to_string),
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            end_time: None,
            status,
            attributes,
            input: None,
            output: None,
            tokens: None,
            cost_usd: None,
            model: None,
            provider: None,
            error: None,
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }

    fn predicate(
        scope: FilterScope,
        path: &str,
        op: PathOperator,
        value: Option<Value>,
    ) -> PathFilter {
        PathFilter::Predicate(PathPredicate {
            scope,
            path: path.to_string(),
            op,
            value,
        })
    }

    fn trace_spans() -> Vec<Span> {
        let mut root = span(
            "trace-a",
            "root-a",
            None,
            json!({ "user_id": "u1", "tags": ["a", "b"], "score": 0.95 }),
            SpanStatus::Error,
        );
        root.scores = vec![EvalScore {
            name: "quality".to_string(),
            value: 0.95,
        }];

        let mut child = span(
            "trace-a",
            "child-a",
            Some("root-a"),
            json!({ "tool": "search", "tool_output": "Tool timeout after 30s" }),
            SpanStatus::Ok,
        );
        child.scores = vec![EvalScore {
            name: "quality".to_string(),
            value: 0.4,
        }];

        vec![
            root,
            child,
            span(
                "trace-b",
                "root-b",
                None,
                json!({ "user_id": "u2", "tags": ["b"] }),
                SpanStatus::Ok,
            ),
        ]
    }

    #[test]
    fn contains_matches_substrings_and_array_elements() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();
        let contains = |path: &str, value: Value| {
            predicate(FilterScope::Any, path, PathOperator::Contains, Some(value))
        };

        assert!(
            contains("attributes.tool_output", json!("timeout after"))
                .matches_trace_spans(&trace_a)
        );
        assert!(
            !contains("attributes.tool_output", json!("TIMEOUT")).matches_trace_spans(&trace_a)
        );
        assert!(contains("attributes.tags", json!("a")).matches_trace_spans(&trace_a));
        assert!(!contains("attributes.tags", json!("c")).matches_trace_spans(&trace_a));
        assert!(!contains("attributes.score", json!("0.9")).matches_trace_spans(&trace_a));
        assert!(
            contains("attributes.tags", json!(["a"]))
                .validate()
                .is_err()
        );
        assert!(contains("attributes.tags", json!("a")).validate().is_ok());
    }

    #[test]
    fn span_root_and_all_scopes_behave_differently() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();

        let any = predicate(
            FilterScope::Any,
            "attributes.user_id",
            PathOperator::Eq,
            Some(json!("u1")),
        );
        assert!(any.matches_trace_spans(&trace_a));

        let root = predicate(
            FilterScope::Root,
            "attributes.user_id",
            PathOperator::Eq,
            Some(json!("u1")),
        );
        assert!(root.matches_trace_spans(&trace_a));

        let all = predicate(
            FilterScope::All,
            "attributes.user_id",
            PathOperator::Eq,
            Some(json!("u1")),
        );
        assert!(!all.matches_trace_spans(&trace_a));

        let child = predicate(
            FilterScope::Any,
            "attributes.tool",
            PathOperator::Eq,
            Some(json!("search")),
        );
        assert!(child.matches_trace_spans(&trace_a));
        assert!(!child.matches_trace_spans(&[&spans[2]]));
    }

    #[test]
    fn in_and_contains_operators_work() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();

        let in_filter = predicate(
            FilterScope::Any,
            "attributes.user_id",
            PathOperator::In,
            Some(json!(["u2", "u1"])),
        );
        assert!(in_filter.matches_trace_spans(&trace_a));

        let contains = predicate(
            FilterScope::Any,
            "attributes.tags",
            PathOperator::ContainsAny,
            Some(json!(["b"])),
        );
        assert!(contains.matches_trace_spans(&trace_a));

        let contains_all = predicate(
            FilterScope::Any,
            "attributes.tags",
            PathOperator::ContainsAll,
            Some(json!(["a", "b"])),
        );
        assert!(contains_all.matches_trace_spans(&trace_a));

        let text = predicate(
            FilterScope::Any,
            "attributes.tool_output",
            PathOperator::Text,
            Some(json!("TIMEOUT")),
        );
        assert!(text.matches_trace_spans(&trace_a));
    }

    #[test]
    fn trace_scope_uses_root_attributes_and_summary_fields() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();

        let root_attribute = predicate(
            FilterScope::Trace,
            "trace.attributes.user_id",
            PathOperator::Eq,
            Some(json!("u1")),
        );
        assert!(root_attribute.matches_trace_spans(&trace_a));

        let status = predicate(
            FilterScope::Trace,
            "trace.status",
            PathOperator::Eq,
            Some(json!("error")),
        );
        assert!(status.matches_trace_spans(&trace_a));

        let count = predicate(
            FilterScope::Trace,
            "trace.span_count",
            PathOperator::Eq,
            Some(json!(2)),
        );
        assert!(count.matches_trace_spans(&trace_a));

        let max_score = predicate(
            FilterScope::Trace,
            "trace.max_score",
            PathOperator::Ge,
            Some(json!(0.9)),
        );
        assert!(max_score.matches_trace_spans(&trace_a));

        let error_count = predicate(
            FilterScope::Trace,
            "trace.error_count",
            PathOperator::Eq,
            Some(json!(1)),
        );
        assert!(error_count.matches_trace_spans(&trace_a));

        let has_error = predicate(
            FilterScope::Trace,
            "trace.has_error",
            PathOperator::Eq,
            Some(json!(true)),
        );
        assert!(has_error.matches_trace_spans(&trace_a));

        // Trace fields are not span paths, so span path bounds cannot prune.
        let complete_span_index = SegmentStats {
            span_count: 2,
            paths_indexed: true,
            ..SegmentStats::default()
        };
        assert!(status.may_match_segment(&complete_span_index));
    }

    #[test]
    fn segment_bounds_prune_a_value_outside_the_range() {
        let mut stats = SegmentStats {
            span_count: 10,
            paths_indexed: true,
            ..SegmentStats::default()
        };
        stats.paths.insert(
            "attributes.user_id".to_string(),
            PathStats {
                field_type: PathType::String,
                present: 10,
                min: Some(PathScalar::String("u1".to_string())),
                max: Some(PathScalar::String("u2".to_string())),
            },
        );

        let matching = predicate(
            FilterScope::Any,
            "attributes.user_id",
            PathOperator::Eq,
            Some(json!("u1")),
        );
        let absent = predicate(
            FilterScope::Any,
            "attributes.user_id",
            PathOperator::Eq,
            Some(json!("u9")),
        );
        let missing = predicate(
            FilterScope::Any,
            "attributes.absent",
            PathOperator::Eq,
            Some(json!("u1")),
        );

        assert!(matching.may_match_segment(&stats));
        assert!(!absent.may_match_segment(&stats));
        assert!(!missing.may_match_segment(&stats));

        stats.paths_indexed = false;
        assert!(missing.may_match_segment(&stats));
    }

    #[test]
    fn index_candidates_map_to_trace_ids() {
        let spans = trace_spans();
        let index = PathIndex::from_spans(&spans).unwrap();
        let filter = predicate(
            FilterScope::Any,
            "attributes.user_id",
            PathOperator::Eq,
            Some(json!("u2")),
        );

        let trace_ids = filter.matching_trace_ids(&index).unwrap();
        assert_eq!(
            trace_ids.into_iter().collect::<Vec<_>>(),
            vec!["trace-b".to_string()]
        );
    }

    #[test]
    fn root_trace_and_negation_fall_back_to_the_pack() {
        let spans = trace_spans();
        let index = PathIndex::from_spans(&spans).unwrap();

        for filter in [
            predicate(
                FilterScope::Root,
                "attributes.user_id",
                PathOperator::Eq,
                Some(json!("u1")),
            ),
            predicate(
                FilterScope::Trace,
                "trace.attributes.user_id",
                PathOperator::Eq,
                Some(json!("u1")),
            ),
            PathFilter::Not(Box::new(predicate(
                FilterScope::Any,
                "attributes.user_id",
                PathOperator::Eq,
                Some(json!("u1")),
            ))),
        ] {
            assert!(filter.matching_trace_ids(&index).is_none());
        }
    }

    #[test]
    fn declared_rollups_are_evaluated_in_the_trace_view() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();
        let mut schema = NamespaceSchema::new("tenant-1", "default", "spans");
        schema
            .declare(
                "trace.declared_max",
                &PathDeclaration {
                    field_type: Some(PathType::F64),
                    rollup: Some(Rollup::Max {
                        source: "attributes.score".to_string(),
                    }),
                    ..PathDeclaration::default()
                },
            )
            .expect("rollup declaration should succeed");

        let filter = predicate(
            FilterScope::Trace,
            "trace.declared_max",
            PathOperator::Ge,
            Some(json!(0.9)),
        );
        assert!(filter.matches_trace_spans_with_schema(&trace_a, Some(&schema)));
        assert!(!filter.matches_trace_spans(&trace_a));

        let projected = project_trace_paths_with_schema(
            &trace_a,
            &["trace.declared_max".to_string()],
            Some(&schema),
        )
        .expect("projection should succeed");
        assert_eq!(
            projected.get("trace.declared_max"),
            Some(&vec![json!(0.95)])
        );
    }

    #[test]
    fn validation_refuses_bad_paths_and_values() {
        assert!(
            predicate(
                FilterScope::Any,
                "nope.user_id",
                PathOperator::Eq,
                Some(json!("u1")),
            )
            .validate()
            .is_err()
        );
        assert!(
            predicate(
                FilterScope::Any,
                "attributes.user_id",
                PathOperator::Eq,
                Some(json!({ "not": "scalar" })),
            )
            .validate()
            .is_err()
        );
        assert!(
            predicate(
                FilterScope::Any,
                "attributes.user_id",
                PathOperator::Exists,
                Some(json!(1)),
            )
            .validate()
            .is_err()
        );
        assert!(PathFilter::And(Vec::new()).validate().is_err());
    }

    #[test]
    fn a_trace_view_is_built_only_for_trace_scope() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();
        let filter = predicate(
            FilterScope::Trace,
            "trace.models",
            PathOperator::Exists,
            None,
        );

        assert!(filter.matches_trace_spans(&trace_a));
    }
}
