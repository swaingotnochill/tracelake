//! Trace-level filters over custom span paths.
//!
//! A predicate names a path, a scope, an operator, and a value. Scopes decide
//! whether one span, the root span, every span, any span, or the derived trace
//! view is tested.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use tracelake_core::trace_summary::Status;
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
                assert!(!filters.is_empty());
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
        let uses_trace_scope = self.uses_trace_scope();
        let view = uses_trace_scope.then(|| trace_view(spans, schema));
        assert_eq!(view.is_some(), uses_trace_scope);
        assert!(!spans.is_empty());
        self.matches_with_view(spans, view.as_ref())
    }

    /// Whether one trace satisfies the filter.
    pub fn matches_trace(&self, trace: &Trace) -> bool {
        let spans: Vec<&Span> = trace.spans.iter().collect();
        assert_eq!(spans.len(), trace.spans.len());
        let matched = self.matches_trace_spans(&spans);
        if trace.spans.is_empty() {
            assert!(!matched);
        }
        if matched {
            assert!(!spans.is_empty());
        }
        matched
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

    /// `And` intersects child trace-id sets, not span documents: different
    /// spans of one trace may satisfy different branches. `Or` is a union.
    /// Trace ids the path index can prove match, or `None` when the index
    /// cannot answer and the caller must scan the pack.
    pub fn matching_trace_ids(&self, index: &PathIndex) -> Option<BTreeSet<String>> {
        match self {
            PathFilter::Predicate(_) => {
                let docs = self.matching_docs(index)?;
                let doc_count = docs.len();
                let mut trace_ids = BTreeSet::new();
                for doc in docs {
                    trace_ids.insert(index.trace_for_doc(doc)?.to_string());
                }
                assert!(trace_ids.len() <= doc_count);
                if doc_count == 0 {
                    assert!(trace_ids.is_empty());
                }
                Some(trace_ids)
            }
            PathFilter::And(filters) => {
                let mut trace_ids: Option<BTreeSet<String>> = None;
                for filter in filters {
                    let child = filter.matching_trace_ids(index)?;
                    trace_ids = Some(match trace_ids {
                        None => child,
                        Some(existing) => existing.intersection(&child).cloned().collect(),
                    });
                }
                trace_ids
            }
            PathFilter::Or(filters) => {
                let mut trace_ids = BTreeSet::new();
                for filter in filters {
                    trace_ids.extend(filter.matching_trace_ids(index)?);
                }
                Some(trace_ids)
            }
            PathFilter::Not(_) => None,
        }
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
            PathFilter::And(_) | PathFilter::Or(_) | PathFilter::Not(_) => None,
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
}

impl PathPredicate {
    fn validate(&self) -> Result<(), QueryError> {
        let path = Path::parse(&self.path)
            .map_err(|error| invalid(format!("invalid path '{}': {error}", self.path)))?;
        let Some(PathSegment::Key(root)) = path.segments().first() else {
            return Err(invalid("path cannot be empty"));
        };
        match self.scope {
            FilterScope::Trace if root != "trace" => {
                return Err(invalid(format!(
                    "trace-scoped path '{}' must start with trace",
                    self.path
                )));
            }
            FilterScope::Span | FilterScope::Root | FilterScope::Any | FilterScope::All
                if !matches!(root.as_str(), "attributes" | "input" | "output") =>
            {
                return Err(invalid(format!(
                    "span-scoped path '{}' must start with attributes, input, or output",
                    self.path
                )));
            }
            _ => {}
        }
        assert!(!path.segments().is_empty());
        if self.scope == FilterScope::Trace {
            assert_eq!(root, "trace");
        } else {
            assert!(matches!(root.as_str(), "attributes" | "input" | "output"));
        }

        let value = self.value.as_ref();
        let valid = match self.op {
            PathOperator::Exists => value.is_none(),
            PathOperator::In => value
                .and_then(Value::as_array)
                .is_some_and(|values| values.iter().all(scalar)),
            PathOperator::ContainsAny | PathOperator::ContainsAll => value
                .and_then(Value::as_array)
                .is_some_and(|values| !values.is_empty() && values.iter().all(scalar)),
            _ => value.is_some_and(scalar),
        };
        if !valid {
            return Err(invalid(format!("invalid value for operator {:?}", self.op)));
        }
        assert!(valid);
        if self.op == PathOperator::Exists {
            assert!(self.value.is_none());
        }
        Ok(())
    }

    fn may_match_segment(&self, stats: &SegmentStats) -> bool {
        if !matches!(self.scope, FilterScope::Span | FilterScope::Any)
            || !self.path.starts_with("attributes.")
            || self.op == PathOperator::Text
        {
            return true;
        }
        assert!(matches!(self.scope, FilterScope::Span | FilterScope::Any));
        assert!(self.path.starts_with("attributes."));
        assert!(self.op != PathOperator::Text);
        if !stats.paths_indexed || stats.paths_truncated {
            return true;
        }
        if self.op == PathOperator::Contains {
            return stats.path_may_exist(&self.path);
        }
        if self.op == PathOperator::Ne {
            let present = stats
                .paths
                .get(&self.path)
                .map_or(0, |bounds| bounds.present);
            if present < stats.span_count {
                return true;
            }
            let Some(bounds) = stats.paths.get(&self.path) else {
                return false;
            };
            let Some(target) = self.value.as_ref().and_then(PathScalar::from_json) else {
                return true;
            };
            let min_equals = bounds
                .min
                .as_ref()
                .is_some_and(|min| min.compare(&target) == Some(Ordering::Equal));
            let max_equals = bounds
                .max
                .as_ref()
                .is_some_and(|max| max.compare(&target) == Some(Ordering::Equal));
            return !(min_equals && max_equals);
        }
        match self.op {
            PathOperator::Exists => stats.path_may_exist(&self.path),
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
            PathOperator::Contains
            | PathOperator::ContainsAny
            | PathOperator::ContainsAll
            | PathOperator::Text => stats.path_may_exist(&self.path),
            PathOperator::Ne => true,
        }
    }

    fn matches_trace(&self, spans: &[&Span], view: Option<&Value>) -> bool {
        let parsed = match Path::parse(&self.path) {
            Ok(path) => path,
            Err(_) => return false,
        };
        match self.scope {
            FilterScope::Span | FilterScope::Any => {
                spans.iter().any(|span| self.matches_span(span, &parsed))
            }
            FilterScope::All => {
                !spans.is_empty() && spans.iter().all(|span| self.matches_span(span, &parsed))
            }
            FilterScope::Root => {
                root_span(spans).is_some_and(|span| self.matches_span(span, &parsed))
            }
            FilterScope::Trace => view
                .is_some_and(|view| self.matches_trace_values(&resolve_trace_path(view, &parsed))),
        }
    }

    /// Evaluates this predicate against an already-parsed path. Used by the
    /// segment scan to reuse a validated path instead of parsing it per span.
    pub(crate) fn matches_span(&self, span: &Span, path: &Path) -> bool {
        let values = resolve_span_path(span, path);
        self.matches_span_values(&values)
    }

    /// Evaluates the operator against a span's resolved values.
    pub(crate) fn matches_span_values(&self, values: &[&Value]) -> bool {
        if self.op == PathOperator::Exists {
            return values.iter().any(|value| has_data(value));
        }
        self.matches_values(values)
    }

    /// Evaluates this predicate against a trace view's resolved values.
    /// Numeric `min`/`max` rollups are compared over all values as bounds,
    /// matching the value-wise comparison of an ordinary JSON array.
    pub(crate) fn matches_trace_values(&self, values: &[&Value]) -> bool {
        if !matches!(
            self.op,
            PathOperator::Gt | PathOperator::Ge | PathOperator::Lt | PathOperator::Le
        ) {
            return self.matches_values(values);
        }
        let Some(target) = self.value.as_ref().and_then(PathScalar::from_json) else {
            return false;
        };
        let comparison = comparison_for(self.op);
        let ordering_matches = |value: &Value| {
            let Some(scalar) = PathScalar::from_json(value) else {
                return false;
            };
            scalar
                .compare(&target)
                .is_some_and(|ordering| comparison_matches(ordering, comparison))
        };
        assert!(matches!(
            self.op,
            PathOperator::Gt | PathOperator::Ge | PathOperator::Lt | PathOperator::Le
        ));
        let numbers: Vec<f64> = values.iter().filter_map(|value| value.as_f64()).collect();
        assert!(numbers.len() <= values.len());
        if numbers.is_empty() {
            let matched = values.iter().any(|value| match value {
                Value::Array(items) => items.iter().any(ordering_matches),
                _ => ordering_matches(value),
            });
            if matched {
                assert!(!values.is_empty());
            }
            return matched;
        }
        let bound = if matches!(self.op, PathOperator::Gt | PathOperator::Ge) {
            numbers.into_iter().reduce(f64::max)
        } else {
            numbers.into_iter().reduce(f64::min)
        };
        let matched = bound.is_some_and(|bound| ordering_matches(&Value::from(bound)));
        if matched {
            assert!(!values.is_empty());
        }
        matched
    }

    pub(crate) fn matches_values(&self, values: &[&Value]) -> bool {
        match self.op {
            PathOperator::Exists => !values.is_empty(),
            PathOperator::Eq => self.matches_equality(values),
            PathOperator::Ne => self.matches_inequality(values),
            PathOperator::Gt | PathOperator::Ge | PathOperator::Lt | PathOperator::Le => {
                self.matches_ordering_values(values)
            }
            PathOperator::In => self.matches_in_values(values),
            PathOperator::ContainsAny | PathOperator::ContainsAll => {
                self.matches_contains_set_values(values)
            }
            PathOperator::Text => self.matches_text_operator(values),
            PathOperator::Contains => self.matches_contains_operator(values),
        }
    }

    fn matches_equality(&self, values: &[&Value]) -> bool {
        let target = self.value.as_ref();
        let matched = values.iter().any(|value| match value {
            Value::Array(items) => items.iter().any(|item| Some(item) == target),
            _ => Some(*value) == target,
        });
        if matched {
            assert!(!values.is_empty());
        }
        matched
    }

    fn matches_inequality(&self, values: &[&Value]) -> bool {
        let target = self.value.as_ref();
        let has_non_null = values.iter().any(|value| !value.is_null());
        let matched = has_non_null
            && !values.iter().any(|value| match value {
                Value::Array(items) => items.iter().any(|item| Some(item) == target),
                _ => Some(*value) == target,
            });
        if matched {
            assert!(has_non_null);
            assert!(!values.is_empty());
        }
        if values.is_empty() || values.iter().all(|value| value.is_null()) {
            assert!(!matched);
        }
        matched
    }

    fn matches_ordering_values(&self, values: &[&Value]) -> bool {
        let Some(target) = self.value.as_ref().and_then(PathScalar::from_json) else {
            return false;
        };
        let comparison = comparison_for(self.op);
        let matched = values.iter().any(|value| match value {
            Value::Array(items) => items
                .iter()
                .any(|item| value_ordering_matches(item, &target, comparison)),
            _ => value_ordering_matches(value, &target, comparison),
        });
        if matched {
            assert!(!values.is_empty());
        }
        matched
    }

    fn matches_in_values(&self, values: &[&Value]) -> bool {
        let Some(targets) = self.value.as_ref().and_then(Value::as_array) else {
            return false;
        };
        let matched = values.iter().any(|value| match value {
            Value::Array(items) => items
                .iter()
                .any(|item| targets.iter().any(|target| item == target)),
            _ => targets.iter().any(|target| *value == target),
        });
        if matched {
            assert!(!values.is_empty());
            assert!(!targets.is_empty());
        }
        matched
    }

    fn matches_contains_set_values(&self, values: &[&Value]) -> bool {
        assert!(matches!(
            self.op,
            PathOperator::ContainsAny | PathOperator::ContainsAll
        ));
        let Some(targets) = self.value.as_ref().and_then(Value::as_array) else {
            return false;
        };
        let matched = match self.op {
            PathOperator::ContainsAny => targets
                .iter()
                .any(|target| values.iter().any(|value| value_contains(value, target))),
            PathOperator::ContainsAll => targets
                .iter()
                .all(|target| values.iter().any(|value| value_contains(value, target))),
            _ => false,
        };
        if matched && !targets.is_empty() {
            assert!(!values.is_empty());
        }
        if values.is_empty() && matched {
            assert!(targets.is_empty());
        }
        matched
    }

    fn matches_text_operator(&self, values: &[&Value]) -> bool {
        let Some(target) = self.value.as_ref().and_then(Value::as_str) else {
            return false;
        };
        let tokens = text_tokens(target);
        let matched = values.iter().any(|value| match value {
            Value::String(text) => text_has_tokens(text, &tokens),
            Value::Array(items) => items
                .iter()
                .filter_map(Value::as_str)
                .any(|text| text_has_tokens(text, &tokens)),
            _ => false,
        });
        if matched && !tokens.is_empty() {
            assert!(!values.is_empty());
        }
        matched
    }

    fn matches_contains_operator(&self, values: &[&Value]) -> bool {
        let Some(target) = self.value.as_ref() else {
            return false;
        };
        let matched = values.iter().any(|value| value_contains(value, target));
        if matched {
            assert!(!values.is_empty());
            assert!(self.value.is_some());
        }
        matched
    }

    fn matching_docs(&self, index: &PathIndex) -> Option<BTreeSet<u32>> {
        if !matches!(self.scope, FilterScope::Span | FilterScope::Any) {
            assert!(self.scope != FilterScope::Span && self.scope != FilterScope::Any);
            return None;
        }
        assert!(matches!(self.scope, FilterScope::Span | FilterScope::Any));

        let docs = match self.op {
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
        };
        if matches!(
            self.op,
            PathOperator::ContainsAny
                | PathOperator::ContainsAll
                | PathOperator::Text
                | PathOperator::Contains
        ) {
            assert!(docs.is_none());
        }
        if docs.is_some() {
            assert!(matches!(
                self.op,
                PathOperator::Exists
                    | PathOperator::Eq
                    | PathOperator::Ne
                    | PathOperator::Gt
                    | PathOperator::Ge
                    | PathOperator::Lt
                    | PathOperator::Le
                    | PathOperator::In
            ));
        }
        docs
    }

    /// Documents that satisfy this predicate when only one path entry was
    /// read. `None` means the predicate shape is not answerable from one
    /// entry and the caller must fall back. Scope is decided by the caller.
    pub(crate) fn matching_entry_docs(&self, entry: &PathEntry) -> Option<BTreeSet<u32>> {
        let docs = match self.op {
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
        };
        if matches!(
            self.op,
            PathOperator::ContainsAny
                | PathOperator::ContainsAll
                | PathOperator::Text
                | PathOperator::Contains
        ) {
            assert!(docs.is_none());
        }
        if docs.is_some() {
            assert!(matches!(
                self.op,
                PathOperator::Exists
                    | PathOperator::Eq
                    | PathOperator::Ne
                    | PathOperator::Gt
                    | PathOperator::Ge
                    | PathOperator::Lt
                    | PathOperator::Le
                    | PathOperator::In
            ));
        }
        docs
    }
}

fn scalar(value: &Value) -> bool {
    let is_scalar = PathScalar::from_json(value).is_some();
    if matches!(value, Value::Array(_) | Value::Object(_) | Value::Null) {
        assert!(!is_scalar);
    }
    is_scalar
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

fn value_ordering_matches(value: &Value, target: &PathScalar, comparison: PathComparison) -> bool {
    let Some(scalar) = PathScalar::from_json(value) else {
        return false;
    };
    let matched = scalar
        .compare(target)
        .is_some_and(|ordering| comparison_matches(ordering, comparison));
    if matched {
        assert!(PathScalar::from_json(value).is_some());
    }
    matched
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
    let values = resolve_value(value, &path.segments()[1..]);
    if path.segments().len() == 1 {
        assert_eq!(values.len(), 1);
    }
    values
}

/// The values a `trace.*` path resolves to in a trace view object.
pub(crate) fn resolve_trace_path<'a>(view: &'a Value, path: &Path) -> Vec<&'a Value> {
    let Some(PathSegment::Key(root)) = path.segments().first() else {
        return Vec::new();
    };
    if root != "trace" {
        return Vec::new();
    }
    let values = resolve_value(view, &path.segments()[1..]);
    if path.segments().len() == 1 {
        assert_eq!(values.len(), 1);
    }
    values
}

/// The values a path's remaining segments resolve to inside `value`.
pub(crate) fn resolve_value<'a>(value: &'a Value, segments: &[PathSegment]) -> Vec<&'a Value> {
    let Some((segment, rest)) = segments.split_first() else {
        let values = vec![value];
        assert_eq!(values.len(), 1);
        assert!(std::ptr::eq(values[0], value));
        return values;
    };
    assert!(!segments.is_empty());

    let values = match segment {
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
    };
    if matches!(segment, PathSegment::Wildcard)
        && matches!(value, Value::Array(items) if items.is_empty())
    {
        assert!(values.is_empty());
    }
    values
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
    let selected = earliest(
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
    .or_else(|| earliest(&mut spans.iter().copied()));
    if spans.is_empty() {
        assert!(selected.is_none());
    }
    if let Some(span) = selected {
        assert!(
            spans
                .iter()
                .any(|candidate| candidate.span_id == span.span_id)
        );
    }
    selected
}

fn trace_view(spans: &[&Span], schema: Option<&NamespaceSchema>) -> Value {
    let mut view = base_trace_view(spans);
    assert!(view.is_object());
    apply_trace_rollups(&mut view, schema, spans);
    assert!(view.is_object());
    view
}

fn trace_status(spans: &[&Span]) -> &'static str {
    let status = spans
        .iter()
        .map(|span| Status::from_span(&span.status))
        .max()
        .unwrap_or(Status::Ok);
    let name = status.as_str();
    if spans.is_empty() {
        assert_eq!(name, "ok");
    }
    assert!(matches!(name, "ok" | "timeout" | "error"));
    name
}

fn trace_duration_ms(spans: &[&Span]) -> i64 {
    let start = spans.iter().map(|span| span.start_time).min();
    let end = spans
        .iter()
        .map(|span| span.end_time.unwrap_or(span.start_time))
        .max();
    let duration_ms = match (start, end) {
        (Some(start), Some(end)) => (end - start).num_milliseconds(),
        _ => 0,
    };
    assert_eq!(start.is_some(), end.is_some());
    if spans.is_empty() {
        assert_eq!(duration_ms, 0);
    }
    duration_ms
}

fn trace_score_bounds(spans: &[&Span]) -> (Option<f64>, Option<f64>) {
    let scores: Vec<f64> = spans
        .iter()
        .flat_map(|span| span.scores.iter())
        .map(|score| score.value)
        .collect();
    let max_score = scores.iter().copied().reduce(f64::max);
    let min_score = scores.iter().copied().reduce(f64::min);
    assert_eq!(max_score.is_some(), min_score.is_some());
    if scores.is_empty() {
        assert!(max_score.is_none());
        assert!(min_score.is_none());
    }
    (max_score, min_score)
}

fn trace_max_latency_ms(spans: &[&Span]) -> i64 {
    let max_latency_ms = spans
        .iter()
        .filter_map(|span| {
            span.end_time
                .map(|end| (end - span.start_time).num_milliseconds())
        })
        .max()
        .unwrap_or(0);
    if spans.is_empty() {
        assert_eq!(max_latency_ms, 0);
    }
    if max_latency_ms != 0 {
        assert!(spans.iter().any(|span| span.end_time.is_some()));
    }
    max_latency_ms
}

fn base_trace_view(spans: &[&Span]) -> Value {
    let root = root_span(spans);
    let status = trace_status(spans);
    let models: BTreeSet<String> = spans.iter().filter_map(|span| span.model.clone()).collect();
    let total_cost: f64 = spans.iter().filter_map(|span| span.cost_usd).sum();
    let total_tokens: u64 = spans
        .iter()
        .filter_map(|span| span.tokens.as_ref())
        .map(|tokens| u64::from(tokens.total))
        .sum();
    let duration_ms = trace_duration_ms(spans);
    let error_count = spans
        .iter()
        .filter(|span| span.status == SpanStatus::Error)
        .count();
    let has_error = error_count > 0;
    let (max_score, min_score) = trace_score_bounds(spans);
    let max_latency_ms = trace_max_latency_ms(spans);
    let tool_calls = spans
        .iter()
        .filter(|span| span.span_type == tracelake_core::SpanType::Tool)
        .count();
    let span_types: BTreeSet<String> = spans
        .iter()
        .map(|span| span_type_name(&span.span_type).to_string())
        .collect();
    if spans.is_empty() {
        assert!(root.is_none());
        assert_eq!(status, "ok");
    }

    let view = json!({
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
    assert_eq!(has_error, error_count > 0);
    assert_eq!(view["span_count"].as_u64(), Some(spans.len() as u64));
    view
}

fn apply_trace_rollups(view: &mut Value, schema: Option<&NamespaceSchema>, spans: &[&Span]) {
    let Some(schema) = schema else {
        assert!(schema.is_none());
        return;
    };
    let Value::Object(map) = view else {
        assert!(!view.is_object());
        return;
    };
    let before = map.len();
    for (path, definition) in &schema.paths {
        let Some(rollup) = &definition.rollup else {
            continue;
        };
        let Some(name) = path.strip_prefix("trace.") else {
            continue;
        };
        map.insert(name.to_string(), compute_rollup(rollup, spans));
    }
    assert!(map.len() >= before);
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
        Rollup::Root { .. } => {
            let value = root_span(spans).and_then(|span| {
                resolve_span_path(span, &path)
                    .into_iter()
                    .find(|value| !value.is_null())
                    .cloned()
            });
            assert!(value.as_ref().is_none_or(|value| !value.is_null()));
            if spans.is_empty() {
                assert!(value.is_none());
            }
            value.unwrap_or(Value::Null)
        }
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
            assert!(value.is_some());
            value.map(Value::from).unwrap_or(Value::Null)
        }
        Rollup::Count { .. } => {
            let count = spans
                .iter()
                .filter(|span| {
                    resolve_span_path(span, &path)
                        .into_iter()
                        .any(|value| !value.is_null())
                })
                .count();
            assert!(count <= spans.len());
            Value::from(count)
        }
    }
}

fn span_type_name(span_type: &tracelake_core::SpanType) -> &'static str {
    let name = match span_type {
        tracelake_core::SpanType::Llm => "llm",
        tracelake_core::SpanType::Tool => "tool",
        tracelake_core::SpanType::Retriever => "retriever",
        tracelake_core::SpanType::Agent => "agent",
        tracelake_core::SpanType::Chain => "chain",
        tracelake_core::SpanType::Eval => "eval",
        tracelake_core::SpanType::System => "system",
        tracelake_core::SpanType::Custom(_) => "custom",
    };
    assert!(!name.is_empty());
    if matches!(span_type, tracelake_core::SpanType::Tool) {
        assert_eq!(name, "tool");
    }
    name
}

/// Validates paths requested through `TraceSearch.include_paths`.
pub fn validate_projection(paths: &[String]) -> Result<(), QueryError> {
    let mut validated = 0usize;
    for path in paths {
        let parsed = Path::parse(path)
            .map_err(|error| invalid(format!("invalid projection path '{path}': {error}")))?;
        let Some(PathSegment::Key(root)) = parsed.segments().first() else {
            return Err(invalid(format!("projection path '{path}' has no root")));
        };
        let valid_root =
            root == "trace" || matches!(root.as_str(), "attributes" | "input" | "output");
        if !valid_root {
            return Err(invalid(format!(
                "projection path '{path}' must start with attributes, input, output, or trace"
            )));
        }
        assert!(valid_root);
        assert!(!parsed.segments().is_empty());
        validated += 1;
    }
    assert_eq!(validated, paths.len());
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

fn is_trace_path(path: &str) -> bool {
    let trace_path = path == "trace" || path.starts_with("trace.");
    if path == "trace" {
        assert!(trace_path);
    }
    if path.starts_with("trace.") {
        assert!(trace_path);
    }
    trace_path
}

fn dedupe_non_null_values(values: Vec<&Value>) -> Vec<Value> {
    let input_len = values.len();
    let mut unique: Vec<Value> = Vec::new();
    for value in values {
        if value.is_null() || unique.iter().any(|seen| seen == value) {
            continue;
        }
        unique.push(value.clone());
    }
    assert!(unique.len() <= input_len);
    assert!(unique.iter().all(|value| !value.is_null()));
    unique
}

/// Projects selected paths, including declared trace rollups.
pub fn project_trace_paths_with_schema(
    spans: &[&Span],
    paths: &[String],
    schema: Option<&NamespaceSchema>,
) -> Result<BTreeMap<String, Vec<Value>>, QueryError> {
    let mut projected = BTreeMap::new();
    if paths.is_empty() {
        assert!(projected.is_empty());
        return Ok(projected);
    }

    let uses_trace = paths.iter().any(|path| is_trace_path(path));
    let view = uses_trace.then(|| trace_view(spans, schema));
    assert_eq!(view.is_some(), uses_trace);

    for path_text in paths {
        let path = Path::parse(path_text)
            .map_err(|error| invalid(format!("invalid projection path '{path_text}': {error}")))?;
        let values: Vec<&Value> = if is_trace_path(path_text) {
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

        let unique = dedupe_non_null_values(values);
        if !unique.is_empty() {
            projected.insert(path_text.clone(), unique);
        }
    }

    assert!(projected.len() <= paths.len());
    assert!(projected.values().all(|values| !values.is_empty()));
    Ok(projected)
}

fn text_tokens(text: &str) -> Vec<String> {
    let tokens: Vec<String> = text
        .split(|character: char| !character.is_alphanumeric())
        .filter(|token| !token.is_empty())
        .map(str::to_lowercase)
        .collect();
    assert!(tokens.iter().all(|token| !token.is_empty()));
    if text.trim().is_empty() {
        assert!(tokens.is_empty());
    }
    tokens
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
    assert!(tokens.iter().all(|token| !token.is_empty()));
    let present: BTreeSet<String> = text_tokens(text).into_iter().collect();
    let matched = tokens.iter().all(|token| present.contains(token));
    if present.is_empty() {
        assert!(!matched || tokens.is_empty());
    }
    matched
}

/// A single-token, `attributes.*` text predicate that the segment JSON index
/// can prefilter. Anything else falls back to the exact span scan.
pub(crate) fn indexed_text_filter(filter: &PathFilter) -> Option<(&str, &str)> {
    let PathFilter::Predicate(predicate) = filter else {
        return None;
    };
    let indexable_shape = predicate.op == PathOperator::Text
        && matches!(predicate.scope, FilterScope::Span | FilterScope::Any)
        && predicate.path.starts_with("attributes.")
        && !predicate.path.contains(['[', ']', '"', ':']);
    if !indexable_shape {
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
    let indexed = Some((predicate.path.as_str(), text));
    if let Some((path, text)) = indexed {
        assert!(path.starts_with("attributes."));
        assert!(!text.is_empty());
        assert!(
            text.chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
        );
    }
    indexed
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
    fn and_candidates_intersect_traces_not_spans() {
        let spans = trace_spans();
        let index = PathIndex::from_spans(&spans).unwrap();
        let filter = PathFilter::And(vec![
            predicate(
                FilterScope::Any,
                "attributes.user_id",
                PathOperator::Eq,
                Some(json!("u1")),
            ),
            predicate(
                FilterScope::Any,
                "attributes.tool",
                PathOperator::Eq,
                Some(json!("search")),
            ),
        ]);

        assert_eq!(
            filter.matching_trace_ids(&index),
            Some(["trace-a".to_string()].into_iter().collect())
        );
    }

    #[test]
    fn trace_status_uses_core_severity_and_names() {
        assert_eq!(trace_status(&[]), "ok");
        for (status, expected) in [
            (SpanStatus::Ok, "ok"),
            (SpanStatus::Timeout, "timeout"),
            (SpanStatus::Error, "error"),
        ] {
            let mut root = trace_spans().remove(0);
            root.status = status;
            assert_eq!(trace_status(&[&root]), expected);
        }
    }

    #[test]
    fn nested_filters_validate_and_intersect_path_candidates() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();
        let user = predicate(
            FilterScope::Any,
            "attributes.user_id",
            PathOperator::Eq,
            Some(json!("u1")),
        );
        let tags = predicate(
            FilterScope::Span,
            "attributes.score",
            PathOperator::Ge,
            Some(json!(0.9)),
        );
        let matching = PathFilter::And(vec![user.clone(), tags.clone()]);
        matching.validate().expect("nested filter should validate");
        assert!(matching.matches_trace_spans(&trace_a));

        let index = PathIndex::from_spans(&spans).unwrap();
        assert_eq!(
            matching.matching_trace_ids(&index).unwrap(),
            ["trace-a".to_string()].into_iter().collect()
        );

        let negated = PathFilter::Not(Box::new(PathFilter::Or(vec![user, tags])));
        negated.validate().expect("negated filter should validate");
        assert!(!negated.matches_trace_spans(&trace_a));
        assert!(negated.matching_trace_ids(&index).is_none());
    }

    #[test]
    fn ne_index_matches_only_present_unequal_docs() {
        let spans = vec![
            span(
                "trace-unequal",
                "root-unequal",
                None,
                json!({"score": 4}),
                SpanStatus::Ok,
            ),
            span(
                "trace-null",
                "root-null",
                None,
                json!({"score": null}),
                SpanStatus::Ok,
            ),
            span(
                "trace-missing",
                "root-missing",
                None,
                json!({}),
                SpanStatus::Ok,
            ),
        ];
        let refs: Vec<&Span> = spans.iter().collect();
        let filter = predicate(
            FilterScope::Any,
            "attributes.score",
            PathOperator::Ne,
            Some(json!(5)),
        );
        assert!(filter.matches_trace_spans(&refs));
        let index = PathIndex::from_spans(&spans).unwrap();
        assert_eq!(
            filter.matching_trace_ids(&index),
            Some(
                ["trace-unequal".to_string()]
                    .into_iter()
                    .collect::<BTreeSet<String>>()
            )
        );
        let PathFilter::Predicate(predicate) = filter else {
            panic!("expected one predicate");
        };
        let entry = index
            .entry("attributes.score")
            .expect("score path should be indexed");
        let docs = predicate
            .matching_entry_docs(entry)
            .expect("ne is answerable from one path entry");
        assert!(docs.contains(&0));
        assert!(!docs.contains(&1));
        assert!(!docs.contains(&2));
    }

    #[test]
    fn ne_segment_bounds_prune_equal_values_and_keep_missing_paths_conservative() {
        let spans = vec![
            span(
                "trace-ne",
                "root-ne",
                None,
                json!({"score": 5}),
                SpanStatus::Ok,
            ),
            span(
                "trace-ne",
                "second-ne",
                Some("root-ne"),
                json!({"score": 5}),
                SpanStatus::Ok,
            ),
            span(
                "trace-ne",
                "third-ne",
                Some("root-ne"),
                json!({}),
                SpanStatus::Ok,
            ),
        ];
        let refs: Vec<&Span> = spans.iter().collect();
        let filter = predicate(
            FilterScope::Any,
            "attributes.score",
            PathOperator::Ne,
            Some(json!(5)),
        );
        let index = PathIndex::from_spans(&spans).unwrap();
        let stats = SegmentStats {
            span_count: spans.len() as u64,
            paths: index.stats(),
            paths_indexed: true,
            ..SegmentStats::default()
        };
        assert!(!filter.matches_trace_spans(&refs));
        assert!(filter.may_match_segment(&stats));

        let all_equal = &spans[..2];
        let index = PathIndex::from_spans(all_equal).unwrap();
        let stats = SegmentStats {
            span_count: all_equal.len() as u64,
            paths: index.stats(),
            paths_indexed: true,
            ..SegmentStats::default()
        };
        assert!(!filter.matches_trace_spans(&all_equal.iter().collect::<Vec<_>>()));
        assert!(!filter.may_match_segment(&stats));

        let equal = predicate(
            FilterScope::Any,
            "attributes.score",
            PathOperator::Eq,
            Some(json!(5)),
        );
        let truncated = SegmentStats {
            paths_truncated: true,
            ..stats
        };
        assert!(equal.may_match_segment(&truncated));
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
    fn operator_helpers_split_match_semantics() {
        let values = [json!(null), json!(1), json!("two")];
        let refs: Vec<&Value> = values.iter().collect();
        let predicate_value = |op: PathOperator, value: Value| match predicate(
            FilterScope::Any,
            "attributes.x",
            op,
            Some(value),
        ) {
            PathFilter::Predicate(predicate) => predicate,
            _ => panic!("expected one predicate"),
        };

        let eq = predicate_value(PathOperator::Eq, json!(1));
        assert!(eq.matches_values(&refs));
        assert!(!eq.matches_values(&[&values[0]]));

        let gt = predicate_value(PathOperator::Gt, json!(0));
        assert!(gt.matches_values(&refs));

        let contains = predicate_value(PathOperator::Contains, json!("tw"));
        assert!(contains.matches_values(&refs));

        let text = predicate_value(PathOperator::Text, json!("TWO"));
        assert!(text.matches_values(&refs));

        let in_filter = predicate_value(PathOperator::In, json!([3, "two"]));
        assert!(in_filter.matches_values(&refs));

        let contains_all = predicate_value(PathOperator::ContainsAll, json!(["two"]));
        assert!(contains_all.matches_values(&refs));
    }

    #[test]
    fn trace_view_helpers_summarize_empty_and_present_spans() {
        let spans = trace_spans();
        let trace_a: Vec<&Span> = spans
            .iter()
            .filter(|span| span.trace_id == "trace-a")
            .collect();
        let empty: Vec<&Span> = Vec::new();

        assert_eq!(trace_status(&trace_a), "error");
        assert_eq!(trace_status(&empty), "ok");
        assert_eq!(trace_duration_ms(&empty), 0);
        assert_eq!(trace_score_bounds(&empty), (None, None));
        assert_eq!(trace_score_bounds(&trace_a), (Some(0.95), Some(0.4)));
        assert_eq!(trace_max_latency_ms(&empty), 0);
    }

    #[test]
    fn dedupe_non_null_values_drops_nulls_and_duplicates() {
        let values = [json!(1), json!(null), json!(1), json!("a"), json!(1)];
        let refs: Vec<&Value> = values.iter().collect();

        assert_eq!(dedupe_non_null_values(refs), vec![json!(1), json!("a")]);
        assert!(dedupe_non_null_values(Vec::new()).is_empty());
    }

    #[test]
    fn text_tokens_are_lowercase_non_empty_words() {
        assert_eq!(
            text_tokens("Hello, WORLD!"),
            vec!["hello".to_string(), "world".to_string()]
        );
        assert!(text_tokens("   ").is_empty());

        let tokens = vec!["hello".to_string(), "world".to_string()];
        assert!(text_has_tokens("the World is hello", &tokens));
        assert!(!text_has_tokens("hello", &tokens));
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
