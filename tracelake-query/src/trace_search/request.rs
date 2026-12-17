//! The body of `POST /v1/traces/search` and its validation.
//!
//! Every field is checked before any data is read: an unknown field, an empty
//! value list, a range whose minimum is above its maximum, a payload path, a
//! malformed text query, or a cursor from another search is a client error.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tracelake_compact::{TextIndexError, validate_text_query};
use tracelake_core::{Path, PathSegment, SpanStatus};

use crate::path_filter::{FilterScope, PathFilter};
use crate::trace_fetch::QueryError;

/// Page size when a request does not set `limit`.
pub const DEFAULT_PAGE_LIMIT: usize = 50;

/// Largest page a request may ask for.
pub const MAX_PAGE_LIMIT: usize = 1_000;

/// Prefix of a custom span type's filter string, e.g. `custom:workflow`.
pub const CUSTOM_SPAN_TYPE_PREFIX: &str = "custom:";

/// The built-in span type strings a `span_type` filter may name.
pub const BUILT_IN_SPAN_TYPES: [&str; 7] = [
    "llm",
    "tool",
    "retriever",
    "agent",
    "chain",
    "eval",
    "system",
];

/// One value or a list of values. A list must not be empty.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OneOrMany<T> {
    /// A single value.
    One(T),
    /// Several values; a trace matches when it matches any of them.
    Many(Vec<T>),
}

impl<T> OneOrMany<T> {
    /// The values as a list.
    pub fn into_vec(self) -> Vec<T> {
        match self {
            OneOrMany::One(value) => vec![value],
            OneOrMany::Many(values) => values,
        }
    }
}

/// An inclusive numeric range; either end may be left open.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValueRange {
    /// Inclusive lower bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Inclusive upper bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}

impl ValueRange {
    /// Whether a value lies within the range.
    pub fn contains(&self, value: f64) -> bool {
        self.min.is_none_or(|min| value >= min) && self.max.is_none_or(|max| value <= max)
    }
}

/// Whether a score filter looks at single spans or at the trace value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScoreScope {
    /// Some span has a score of this name within the range.
    Span,
    /// The trace's value for the name (its maximum over spans) is within the range.
    Trace,
}

/// One entry of `scores`: a named score and the range it must fall in.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScoreFilter {
    /// Score name, matched exactly.
    pub name: String,
    /// Whether the range applies to spans or to the trace value.
    pub scope: ScoreScope,
    /// Inclusive lower bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Inclusive upper bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}

impl ScoreFilter {
    /// The score bounds as a range.
    pub fn range(&self) -> ValueRange {
        ValueRange {
            min: self.min,
            max: self.max,
        }
    }
}

/// What search results are ordered by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortBy {
    /// Trace start time.
    #[default]
    Date,
    /// Trace duration.
    Duration,
    /// Trace cost.
    Cost,
    /// Trace token total.
    Tokens,
    /// Number of spans with status error.
    Errors,
    /// A score value: one name, or the highest score of any name.
    Score,
}

/// Sort direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortOrder {
    /// Largest value first.
    #[default]
    Desc,
    /// Smallest value first.
    Asc,
}

/// The requested order. Traces without a value come last in both orders and
/// ties are broken by trace id, ascending.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SortSpec {
    /// The value to order by.
    #[serde(default)]
    pub by: SortBy,
    /// The direction.
    #[serde(default)]
    pub order: SortOrder,
    /// Score name for `by: score`; without one the highest score of any name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score_name: Option<String>,
}

/// The JSON body of `POST /v1/traces/search`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRequest {
    /// Tenant to search.
    pub tenant_id: String,
    /// Namespace to search.
    pub namespace: String,
    /// Inclusive lower bound on trace start time.
    #[serde(default)]
    pub time_start: Option<DateTime<Utc>>,
    /// Inclusive upper bound on trace start time.
    #[serde(default)]
    pub time_end: Option<DateTime<Utc>>,
    /// Trace status, one or several.
    #[serde(default)]
    pub status: Option<OneOrMany<SpanStatus>>,
    /// A model some span used.
    #[serde(default)]
    pub model: Option<OneOrMany<String>>,
    /// Same as `model`; a request may use one of the two.
    #[serde(default)]
    pub models: Option<OneOrMany<String>>,
    /// A span type some span has.
    #[serde(default)]
    pub span_type: Option<OneOrMany<String>>,
    /// Same as `span_type`.
    #[serde(default)]
    pub span_types: Option<OneOrMany<String>>,
    /// A tag some span carries.
    #[serde(default)]
    pub tag: Option<OneOrMany<String>>,
    /// Same as `tag`.
    #[serde(default)]
    pub tags: Option<OneOrMany<String>>,
    /// Prefixes of the root span name, case-sensitive.
    #[serde(default)]
    pub root_name_prefix: Option<OneOrMany<String>>,
    /// Some finished span's duration, in milliseconds.
    #[serde(default)]
    pub span_latency_ms: Option<ValueRange>,
    /// The trace duration, in milliseconds.
    #[serde(default)]
    pub trace_latency_ms: Option<ValueRange>,
    /// Some span's cost in USD.
    #[serde(default)]
    pub span_cost_usd: Option<ValueRange>,
    /// The trace cost in USD.
    #[serde(default)]
    pub trace_cost_usd: Option<ValueRange>,
    /// Score ranges; every entry must hold.
    #[serde(default)]
    pub scores: Vec<ScoreFilter>,
    /// Full-text query in Tantivy syntax.
    #[serde(default)]
    pub text_query: Option<String>,
    /// Custom path predicate tree.
    #[serde(default)]
    pub filter: Option<PathFilter>,
    /// Result order.
    #[serde(default)]
    pub sort: Option<SortSpec>,
    /// Page size, 1 to 1000.
    #[serde(default)]
    pub limit: Option<usize>,
    /// `next_cursor` of the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// The validated filters of a search, with every value list normalized
/// (sorted, deduplicated) so that equal searches compare and fingerprint
/// equal however they were written.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
pub struct SearchFilters {
    /// Inclusive lower bound on trace start time.
    pub time_start: Option<DateTime<Utc>>,
    /// Inclusive upper bound on trace start time.
    pub time_end: Option<DateTime<Utc>>,
    /// Accepted trace statuses; empty = any.
    pub statuses: Vec<String>,
    /// Models, any of which some span must use; empty = any.
    pub models: Vec<String>,
    /// Span types, any of which some span must have; empty = any.
    pub span_types: Vec<String>,
    /// Tags, any of which some span must carry; empty = any.
    pub tags: Vec<String>,
    /// Root name prefixes; empty = any.
    pub root_name_prefixes: Vec<String>,
    /// Span duration range.
    pub span_latency_ms: Option<ValueRange>,
    /// Trace duration range.
    pub trace_latency_ms: Option<ValueRange>,
    /// Span cost range.
    pub span_cost_usd: Option<ValueRange>,
    /// Trace cost range.
    pub trace_cost_usd: Option<ValueRange>,
    /// Score ranges.
    pub scores: Vec<ScoreFilter>,
    /// Full-text query.
    pub text_query: Option<String>,
    /// Custom path filter.
    pub filter: Option<PathFilter>,
}

/// A validated search: filters, order, page size, and the cursor text.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchPlan {
    /// Tenant to search.
    pub tenant_id: String,
    /// Namespace to search.
    pub namespace: String,
    /// What a trace must satisfy.
    pub filters: SearchFilters,
    /// Result order.
    pub sort: SortSpec,
    /// Page size.
    pub limit: usize,
    /// Cursor text as sent; decoded against the plan's fingerprint.
    pub cursor: Option<String>,
}

impl SearchRequest {
    /// Parses a request body. Any JSON or shape problem, including an
    /// unknown field, is an invalid query.
    pub fn from_json(bytes: &[u8]) -> Result<Self, QueryError> {
        serde_json::from_slice(bytes)
            .map_err(|error| invalid(format!("invalid search body: {error}")))
    }

    /// Validates every field and normalizes the filters.
    pub fn into_plan(self) -> Result<SearchPlan, QueryError> {
        tracelake_core::namespace_prefix(&self.tenant_id, &self.namespace)?;
        let limit = validate_limit(self.limit)?;
        let sort = validate_sort(self.sort.unwrap_or_default())?;
        let filters = SearchFilters {
            time_start: self.time_start,
            time_end: self.time_end,
            statuses: normalize("status", self.status.map(statuses_as_strings))?,
            models: normalize("model", either("model", self.model, self.models)?)?,
            span_types: validate_span_types(either("span_type", self.span_type, self.span_types)?)?,
            tags: normalize("tag", either("tag", self.tag, self.tags)?)?,
            root_name_prefixes: normalize("root_name_prefix", self.root_name_prefix)?,
            span_latency_ms: validate_range("span_latency_ms", self.span_latency_ms)?,
            trace_latency_ms: validate_range("trace_latency_ms", self.trace_latency_ms)?,
            span_cost_usd: validate_range("span_cost_usd", self.span_cost_usd)?,
            trace_cost_usd: validate_range("trace_cost_usd", self.trace_cost_usd)?,
            scores: validate_scores(self.scores)?,
            text_query: validate_text(self.text_query)?,
            filter: validate_filter(self.filter)?,
        };
        validate_time(&filters)?;
        Ok(SearchPlan {
            tenant_id: self.tenant_id,
            namespace: self.namespace,
            filters,
            sort,
            limit,
            cursor: self.cursor,
        })
    }
}

fn invalid(reason: impl Into<String>) -> QueryError {
    QueryError::InvalidQuery {
        reason: reason.into(),
    }
}

fn validate_limit(limit: Option<usize>) -> Result<usize, QueryError> {
    let limit = limit.unwrap_or(DEFAULT_PAGE_LIMIT);
    if limit == 0 || limit > MAX_PAGE_LIMIT {
        return Err(invalid(format!(
            "limit must be between 1 and {MAX_PAGE_LIMIT}, got {limit}"
        )));
    }
    Ok(limit)
}

fn validate_sort(sort: SortSpec) -> Result<SortSpec, QueryError> {
    match (&sort.by, &sort.score_name) {
        (SortBy::Score, Some(name)) if name.is_empty() => {
            Err(invalid("sort.score_name must not be empty"))
        }
        (SortBy::Score, _) | (_, None) => Ok(sort),
        (_, Some(_)) => Err(invalid(
            "sort.score_name is only allowed with by = \"score\"",
        )),
    }
}

fn statuses_as_strings(statuses: OneOrMany<SpanStatus>) -> OneOrMany<String> {
    OneOrMany::Many(
        statuses
            .into_vec()
            .iter()
            .map(|status| status_name(status).to_string())
            .collect(),
    )
}

/// The lower-case name of a status, as it appears in requests and responses.
pub fn status_name(status: &SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Error => "error",
        SpanStatus::Timeout => "timeout",
    }
}

/// The singular or the plural spelling of a filter, refusing both at once.
fn either(
    name: &str,
    singular: Option<OneOrMany<String>>,
    plural: Option<OneOrMany<String>>,
) -> Result<Option<OneOrMany<String>>, QueryError> {
    match (singular, plural) {
        (Some(_), Some(_)) => Err(invalid(format!("use either {name} or {name}s, not both"))),
        (singular, plural) => Ok(singular.or(plural)),
    }
}

/// Sorts and deduplicates a value list; an empty list is refused.
fn normalize(name: &str, values: Option<OneOrMany<String>>) -> Result<Vec<String>, QueryError> {
    let Some(values) = values else {
        return Ok(Vec::new());
    };
    let mut values = values.into_vec();
    if values.is_empty() {
        return Err(invalid(format!("{name} must not be an empty list")));
    }
    values.sort();
    values.dedup();
    Ok(values)
}

fn validate_span_types(values: Option<OneOrMany<String>>) -> Result<Vec<String>, QueryError> {
    let values = normalize("span_type", values)?;
    for value in &values {
        let custom = value
            .strip_prefix(CUSTOM_SPAN_TYPE_PREFIX)
            .is_some_and(|name| !name.is_empty());
        if !custom && !BUILT_IN_SPAN_TYPES.contains(&value.as_str()) {
            return Err(invalid(format!(
                "unknown span_type '{value}': use one of {} or custom:<name>",
                BUILT_IN_SPAN_TYPES.join(", ")
            )));
        }
    }
    Ok(values)
}

fn validate_range(name: &str, range: Option<ValueRange>) -> Result<Option<ValueRange>, QueryError> {
    let Some(range) = range else {
        return Ok(None);
    };
    if let (Some(min), Some(max)) = (range.min, range.max)
        && min > max
    {
        return Err(invalid(format!(
            "{name}.min {min} is above {name}.max {max}"
        )));
    }
    Ok(Some(range))
}

fn validate_scores(mut scores: Vec<ScoreFilter>) -> Result<Vec<ScoreFilter>, QueryError> {
    for score in &scores {
        if score.name.is_empty() {
            return Err(invalid("scores[].name must not be empty"));
        }
        validate_range(&format!("scores.{}", score.name), Some(score.range()))?;
    }
    scores.sort_by(|a, b| {
        a.name.cmp(&b.name).then_with(|| {
            serde_json::to_string(a)
                .ok()
                .cmp(&serde_json::to_string(b).ok())
        })
    });
    scores.dedup();
    Ok(scores)
}

fn validate_time(filters: &SearchFilters) -> Result<(), QueryError> {
    if let (Some(start), Some(end)) = (filters.time_start, filters.time_end)
        && start > end
    {
        return Err(invalid("time_start is after time_end"));
    }
    Ok(())
}

/// Refuses a text query over a size limit or one the parser cannot read.
fn validate_text(text_query: Option<String>) -> Result<Option<String>, QueryError> {
    let Some(text_query) = text_query else {
        return Ok(None);
    };
    match validate_text_query(&text_query) {
        Ok(()) => Ok(Some(text_query)),
        Err(TextIndexError::Query(error)) => Err(invalid(format!("invalid text_query: {error}"))),
        Err(TextIndexError::QueryLimit(reason)) => {
            Err(invalid(format!("invalid text_query: {reason}")))
        }
        Err(error) => Err(error.into()),
    }
}

/// Validates a custom filter: the usual path and operator rules, and no
/// payload paths, because payloads are never read by a search.
fn validate_filter(filter: Option<PathFilter>) -> Result<Option<PathFilter>, QueryError> {
    let Some(filter) = filter else {
        return Ok(None);
    };
    filter.validate()?;
    check_no_payload_paths(&filter)?;
    Ok(Some(filter))
}

fn check_no_payload_paths(filter: &PathFilter) -> Result<(), QueryError> {
    match filter {
        PathFilter::Predicate(predicate) => {
            let parsed = Path::parse(&predicate.path).ok();
            if let Some(parsed) = &parsed {
                check_path_shape(&predicate.path, parsed.segments())?;
            }
            let root = parsed.and_then(|path| match path.segments().first() {
                Some(PathSegment::Key(root)) => Some(root.clone()),
                _ => None,
            });
            match root.as_deref() {
                Some("input" | "output") => Err(invalid(format!(
                    "payload paths are not searchable: '{}'",
                    predicate.path
                ))),
                _ if predicate.scope != FilterScope::Trace
                    && root.as_deref() != Some("attributes") =>
                {
                    Err(invalid(format!(
                        "span-scoped path '{}' must start with attributes",
                        predicate.path
                    )))
                }
                _ => Ok(()),
            }
        }
        PathFilter::And(filters) | PathFilter::Or(filters) => {
            filters.iter().try_for_each(check_no_payload_paths)
        }
        PathFilter::Not(filter) => check_no_payload_paths(filter),
    }
}

/// Refuses path shapes the segment path index does not record, which would
/// answer differently for hot and compacted spans: an array position
/// (`items[0]`), and a wildcard at the end (`tags[]`; use `contains` on
/// `tags`). A wildcard followed by a key (`items[].name`) is what the schema
/// lists for arrays of objects and is allowed.
fn check_path_shape(path: &str, segments: &[PathSegment]) -> Result<(), QueryError> {
    if segments
        .iter()
        .any(|segment| matches!(segment, PathSegment::Index(_)))
    {
        return Err(invalid(format!(
            "path '{path}' names an array position; filter on the array with contains, or on items[].key"
        )));
    }
    if matches!(segments.last(), Some(PathSegment::Wildcard)) {
        return Err(invalid(format!(
            "path '{path}' ends in []; filter on the array itself, e.g. with contains"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn plan(body: Value) -> Result<SearchPlan, QueryError> {
        let mut full = json!({ "tenant_id": "t", "namespace": "n" });
        if let (Value::Object(full), Value::Object(body)) = (&mut full, body) {
            full.extend(body);
        }
        SearchRequest::from_json(&serde_json::to_vec(&full).expect("json"))?.into_plan()
    }

    fn refused(body: Value) -> String {
        plan(body)
            .expect_err("request should be refused")
            .to_string()
    }

    #[test]
    fn an_empty_search_gets_the_defaults() {
        let plan = plan(json!({})).expect("valid");
        assert_eq!(plan.limit, DEFAULT_PAGE_LIMIT);
        assert_eq!(plan.sort, SortSpec::default());
        assert_eq!(plan.filters, SearchFilters::default());
    }

    #[test]
    fn value_lists_accept_one_or_many_and_are_normalized() {
        let plan = plan(json!({
            "status": ["timeout", "error", "error"],
            "models": "gpt-4o",
            "span_type": ["tool", "custom:step"],
            "tags": ["b", "a"],
            "root_name_prefix": "agent"
        }))
        .expect("valid");
        assert_eq!(plan.filters.statuses, vec!["error", "timeout"]);
        assert_eq!(plan.filters.models, vec!["gpt-4o"]);
        assert_eq!(plan.filters.span_types, vec!["custom:step", "tool"]);
        assert_eq!(plan.filters.tags, vec!["a", "b"]);
        assert_eq!(plan.filters.root_name_prefixes, vec!["agent"]);
    }

    #[test]
    fn equal_searches_written_differently_normalize_equal() {
        let one = plan(json!({ "model": "m", "status": "error" })).expect("valid");
        let two = plan(json!({ "models": ["m", "m"], "status": ["error"] })).expect("valid");
        assert_eq!(one.filters, two.filters);
    }

    #[test]
    fn malformed_fields_are_refused() {
        assert!(refused(json!({ "colour": "red" })).contains("unknown field"));
        assert!(refused(json!({ "include_paths": ["attributes.a"] })).contains("unknown field"));
        assert!(refused(json!({ "status": [] })).contains("empty"));
        assert!(refused(json!({ "status": "broken" })).contains("invalid search body"));
        assert!(refused(json!({ "model": "a", "models": "b" })).contains("not both"));
        assert!(refused(json!({ "span_type": "robot" })).contains("unknown span_type"));
        assert!(refused(json!({ "span_type": "custom:" })).contains("unknown span_type"));
        assert!(refused(json!({ "time_start": "yesterday" })).contains("invalid search body"));
        assert!(refused(json!({ "span_cost_usd": { "low": 1 } })).contains("unknown field"));
    }

    #[test]
    fn limits_ranges_and_times_are_checked() {
        assert!(refused(json!({ "limit": 0 })).contains("limit"));
        assert!(refused(json!({ "limit": 1001 })).contains("limit"));
        assert_eq!(plan(json!({ "limit": 1000 })).expect("valid").limit, 1000);
        assert!(refused(json!({ "trace_latency_ms": { "min": 5, "max": 1 } })).contains("above"));
        assert!(
            refused(json!({ "scores": [{ "name": "q", "scope": "span", "min": 1, "max": 0 }] }))
                .contains("above")
        );
        assert!(refused(json!({ "scores": [{ "name": "", "scope": "trace" }] })).contains("empty"));
        assert!(
            refused(json!({
                "time_start": "2026-01-02T00:00:00Z",
                "time_end": "2026-01-01T00:00:00Z"
            }))
            .contains("after")
        );
    }

    #[test]
    fn sort_is_validated() {
        let sort = plan(json!({ "sort": { "by": "score", "order": "asc", "score_name": "q" } }))
            .expect("valid")
            .sort;
        assert_eq!(sort.by, SortBy::Score);
        assert_eq!(sort.order, SortOrder::Asc);
        assert!(refused(json!({ "sort": { "by": "cost", "score_name": "q" } })).contains("score"));
        assert!(refused(json!({ "sort": { "by": "name" } })).contains("invalid search body"));
    }

    #[test]
    fn text_and_custom_filters_are_checked_before_any_read() {
        assert!(refused(json!({ "text_query": "(refund" })).contains("invalid text_query"));
        let payload = json!({ "filter": { "predicate": {
            "scope": "any", "path": "input.prompt", "op": "exists" } } });
        assert!(refused(payload).contains("payload paths are not searchable"));
        let nested = json!({ "filter": { "not": { "predicate": {
            "scope": "root", "path": "output.text", "op": "contains", "value": "x" } } } });
        assert!(refused(nested).contains("payload paths are not searchable"));
        let trace = json!({ "filter": { "predicate": {
            "scope": "trace", "path": "trace.status", "op": "eq", "value": "error" } } });
        assert!(plan(trace).is_ok());
        let contains = json!({ "filter": { "predicate": {
            "scope": "all", "path": "attributes.tags", "op": "contains", "value": "a" } } });
        assert!(plan(contains).is_ok());
        for path in [
            "attributes.tags[]",
            "attributes.items[0].name",
            "trace.attributes.tags[]",
        ] {
            let scope = if path.starts_with("trace.") {
                "trace"
            } else {
                "any"
            };
            let filter = json!({ "filter": { "predicate": {
                "scope": scope, "path": path, "op": "eq", "value": "a" } } });
            assert!(refused(filter).contains("path"), "{path}");
        }
        let nested = json!({ "filter": { "predicate": {
            "scope": "any", "path": "attributes.items[].name", "op": "eq", "value": "a" } } });
        assert!(plan(nested).is_ok());
    }
}
