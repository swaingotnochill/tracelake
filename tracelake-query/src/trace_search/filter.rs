//! Structural filters and sort values over summary tables.
//!
//! A [`Criteria`] is built once per search from the validated filters. For
//! each table it is narrowed to a [`TableCriteria`] that names the wanted
//! models, tags, span types and score names by the table's dictionary ids, so
//! testing a trace compares integers. A value a table's dictionary lacks
//! cannot match any trace of that table, which lets a whole table be skipped.

use tracelake_core::SummaryTable;
use tracelake_core::trace_summary::{Status, duration_ms};

use super::order::SortValue;
use super::request::{ScoreFilter, ScoreScope, SearchFilters, SortBy, SortSpec, ValueRange};

/// The structural filters of one search, prepared for table lookups.
#[derive(Debug, Clone)]
pub struct Criteria {
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    statuses: Vec<Status>,
    models: Vec<String>,
    tags: Vec<String>,
    span_types: Vec<String>,
    root_name_prefixes: Vec<String>,
    span_latency_ms: Option<ValueRange>,
    trace_latency_ms: Option<ValueRange>,
    span_cost_usd: Option<ValueRange>,
    trace_cost_usd: Option<ValueRange>,
    scores: Vec<ScoreFilter>,
    sort: SortSpec,
}

/// [`Criteria`] with names resolved to one table's dictionary ids. `None` in
/// an id list means the filter is unset.
#[derive(Debug, Clone)]
pub struct TableCriteria<'a> {
    criteria: &'a Criteria,
    models: Option<Vec<u32>>,
    tags: Option<Vec<u32>>,
    span_types: Option<Vec<u32>>,
    scores: Vec<(Option<u32>, &'a ScoreFilter)>,
    sort_score: Option<u32>,
}

/// Converts a time to UNIX nanoseconds, saturating outside the i64 range.
fn nanos(time: chrono::DateTime<chrono::Utc>) -> i64 {
    time.timestamp_nanos_opt()
        .unwrap_or(if time.timestamp() < 0 {
            i64::MIN
        } else {
            i64::MAX
        })
}

impl Criteria {
    /// Prepares the filters and sort of one search.
    pub fn new(filters: &SearchFilters, sort: &SortSpec) -> Self {
        Self {
            start_ns: filters.time_start.map(nanos),
            end_ns: filters.time_end.map(nanos),
            statuses: filters
                .statuses
                .iter()
                .filter_map(|status| Status::parse(status))
                .collect(),
            models: filters.models.clone(),
            tags: filters.tags.clone(),
            span_types: filters.span_types.clone(),
            root_name_prefixes: filters.root_name_prefixes.clone(),
            span_latency_ms: filters.span_latency_ms,
            trace_latency_ms: filters.trace_latency_ms,
            span_cost_usd: filters.span_cost_usd,
            trace_cost_usd: filters.trace_cost_usd,
            scores: filters.scores.clone(),
            sort: sort.clone(),
        }
    }

    /// The criteria with names resolved against one table.
    pub fn for_table<'a>(&'a self, table: &SummaryTable) -> TableCriteria<'a> {
        let ids = |values: &[String]| {
            (!values.is_empty()).then(|| {
                values
                    .iter()
                    .filter_map(|value| table.dict.id(value))
                    .collect::<Vec<u32>>()
            })
        };
        TableCriteria {
            criteria: self,
            models: ids(&self.models),
            tags: ids(&self.tags),
            span_types: ids(&self.span_types),
            scores: self
                .scores
                .iter()
                .map(|score| (table.dict.id(&score.name), score))
                .collect(),
            sort_score: self
                .sort
                .score_name
                .as_deref()
                .and_then(|name| table.dict.id(name)),
        }
    }
}

impl TableCriteria<'_> {
    /// Whether no trace of the table can match: a wanted model, tag, span
    /// type or score name is missing from its dictionary.
    pub fn excludes_table(&self) -> bool {
        let empty = |ids: &Option<Vec<u32>>| ids.as_ref().is_some_and(Vec::is_empty);
        empty(&self.models)
            || empty(&self.tags)
            || empty(&self.span_types)
            || self.scores.iter().any(|(id, _)| id.is_none())
    }

    /// Whether trace `trace` of `table` passes every structural filter.
    /// Callers check [`Self::excludes_table`] once per table first.
    pub fn matches(&self, table: &SummaryTable, trace: u32) -> bool {
        self.matches_trace_values(table, trace)
            && self.matches_lists(table, trace)
            && self.matches_root_name(table, trace)
            && self.matches_spans(table, trace)
    }

    fn matches_trace_values(&self, table: &SummaryTable, trace: u32) -> bool {
        let criteria = self.criteria;
        let index = trace as usize;
        let start = table
            .traces
            .start_ns
            .get(index)
            .copied()
            .unwrap_or(i64::MIN);
        if criteria.start_ns.is_some_and(|bound| start < bound)
            || criteria.end_ns.is_some_and(|bound| start > bound)
        {
            return false;
        }
        if !criteria.statuses.is_empty()
            && !table
                .traces
                .status
                .get(index)
                .is_some_and(|status| criteria.statuses.contains(status))
        {
            return false;
        }
        let duration = table.trace_duration_ns(trace).map(duration_ms);
        let cost = table.traces.cost_usd.get(index).copied().flatten();
        in_range(criteria.trace_latency_ms.as_ref(), duration)
            && in_range(criteria.trace_cost_usd.as_ref(), cost)
            && self.scores.iter().all(|(id, score)| {
                score.scope == ScoreScope::Span
                    || id.is_some_and(|id| {
                        table
                            .trace_score(trace, id)
                            .is_some_and(|value| score.range().contains(value))
                    })
            })
    }

    fn matches_lists(&self, table: &SummaryTable, trace: u32) -> bool {
        let index = trace as usize;
        let has_any = |wanted: &Option<Vec<u32>>, have: &[u32]| {
            wanted
                .as_ref()
                .is_none_or(|wanted| have.iter().any(|id| wanted.contains(id)))
        };
        has_any(&self.models, table.traces.models.get(index))
            && has_any(&self.tags, table.traces.tags.get(index))
            && has_any(&self.span_types, table.traces.span_types.get(index))
    }

    fn matches_root_name(&self, table: &SummaryTable, trace: u32) -> bool {
        let prefixes = &self.criteria.root_name_prefixes;
        if prefixes.is_empty() {
            return true;
        }
        let name = table
            .traces
            .root
            .get(trace as usize)
            .and_then(|root| table.spans.name.get(*root as usize))
            .map(|id| table.dict.get(*id));
        name.is_some_and(|name| {
            prefixes
                .iter()
                .any(|prefix| name.starts_with(prefix.as_str()))
        })
    }

    /// Span-level filters: each must hold on some live span (not
    /// necessarily the same span for different filters).
    fn matches_spans(&self, table: &SummaryTable, trace: u32) -> bool {
        let criteria = self.criteria;
        let spans = table.trace_spans(trace);
        let latency_ok = criteria.span_latency_ms.as_ref().is_none_or(|range| {
            spans.iter().any(|span| {
                table
                    .span_duration_ns(*span)
                    .is_some_and(|ns| range.contains(duration_ms(ns)))
            })
        });
        let cost_ok = criteria.span_cost_usd.as_ref().is_none_or(|range| {
            spans.iter().any(|span| {
                table
                    .spans
                    .cost_usd
                    .get(*span as usize)
                    .copied()
                    .flatten()
                    .is_some_and(|cost| range.contains(cost))
            })
        });
        latency_ok && cost_ok && self.matches_span_scores(table, spans)
    }

    fn matches_span_scores(&self, table: &SummaryTable, spans: &[u32]) -> bool {
        self.scores.iter().all(|(id, score)| {
            score.scope == ScoreScope::Trace
                || id.is_some_and(|id| {
                    spans.iter().any(|span| {
                        table
                            .spans
                            .scores
                            .get(*span as usize)
                            .iter()
                            .any(|(name, value)| *name == id && score.range().contains(*value))
                    })
                })
        })
    }

    /// The trace's value for the requested sort, `None` when it has none.
    pub fn sort_value(&self, table: &SummaryTable, trace: u32) -> Option<SortValue> {
        let index = trace as usize;
        match self.criteria.sort.by {
            SortBy::Date => table
                .traces
                .start_ns
                .get(index)
                .copied()
                .map(SortValue::Int),
            SortBy::Duration => table.trace_duration_ns(trace).map(SortValue::Int),
            SortBy::Cost => table
                .traces
                .cost_usd
                .get(index)
                .copied()
                .flatten()
                .map(SortValue::Float),
            SortBy::Tokens => table
                .traces
                .tokens
                .get(index)
                .copied()
                .flatten()
                .map(|tokens| SortValue::Int(i64::try_from(tokens).unwrap_or(i64::MAX))),
            SortBy::Errors => table
                .traces
                .error_count
                .get(index)
                .copied()
                .map(|errors| SortValue::Int(i64::from(errors))),
            SortBy::Score => self.sort_score(table, trace).map(SortValue::Float),
        }
    }

    fn sort_score(&self, table: &SummaryTable, trace: u32) -> Option<f64> {
        match (&self.criteria.sort.score_name, self.sort_score) {
            (Some(_), Some(id)) => table.trace_score(trace, id),
            (Some(_), None) => None,
            (None, _) => table
                .traces
                .scores
                .get(trace as usize)
                .iter()
                .map(|stat| stat.max)
                .reduce(f64::max),
        }
    }
}

/// Whether an optional value lies in an optional range; a set range never
/// holds a missing value.
fn in_range(range: Option<&ValueRange>, value: Option<f64>) -> bool {
    match range {
        None => true,
        Some(range) => value.is_some_and(|value| range.contains(value)),
    }
}
