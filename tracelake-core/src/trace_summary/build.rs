//! Building summary tables: from spans, from other tables (merge), and the
//! derived trace values.

use super::{
    Dict, FirstError, NO_ID, RootSpan, ScoreStat, ScoreSummary, SpanColumns, SpanPreviews, SpanRow,
    Status, SummaryTable, TraceColumns, TracePart, TraceRow, TraceSummaryError, span_type_name,
};
use crate::span::Span;
use std::collections::{HashMap, HashSet};

/// Start and end of a span in nanoseconds since the epoch.
pub(crate) fn span_times(span: &Span) -> Result<(i64, Option<i64>), TraceSummaryError> {
    let out_of_range = || TraceSummaryError::TimestampOutOfRange {
        trace_id: span.trace_id.clone(),
        span_id: span.span_id.clone(),
    };
    let start = span
        .start_time
        .timestamp_nanos_opt()
        .ok_or_else(out_of_range)?;
    let end = match span.end_time {
        Some(end) => Some(end.timestamp_nanos_opt().ok_or_else(out_of_range)?),
        None => None,
    };
    Ok((start, end))
}

/// One span's fields, borrowed from wherever they come from.
struct RowFields<'a> {
    span_id: &'a str,
    parent: Option<&'a str>,
    name: &'a str,
    span_type: &'a str,
    status: Status,
    start_ns: i64,
    end_ns: Option<i64>,
    model: Option<&'a str>,
    tags: Vec<&'a str>,
    cost_usd: Option<f64>,
    tokens: Option<u64>,
    scores: Vec<(&'a str, f64)>,
    error: Option<&'a str>,
    previews: Option<SpanPreviews>,
}

/// Builds a [`SummaryTable`] one span at a time. Span ordinals are assigned
/// in push order and traces are numbered in order of first appearance; the
/// derived trace values are computed by [`SummaryBuilder::finish`].
#[derive(Debug, Default)]
pub struct SummaryBuilder {
    table: SummaryTable,
    trace_index: HashMap<String, u32>,
}

impl SummaryBuilder {
    /// An empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a span; `with_previews` computes its input/output previews.
    /// Returns the span ordinal.
    pub fn push_span(
        &mut self,
        span: &Span,
        with_previews: bool,
    ) -> Result<u32, TraceSummaryError> {
        let (start_ns, end_ns) = span_times(span)?;
        let span_type = span_type_name(&span.span_type);
        let fields = RowFields {
            span_id: &span.span_id,
            parent: span.parent_span_id.as_deref(),
            name: &span.name,
            span_type: &span_type,
            status: Status::from_span(&span.status),
            start_ns,
            end_ns,
            model: span.model.as_deref(),
            tags: span.tags.iter().map(String::as_str).collect(),
            cost_usd: span.cost_usd,
            tokens: span.tokens.as_ref().map(|tokens| u64::from(tokens.total)),
            scores: span
                .scores
                .iter()
                .map(|score| (score.name.as_str(), score.value))
                .collect(),
            error: span.error.as_deref(),
            previews: with_previews.then(|| SpanPreviews::of_span(span)),
        };
        self.push_fields(&span.trace_id, fields)
    }

    /// Adds an owned span row to trace `trace_id`. Returns the span ordinal.
    pub fn push_row(&mut self, trace_id: &str, row: &SpanRow) -> Result<u32, TraceSummaryError> {
        let fields = RowFields {
            span_id: &row.span_id,
            parent: row.parent_span_id.as_deref(),
            name: &row.name,
            span_type: &row.span_type,
            status: row.status,
            start_ns: row.start_ns,
            end_ns: row.end_ns,
            model: row.model.as_deref(),
            tags: row.tags.iter().map(String::as_str).collect(),
            cost_usd: row.cost_usd,
            tokens: row.tokens,
            scores: row
                .scores
                .iter()
                .map(|(name, value)| (name.as_str(), *value))
                .collect(),
            error: row.error.as_deref(),
            previews: row.previews.clone(),
        };
        self.push_fields(trace_id, fields)
    }

    /// Copies span `span` of `source` into trace `trace_id`.
    pub fn push_from_table(
        &mut self,
        trace_id: &str,
        source: &SummaryTable,
        span: u32,
    ) -> Result<u32, TraceSummaryError> {
        let index = span as usize;
        let columns = &source.spans;
        let dict = &source.dict;
        let fields = RowFields {
            span_id: columns.span_id.get(index),
            parent: columns.parent_span_id.get(index),
            name: dict.get(column_value(&columns.name, index, NO_ID)),
            span_type: dict.get(column_value(&columns.span_type, index, NO_ID)),
            status: column_value(&columns.status, index, Status::Ok),
            start_ns: column_value(&columns.start_ns, index, 0),
            end_ns: column_value(&columns.end_ns, index, None),
            model: optional_name(dict, column_value(&columns.model, index, NO_ID)),
            tags: columns
                .tags
                .get(index)
                .iter()
                .map(|id| dict.get(*id))
                .collect(),
            cost_usd: column_value(&columns.cost_usd, index, None),
            tokens: column_value(&columns.tokens, index, None),
            scores: columns
                .scores
                .get(index)
                .iter()
                .map(|(name, value)| (dict.get(*name), *value))
                .collect(),
            error: columns.error.get(index),
            previews: source.previews(span).cloned(),
        };
        self.push_fields(trace_id, fields)
    }

    fn push_fields(
        &mut self,
        trace_id: &str,
        row: RowFields<'_>,
    ) -> Result<u32, TraceSummaryError> {
        let ordinal = u32::try_from(self.table.spans.span_id.len())
            .map_err(|_| TraceSummaryError::TooLarge { what: "span count" })?;
        let trace = self.trace_ordinal(trace_id)?;
        let dict = &mut self.table.dict;
        let spans = &mut self.table.spans;

        spans.span_id.push(row.span_id)?;
        spans.parent_span_id.push(row.parent)?;
        spans.trace.push(trace);
        spans.name.push(dict.intern(row.name)?);
        spans.span_type.push(dict.intern(row.span_type)?);
        spans.model.push(match row.model {
            Some(model) => dict.intern(model)?,
            None => NO_ID,
        });
        spans.status.push(row.status);
        spans.start_ns.push(row.start_ns);
        spans.end_ns.push(row.end_ns);
        spans.cost_usd.push(row.cost_usd);
        spans.tokens.push(row.tokens);
        let tags = row
            .tags
            .iter()
            .map(|tag| dict.intern(tag))
            .collect::<Result<Vec<_>, _>>()?;
        spans.tags.push(&tags)?;
        let scores = row
            .scores
            .iter()
            .map(|(name, value)| Ok((dict.intern(name)?, *value)))
            .collect::<Result<Vec<_>, TraceSummaryError>>()?;
        spans.scores.push(&scores)?;
        spans.error.push(row.error)?;
        spans.root_candidate.push(false);
        if let Some(previews) = row.previews {
            self.table.preview_spans.push(ordinal);
            self.table.preview_values.push(previews);
        }
        Ok(ordinal)
    }

    fn trace_ordinal(&mut self, trace_id: &str) -> Result<u32, TraceSummaryError> {
        if let Some(ordinal) = self.trace_index.get(trace_id) {
            return Ok(*ordinal);
        }
        let ordinal = u32::try_from(self.table.traces.trace_id.len()).map_err(|_| {
            TraceSummaryError::TooLarge {
                what: "trace count",
            }
        })?;
        self.table.traces.trace_id.push(trace_id)?;
        self.trace_index.insert(trace_id.to_string(), ordinal);
        Ok(ordinal)
    }

    /// Computes every trace's derived values and returns the table.
    pub fn finish(self) -> Result<SummaryTable, TraceSummaryError> {
        let mut table = self.table;
        let members = trace_members(&table.spans, table.traces.trace_id.len());
        for spans in &members {
            let ids: HashSet<&str> = spans
                .iter()
                .map(|span| table.spans.span_id.get(*span as usize))
                .collect();
            for span in spans {
                let index = *span as usize;
                let candidate = table
                    .spans
                    .parent_span_id
                    .get(index)
                    .is_none_or(|parent| !ids.contains(parent));
                if let Some(flag) = table.spans.root_candidate.get_mut(index) {
                    *flag = candidate;
                }
            }
            let live = live_spans(&table.spans, spans);
            derive_trace(&table.spans, &table.dict, &mut table.traces, &ids, &live)?;
        }
        table.by_trace_id = sorted_by_trace_id(&table.traces);
        Ok(table)
    }
}

/// A column value, or `default` when the index is out of range.
fn column_value<T: Copy>(column: &[T], index: usize, default: T) -> T {
    column.get(index).copied().unwrap_or(default)
}

fn optional_name(dict: &Dict, id: u32) -> Option<&str> {
    (id != NO_ID).then(|| dict.get(id))
}

/// Span ordinals of every trace, in ordinal order.
fn trace_members(spans: &SpanColumns, trace_count: usize) -> Vec<Vec<u32>> {
    let mut members: Vec<Vec<u32>> = vec![Vec::new(); trace_count];
    for (ordinal, trace) in spans.trace.iter().enumerate() {
        if let Some(list) = members.get_mut(*trace as usize) {
            list.push(ordinal as u32);
        }
    }
    members
}

/// Drops duplicate span_ids (the later ordinal wins) and sorts by
/// (start_ns, span_id).
pub(crate) fn live_spans(spans: &SpanColumns, members: &[u32]) -> Vec<u32> {
    let mut latest: HashMap<&str, u32> = HashMap::with_capacity(members.len());
    for span in members {
        latest.insert(spans.span_id.get(*span as usize), *span);
    }
    let mut live: Vec<u32> = latest.into_values().collect();
    live.sort_by(|a, b| {
        let (a, b) = (*a as usize, *b as usize);
        column_value(&spans.start_ns, a, 0)
            .cmp(&column_value(&spans.start_ns, b, 0))
            .then_with(|| spans.span_id.get(a).cmp(spans.span_id.get(b)))
    });
    live
}

/// Trace ordinals sorted by trace_id.
pub(crate) fn sorted_by_trace_id(traces: &TraceColumns) -> Vec<u32> {
    let mut order: Vec<u32> = (0..traces.trace_id.len() as u32).collect();
    order.sort_by(|a, b| {
        traces
            .trace_id
            .get(*a as usize)
            .cmp(traces.trace_id.get(*b as usize))
    });
    order
}

/// Sums and counts over a trace's live spans.
#[derive(Default)]
struct Totals {
    end_ns: Option<i64>,
    status: Option<Status>,
    error_count: u32,
    tokens: Option<u64>,
    cost_usd: Option<f64>,
    models: Vec<u32>,
    tags: Vec<u32>,
    span_types: Vec<u32>,
    scores: Vec<ScoreStat>,
}

fn totals(spans: &SpanColumns, live: &[u32]) -> Totals {
    let mut totals = Totals::default();
    for span in live {
        let index = *span as usize;
        if let Some(end) = column_value(&spans.end_ns, index, None) {
            totals.end_ns = Some(totals.end_ns.map_or(end, |current| current.max(end)));
        }
        let status = column_value(&spans.status, index, Status::Ok);
        totals.status = Some(totals.status.map_or(status, |current| current.max(status)));
        totals.error_count += u32::from(status == Status::Error);
        if let Some(tokens) = column_value(&spans.tokens, index, None) {
            totals.tokens = Some(totals.tokens.unwrap_or(0).saturating_add(tokens));
        }
        if let Some(cost) = column_value(&spans.cost_usd, index, None) {
            totals.cost_usd = Some(totals.cost_usd.unwrap_or(0.0) + cost);
        }
        let model = column_value(&spans.model, index, NO_ID);
        if model != NO_ID {
            totals.models.push(model);
        }
        totals.tags.extend_from_slice(spans.tags.get(index));
        totals
            .span_types
            .push(column_value(&spans.span_type, index, NO_ID));
        for (name, value) in spans.scores.get(index) {
            add_score(&mut totals.scores, *name, *value);
        }
    }
    totals
}

fn add_score(scores: &mut Vec<ScoreStat>, name: u32, value: f64) {
    match scores.iter_mut().find(|stat| stat.name == name) {
        Some(stat) => {
            stat.min = stat.min.min(value);
            stat.max = stat.max.max(value);
            stat.count += 1;
        }
        None => scores.push(ScoreStat {
            name,
            min: value,
            max: value,
            count: 1,
        }),
    }
}

/// Sorts ids by their strings and drops repeats.
fn sorted_names(dict: &Dict, mut ids: Vec<u32>) -> Vec<u32> {
    ids.sort_by(|a, b| dict.get(*a).cmp(dict.get(*b)));
    ids.dedup();
    ids
}

/// The root span among live spans sorted by (start_ns, span_id).
fn root_span(spans: &SpanColumns, ids: &HashSet<&str>, live: &[u32]) -> Option<u32> {
    let parent = |span: &u32| spans.parent_span_id.get(*span as usize);
    live.iter()
        .find(|span| parent(span).is_none())
        .or_else(|| {
            live.iter()
                .find(|span| parent(span).is_some_and(|parent| !ids.contains(parent)))
        })
        .or_else(|| live.first())
        .copied()
}

/// The first live span with status error or a non-empty error text.
fn first_error(spans: &SpanColumns, live: &[u32]) -> Option<u32> {
    live.iter().copied().find(|span| {
        let index = *span as usize;
        column_value(&spans.status, index, Status::Ok) == Status::Error
            || spans.error.get(index).is_some_and(|text| !text.is_empty())
    })
}

/// Appends one trace's derived values to the trace columns.
fn derive_trace(
    spans: &SpanColumns,
    dict: &Dict,
    traces: &mut TraceColumns,
    ids: &HashSet<&str>,
    live: &[u32],
) -> Result<(), TraceSummaryError> {
    let root = root_span(spans, ids, live).ok_or(TraceSummaryError::Invalid {
        what: "trace without spans",
    })?;
    let totals = totals(spans, live);
    let mut scores = totals.scores;
    scores.sort_by(|a, b| dict.get(a.name).cmp(dict.get(b.name)));

    traces.spans.push(live)?;
    traces.root.push(root);
    traces.start_ns.push(
        live.first()
            .map_or(0, |span| column_value(&spans.start_ns, *span as usize, 0)),
    );
    traces.end_ns.push(totals.end_ns);
    traces.status.push(totals.status.unwrap_or(Status::Ok));
    traces.span_count.push(live.len() as u32);
    traces.error_count.push(totals.error_count);
    traces.tokens.push(totals.tokens);
    traces.cost_usd.push(totals.cost_usd);
    traces.models.push(&sorted_names(dict, totals.models))?;
    traces.tags.push(&sorted_names(dict, totals.tags))?;
    traces
        .span_types
        .push(&sorted_names(dict, totals.span_types))?;
    traces.scores.push(&scores)?;
    traces.first_error.push(first_error(spans, live));
    Ok(())
}

/// Which spans get previews: root candidates and each trace's earliest live
/// span (the cycle case of the root rule).
fn preview_flags(spans: &[&Span]) -> Result<Vec<bool>, TraceSummaryError> {
    let mut by_trace: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, span) in spans.iter().enumerate() {
        by_trace.entry(&span.trace_id).or_default().push(index);
    }
    let mut flags = vec![false; spans.len()];
    for members in by_trace.values() {
        mark_trace_previews(spans, members, &mut flags)?;
    }
    Ok(flags)
}

/// Sets the preview flags of one trace's spans (`members` index `spans`).
fn mark_trace_previews(
    spans: &[&Span],
    members: &[usize],
    flags: &mut [bool],
) -> Result<(), TraceSummaryError> {
    let mut latest: HashMap<&str, usize> = HashMap::with_capacity(members.len());
    for index in members {
        latest.insert(&spans[*index].span_id, *index);
    }
    let mut earliest: Option<(i64, &str, usize)> = None;
    for index in latest.values() {
        let span = spans[*index];
        let key = (span_times(span)?.0, span.span_id.as_str(), *index);
        if earliest.is_none_or(|current| (key.0, key.1) < (current.0, current.1)) {
            earliest = Some(key);
        }
    }
    for index in members {
        let parent = spans[*index].parent_span_id.as_deref();
        if parent.is_none_or(|parent| !latest.contains_key(parent)) {
            flags[*index] = true;
        }
    }
    if let Some((_, _, index)) = earliest {
        flags[index] = true;
    }
    Ok(())
}

/// See [`SummaryTable::from_spans`].
pub(crate) fn from_spans(spans: &[Span]) -> Result<SummaryTable, TraceSummaryError> {
    let refs: Vec<&Span> = spans.iter().collect();
    from_span_refs(&refs)
}

/// See [`SummaryTable::from_spans`].
pub(crate) fn from_span_refs(spans: &[&Span]) -> Result<SummaryTable, TraceSummaryError> {
    let flags = preview_flags(spans)?;
    let mut builder = SummaryBuilder::new();
    for (span, with_previews) in spans.iter().zip(flags) {
        builder.push_span(span, with_previews)?;
    }
    builder.finish()
}

/// See [`SummaryTable::merge`].
pub(crate) fn merge(parts: &[TracePart<'_>]) -> Result<SummaryTable, TraceSummaryError> {
    let mut builder = SummaryBuilder::new();
    for part in parts {
        let trace_id = part.table.traces.trace_id.get(part.trace as usize);
        for span in part.table.trace_spans(part.trace) {
            builder.push_from_table(trace_id, part.table, *span)?;
        }
    }
    builder.finish()
}

/// See [`SummaryTable::span_row`].
pub(crate) fn span_row(table: &SummaryTable, span: u32) -> SpanRow {
    let index = span as usize;
    let columns = &table.spans;
    let dict = &table.dict;
    SpanRow {
        span_id: columns.span_id.get(index).to_string(),
        parent_span_id: columns.parent_span_id.get(index).map(str::to_string),
        name: dict
            .get(column_value(&columns.name, index, NO_ID))
            .to_string(),
        span_type: dict
            .get(column_value(&columns.span_type, index, NO_ID))
            .to_string(),
        status: column_value(&columns.status, index, Status::Ok),
        start_ns: column_value(&columns.start_ns, index, 0),
        end_ns: column_value(&columns.end_ns, index, None),
        model: optional_name(dict, column_value(&columns.model, index, NO_ID)).map(str::to_string),
        tags: columns
            .tags
            .get(index)
            .iter()
            .map(|id| dict.get(*id).to_string())
            .collect(),
        cost_usd: column_value(&columns.cost_usd, index, None),
        tokens: column_value(&columns.tokens, index, None),
        scores: columns
            .scores
            .get(index)
            .iter()
            .map(|(name, value)| (dict.get(*name).to_string(), *value))
            .collect(),
        error: columns.error.get(index).map(str::to_string),
        previews: table.previews(span).cloned(),
    }
}

fn names(dict: &Dict, ids: &[u32]) -> Vec<String> {
    ids.iter().map(|id| dict.get(*id).to_string()).collect()
}

fn root_span_row(root: SpanRow) -> RootSpan {
    RootSpan {
        duration_ns: root.end_ns.map(|end| end.saturating_sub(root.start_ns)),
        span_id: root.span_id,
        name: root.name,
        span_type: root.span_type,
        status: root.status,
        start_ns: root.start_ns,
        end_ns: root.end_ns,
        previews: root.previews,
    }
}

/// See [`SummaryTable::trace_row`].
pub(crate) fn trace_row(table: &SummaryTable, trace: u32) -> TraceRow {
    let index = trace as usize;
    let traces = &table.traces;
    let dict = &table.dict;
    let root = root_span_row(span_row(table, column_value(&traces.root, index, 0)));
    let first_error = column_value(&traces.first_error, index, None).map(|span| {
        let row = span_row(table, span);
        FirstError {
            span_id: row.span_id,
            name: row.name,
            message: row.error,
        }
    });
    TraceRow {
        trace_id: traces.trace_id.get(index).to_string(),
        root,
        start_ns: column_value(&traces.start_ns, index, 0),
        end_ns: column_value(&traces.end_ns, index, None),
        duration_ns: table.trace_duration_ns(trace),
        status: column_value(&traces.status, index, Status::Ok),
        span_count: column_value(&traces.span_count, index, 0),
        error_count: column_value(&traces.error_count, index, 0),
        tokens: column_value(&traces.tokens, index, None),
        cost_usd: column_value(&traces.cost_usd, index, None),
        models: names(dict, traces.models.get(index)),
        tags: names(dict, traces.tags.get(index)),
        span_types: names(dict, traces.span_types.get(index)),
        scores: traces
            .scores
            .get(index)
            .iter()
            .map(|stat| ScoreSummary {
                name: dict.get(stat.name).to_string(),
                min: stat.min,
                max: stat.max,
                count: stat.count,
            })
            .collect(),
        first_error,
    }
}

fn vec_bytes<T>(values: &Vec<T>) -> usize {
    values.capacity() * size_of::<T>()
}

fn span_heap_bytes(spans: &SpanColumns) -> usize {
    spans.span_id.heap_bytes()
        + spans.parent_span_id.heap_bytes()
        + vec_bytes(&spans.trace)
        + vec_bytes(&spans.name)
        + vec_bytes(&spans.span_type)
        + vec_bytes(&spans.model)
        + vec_bytes(&spans.status)
        + vec_bytes(&spans.start_ns)
        + vec_bytes(&spans.end_ns)
        + vec_bytes(&spans.cost_usd)
        + vec_bytes(&spans.tokens)
        + spans.tags.heap_bytes()
        + spans.scores.heap_bytes()
        + spans.error.heap_bytes()
        + vec_bytes(&spans.root_candidate)
}

fn trace_heap_bytes(traces: &TraceColumns) -> usize {
    traces.trace_id.heap_bytes()
        + traces.spans.heap_bytes()
        + vec_bytes(&traces.root)
        + vec_bytes(&traces.start_ns)
        + vec_bytes(&traces.end_ns)
        + vec_bytes(&traces.status)
        + vec_bytes(&traces.span_count)
        + vec_bytes(&traces.error_count)
        + vec_bytes(&traces.tokens)
        + vec_bytes(&traces.cost_usd)
        + traces.models.heap_bytes()
        + traces.tags.heap_bytes()
        + traces.span_types.heap_bytes()
        + traces.scores.heap_bytes()
        + vec_bytes(&traces.first_error)
}

/// See [`SummaryTable::heap_bytes`].
pub(crate) fn heap_bytes(table: &SummaryTable) -> usize {
    let preview_text: usize = table
        .preview_values
        .iter()
        .map(|previews| {
            previews.input.as_ref().map_or(0, |p| p.text.capacity())
                + previews.output.as_ref().map_or(0, |p| p.text.capacity())
        })
        .sum();
    table.dict.heap_bytes()
        + span_heap_bytes(&table.spans)
        + trace_heap_bytes(&table.traces)
        + vec_bytes(&table.by_trace_id)
        + vec_bytes(&table.preview_spans)
        + vec_bytes(&table.preview_values)
        + preview_text
}
