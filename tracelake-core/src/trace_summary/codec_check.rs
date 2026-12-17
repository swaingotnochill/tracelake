//! Structural checks on a decoded table: every column has the right length
//! and every id or ordinal points inside the table.

use super::codec::id_ok;
use super::{SpanColumns, SummaryTable, TraceColumns, TraceSummaryError};

fn ensure(condition: bool, what: &'static str) -> Result<(), TraceSummaryError> {
    if condition {
        Ok(())
    } else {
        Err(TraceSummaryError::Invalid { what })
    }
}

/// Checks a decoded table.
pub(crate) fn validate(table: &SummaryTable) -> Result<(), TraceSummaryError> {
    check_span_lengths(&table.spans)?;
    check_trace_lengths(&table.traces)?;
    check_span_ids(table)?;
    check_trace_ids(table)?;
    check_previews(table)?;
    check_trace_order(table)
}

fn check_span_lengths(spans: &SpanColumns) -> Result<(), TraceSummaryError> {
    let n = spans.span_id.len();
    let lengths = [
        spans.parent_span_id.len(),
        spans.trace.len(),
        spans.name.len(),
        spans.span_type.len(),
        spans.model.len(),
        spans.status.len(),
        spans.start_ns.len(),
        spans.end_ns.len(),
        spans.cost_usd.len(),
        spans.tokens.len(),
        spans.tags.len(),
        spans.scores.len(),
        spans.error.len(),
        spans.root_candidate.len(),
    ];
    ensure(lengths.iter().all(|len| *len == n), "span column lengths")
}

fn check_trace_lengths(traces: &TraceColumns) -> Result<(), TraceSummaryError> {
    let m = traces.trace_id.len();
    let lengths = [
        traces.spans.len(),
        traces.root.len(),
        traces.start_ns.len(),
        traces.end_ns.len(),
        traces.status.len(),
        traces.span_count.len(),
        traces.error_count.len(),
        traces.tokens.len(),
        traces.cost_usd.len(),
        traces.models.len(),
        traces.tags.len(),
        traces.span_types.len(),
        traces.scores.len(),
        traces.first_error.len(),
    ];
    ensure(lengths.iter().all(|len| *len == m), "trace column lengths")
}

fn check_span_ids(table: &SummaryTable) -> Result<(), TraceSummaryError> {
    let spans = &table.spans;
    let dict = &table.dict;
    let trace_count = table.traces.trace_id.len();
    ensure(
        spans
            .trace
            .iter()
            .all(|trace| (*trace as usize) < trace_count),
        "span trace ordinal",
    )?;
    ensure(
        spans.name.iter().all(|id| id_ok(dict, *id, false))
            && spans.span_type.iter().all(|id| id_ok(dict, *id, false))
            && spans.model.iter().all(|id| id_ok(dict, *id, true))
            && spans.tags.values().iter().all(|id| id_ok(dict, *id, false))
            && spans
                .scores
                .values()
                .iter()
                .all(|(id, _)| id_ok(dict, *id, false)),
        "span dictionary id",
    )
}

fn check_trace_ids(table: &SummaryTable) -> Result<(), TraceSummaryError> {
    let traces = &table.traces;
    let dict = &table.dict;
    let span_count = table.spans.span_id.len();
    let in_range = |span: &u32| (*span as usize) < span_count;
    ensure(
        traces.spans.values().iter().all(in_range)
            && traces.root.iter().all(in_range)
            && traces.first_error.iter().flatten().all(in_range),
        "trace span ordinal",
    )?;
    ensure(
        (0..traces.trace_id.len()).all(|trace| !traces.spans.get(trace).is_empty()),
        "trace without spans",
    )?;
    ensure(
        traces
            .models
            .values()
            .iter()
            .all(|id| id_ok(dict, *id, false))
            && traces
                .tags
                .values()
                .iter()
                .all(|id| id_ok(dict, *id, false))
            && traces
                .span_types
                .values()
                .iter()
                .all(|id| id_ok(dict, *id, false))
            && traces
                .scores
                .values()
                .iter()
                .all(|stat| id_ok(dict, stat.name, false)),
        "trace dictionary id",
    )
}

fn check_previews(table: &SummaryTable) -> Result<(), TraceSummaryError> {
    let span_count = table.spans.span_id.len();
    ensure(
        table.preview_spans.len() == table.preview_values.len(),
        "preview count",
    )?;
    ensure(
        table.preview_spans.windows(2).all(|pair| pair[0] < pair[1])
            && table
                .preview_spans
                .iter()
                .all(|span| (*span as usize) < span_count),
        "preview span ordinals",
    )
}

fn check_trace_order(table: &SummaryTable) -> Result<(), TraceSummaryError> {
    let trace_ids = &table.traces.trace_id;
    let order = &table.by_trace_id;
    ensure(order.len() == trace_ids.len(), "trace order length")?;
    let mut seen = vec![false; order.len()];
    for trace in order {
        let slot = seen
            .get_mut(*trace as usize)
            .ok_or(TraceSummaryError::Invalid {
                what: "trace order",
            })?;
        ensure(!*slot, "trace order")?;
        *slot = true;
    }
    ensure(
        order
            .windows(2)
            .all(|pair| trace_ids.get(pair[0] as usize) < trace_ids.get(pair[1] as usize)),
        "trace order (duplicate or unsorted trace id)",
    )
}
