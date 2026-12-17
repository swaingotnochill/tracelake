//! Scans of single-layer traces: traces that live in one segment only, and
//! hot traces that no segment holds.

use std::sync::Arc;
use tracelake_core::{Span, SummaryTable};

use super::cache::Bits;
use super::custom::{self, PredicateKind, TraceSpans};
use super::engine::{Found, HotPredicateValues, Query, ScanState, Source, View};
use super::hot::HotTraceTable;
use super::layers::SegmentTable;
use super::text::HotTextHits;
use crate::trace_fetch::{QueryError, TraceLakeReader};

impl TraceLakeReader {
    /// Scans every segment that was not pruned for traces that live in it
    /// alone.
    pub(crate) async fn scan_segments(
        &self,
        view: &View,
        pruned: &[bool],
        query: &Query<'_>,
        found: &mut Found,
        state: &mut ScanState,
    ) -> Result<(), QueryError> {
        if query.filter.is_some() {
            self.prefetch_filter_bits(view, pruned, query, state)
                .await?;
        }
        for (position, entry) in view.segments.iter().enumerate() {
            if pruned.get(position).copied().unwrap_or(false) {
                continue;
            }
            let table = self.segment_table(entry).await?;
            if query.criteria.for_table(&table.table).excludes_table() {
                continue;
            }
            let text_bits = match query.text {
                Some(text_query) => Some(
                    state
                        .segment_text(self, position, entry, &table.table, text_query)
                        .await?,
                ),
                None => None,
            };
            let filter_bits = state
                .segment_filter(self, position, entry, &table, &query.kinds)
                .await?;
            let scanned = SegmentScan {
                view,
                position,
                table: &table,
                text: text_bits.as_deref(),
                filter: &filter_bits,
            };
            let undecided = scanned.scan(query, found);
            self.decide_undecided(view, entry, &table, undecided, query, found)
                .await?;
        }
        Ok(())
    }

    /// Computes the custom-filter span sets of every examined segment at
    /// once, so that segments whose path values must be decoded from their
    /// packs are decoded in parallel.
    async fn prefetch_filter_bits(
        &self,
        view: &View,
        pruned: &[bool],
        query: &Query<'_>,
        state: &mut ScanState,
    ) -> Result<(), QueryError> {
        let mut tasks = tokio::task::JoinSet::new();
        for (position, entry) in view.segments.iter().enumerate() {
            if pruned.get(position).copied().unwrap_or(false) || state.has_filter(position) {
                continue;
            }
            let (reader, entry, kinds) = (self.clone(), entry.clone(), query.kinds.clone());
            tasks.spawn(async move {
                let table = reader.segment_table(&entry).await?;
                let bits = reader.filter_bits(&entry, &table, &kinds).await?;
                Ok::<_, QueryError>((position, bits))
            });
        }
        while let Some(joined) = tasks.join_next().await {
            let (position, bits) = joined.map_err(|error| QueryError::InvalidQuery {
                reason: format!("filter task failed: {error}"),
            })??;
            state.store_filter(position, bits);
        }
        Ok(())
    }

    /// Scans hot traces that no segment holds.
    pub(crate) async fn scan_hot(
        &self,
        view: &View,
        query: &Query<'_>,
        found: &mut Found,
        state: &mut ScanState,
    ) -> Result<(), QueryError> {
        let hot_values = match query.filter {
            Some(_) => Some(state.hot_values(self, &view.hot, &query.kinds).await?),
            None => None,
        };
        for entry in &view.hot.traces {
            let trace_id = entry.trace.trace_id.as_str();
            if view.is_deleted(trace_id) || !view.layers.locations(trace_id).is_empty() {
                continue;
            }
            let hot = HotAnswers {
                text: state.hot_text.as_ref(),
                values: hot_values.as_deref(),
            };
            if hot_trace_matches(view, entry, query, &hot)? {
                let value = query
                    .criteria
                    .for_table(&entry.table)
                    .sort_value(&entry.table, 0);
                let source = found.add_source(Source::Table(Arc::clone(&entry.table)));
                found.push(source, 0, value);
            }
        }
        Ok(())
    }
}

/// One segment's table and the span sets a search computed for it.
struct SegmentScan<'a> {
    view: &'a View,
    position: usize,
    table: &'a Arc<SegmentTable>,
    text: Option<&'a Bits>,
    filter: &'a [Option<Bits>],
}

impl SegmentScan<'_> {
    /// Decides the segment's single-layer traces. Returns the source id of
    /// the table and the traces whose custom filter needs their spans.
    fn scan(&self, query: &Query<'_>, found: &mut Found) -> (u32, Vec<u32>) {
        let summary = &self.table.table;
        let criteria = query.criteria.for_table(summary);
        let source = found.add_source(Source::Segment(Arc::clone(self.table)));
        let mut undecided = Vec::new();
        for trace in 0..u32::try_from(summary.trace_count()).unwrap_or(u32::MAX) {
            if self.view.is_layered(self.position, trace)
                || self
                    .view
                    .is_deleted(summary.traces.trace_id.get(trace as usize))
                || !criteria.matches(summary, trace)
                || self
                    .text
                    .is_some_and(|bits| !any_live_span(summary, trace, bits))
            {
                continue;
            }
            let decided = query.filter.map(|filter| {
                table_trace_filter(filter, &query.kinds, self.filter, summary, trace)
            });
            match decided {
                None | Some(Some(true)) => {
                    found.push(source, trace, criteria.sort_value(summary, trace));
                }
                Some(Some(false)) => {}
                Some(None) => undecided.push(trace),
            }
        }
        (source, undecided)
    }
}

/// Evaluates a custom filter on one trace of a segment table from the
/// segment's span sets.
fn table_trace_filter(
    filter: &crate::path_filter::PathFilter,
    kinds: &[PredicateKind],
    bits: &[Option<Bits>],
    table: &SummaryTable,
    trace: u32,
) -> Option<bool> {
    let live = table.trace_spans(trace);
    let root = table
        .traces
        .root
        .get(trace as usize)
        .and_then(|root| live.iter().position(|span| span == root));
    let answers = |span: usize, predicate: usize| {
        let ordinal = *live.get(span)?;
        bits.get(predicate)?
            .as_ref()
            .map(|bits| bits.get(ordinal as usize))
    };
    custom::evaluate(
        filter,
        kinds,
        &TraceSpans {
            answers: &answers,
            live: live.len(),
            root,
            summary: (table, trace),
        },
    )
}

/// Whether one of a trace's live spans is in `bits`.
fn any_live_span(table: &SummaryTable, trace: u32, bits: &Bits) -> bool {
    table
        .trace_spans(trace)
        .iter()
        .any(|span| bits.get(*span as usize))
}

/// What a search knows of the hot store: text matches and path values.
struct HotAnswers<'a> {
    text: Option<&'a HotTextHits>,
    values: Option<&'a HotPredicateValues>,
}

/// Whether a hot-only trace passes every filter. Spans are decoded, without
/// their payloads, only when a predicate needs whole spans.
fn hot_trace_matches(
    view: &View,
    entry: &HotTraceTable,
    query: &Query<'_>,
    hot: &HotAnswers<'_>,
) -> Result<bool, QueryError> {
    let table = &entry.table;
    let criteria = query.criteria.for_table(table);
    if table.trace_count() == 0 || criteria.excludes_table() || !criteria.matches(table, 0) {
        return Ok(false);
    }
    if hot.text.is_some_and(|hits| !hot_text_matches(entry, hits)) {
        return Ok(false);
    }
    let Some(filter) = query.filter else {
        return Ok(true);
    };
    let live = table.trace_spans(0);
    let values: &[Option<_>] = hot.values.map_or(&[], |values| values.as_slice());
    let answers = |span: usize, predicate: usize| {
        hot_answer(
            entry,
            values,
            &query.kinds,
            *live.get(span)? as usize,
            predicate,
        )
    };
    let root = table
        .traces
        .root
        .first()
        .and_then(|root| live.iter().position(|span| span == root));
    let decided = custom::evaluate(
        filter,
        &query.kinds,
        &TraceSpans {
            answers: &answers,
            live: live.len(),
            root,
            summary: (table, 0),
        },
    );
    match decided {
        Some(decided) => Ok(decided),
        None => hot_spans_filter(entry, filter, view),
    }
}

/// Evaluates a custom filter on a hot trace's decoded live spans.
fn hot_spans_filter(
    entry: &HotTraceTable,
    filter: &crate::path_filter::PathFilter,
    view: &View,
) -> Result<bool, QueryError> {
    let spans = hot_live_spans(entry)?;
    let refs: Vec<&Span> = spans.iter().collect();
    Ok(filter.matches_trace_spans_with_schema(&refs, view.schema.as_ref()))
}

/// Whether a live span of a hot trace matched the text.
fn hot_text_matches(entry: &HotTraceTable, hits: &HotTextHits) -> bool {
    let table = &entry.table;
    let spans = hits.get(&entry.trace.trace_id);
    table.trace_spans(0).iter().any(|span| {
        let span_id = table.spans.span_id.get(*span as usize);
        spans.is_some_and(|spans| spans.contains(span_id))
    })
}

/// Whether stored span `ordinal` of a hot trace satisfies span predicate
/// `predicate`, from the hot path values; `None` for other predicates.
pub(crate) fn hot_answer(
    entry: &HotTraceTable,
    values: &[Option<std::collections::HashMap<String, super::hot_values::TraceValues>>],
    kinds: &[PredicateKind],
    ordinal: usize,
    predicate: usize,
) -> Option<bool> {
    let PredicateKind::Span(path_predicate) = kinds.get(predicate)? else {
        return None;
    };
    let trace_values = values
        .get(predicate)?
        .as_ref()?
        .get(&entry.trace.trace_id)?;
    let span_values: Vec<&serde_json::Value> = trace_values.get(ordinal)?.iter().collect();
    Some(path_predicate.matches_span_values(&span_values))
}

/// A hot trace's live spans, decoded without payloads, in the table's live
/// order.
pub(crate) fn hot_live_spans(entry: &HotTraceTable) -> Result<Vec<Span>, QueryError> {
    let mut spans = Vec::new();
    for span in entry.table.trace_spans(0) {
        if let Some(raw) = entry.trace.raw.get(*span as usize) {
            spans.push(custom::decode_without_payload(raw)?);
        }
    }
    Ok(spans)
}
