//! Traces that live in more than one layer: several segments, or segments
//! and the hot store. Each is rebuilt from all its parts, pruned segments
//! included, and decided on the merged values.
//!
//! The merged tables, and where each merged span's newest copy is, are
//! cached per namespace for one (layer index, hot version) pair, so a search
//! over unchanged data only runs the filters. When the hot store changes,
//! merged tables are reused for every trace whose parts did not change.
//!
//! The cached list depends on nothing but that pair. In particular it holds
//! deleted traces too, and each search leaves out the ones its own view
//! lists as deleted: a tombstone can move from the hot store into the
//! manifest and leave both the layer index and the hot version as they were
//! before the delete (an empty hot store always has version 0).

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use tracelake_core::{Span, SummaryTable, TracePart};

use super::cache::Bits;
use super::custom::{self, TraceSpans};
use super::engine::{Found, HotPredicateValues, Query, ScanState, Source, View};
use super::hot::HotTraceTable;
use super::layers::{LayerIndex, SegmentTable, table_key};
use super::scan::hot_answer;
use super::text::HotTextHits;
use crate::trace_fetch::{QueryError, TraceLakeReader};

/// Where the newest copy of one live span of a merged trace is: a segment
/// (position, span ordinal) or the hot trace (span ordinal).
#[derive(Debug, Clone, Copy)]
enum SpanHome {
    Segment(u32, u32),
    Hot(u32),
}

/// One layered trace: its merged table, the parts it was merged from, and
/// where each live span's newest copy is.
#[derive(Clone)]
pub struct MergedTrace {
    trace_id: Box<str>,
    /// Segment identity, segment position, and trace ordinal of each
    /// segment part, oldest first. The position is part of the key because
    /// `homes` names segments by position, which shifts when an earlier
    /// segment leaves the manifest.
    keys: Vec<(u64, u32, u32)>,
    hot_version: Option<u64>,
    table: Arc<SummaryTable>,
    /// Per live span of `table`, in its live order.
    homes: Arc<Vec<SpanHome>>,
}

/// The layered traces of a namespace for one layer index and hot version.
pub struct MergedTraces {
    layers: Arc<LayerIndex>,
    hot_version: u64,
    traces: Vec<MergedTrace>,
    /// Segment positions that hold a part of some layered trace.
    positions: Vec<usize>,
}

impl MergedTraces {
    /// Approximate heap bytes held.
    pub fn heap_bytes(&self) -> usize {
        self.traces
            .iter()
            .map(|trace| {
                trace.table.heap_bytes()
                    + trace.homes.len() * std::mem::size_of::<SpanHome>()
                    + trace.keys.len() * 16
                    + trace.trace_id.len()
            })
            .sum::<usize>()
            .max(1)
    }
}

/// Per segment position, the segment's identity and table.
type PartTables = Vec<(u64, Arc<SegmentTable>)>;

/// Span sets and hot values one search needs for its layered traces.
struct Answers {
    text: Vec<Option<Arc<Bits>>>,
    filter: Vec<Option<Arc<Vec<Option<Bits>>>>>,
    hot_values: Option<Arc<HotPredicateValues>>,
}

impl TraceLakeReader {
    /// Decides every trace that lives in more than one layer.
    pub(crate) async fn scan_merged(
        &self,
        view: &View,
        query: &Query<'_>,
        found: &mut Found,
        state: &mut ScanState,
    ) -> Result<(), QueryError> {
        let merged = self.merged_traces(view, state).await?;
        if merged.traces.is_empty() {
            return Ok(());
        }
        let answers = self.answers(view, &merged, query, state).await?;
        let hot_text = state.hot_text.as_ref();
        let mut undecided = Vec::new();
        for trace in &merged.traces {
            let criteria = query.criteria.for_table(&trace.table);
            if view.is_deleted(&trace.trace_id)
                || trace.table.trace_count() == 0
                || criteria.excludes_table()
                || !criteria.matches(&trace.table, 0)
                || !text_matches(view, trace, (&answers, hot_text), query)
            {
                continue;
            }
            match filter_matches(view, trace, &answers, query) {
                Some(false) => continue,
                Some(true) => {}
                None => {
                    undecided.push(trace);
                    continue;
                }
            }
            let source = found.add_source(Source::Table(Arc::clone(&trace.table)));
            found.push(source, 0, criteria.sort_value(&trace.table, 0));
        }
        for trace in undecided {
            if self.merged_spans_filter(view, trace, query).await? {
                let criteria = query.criteria.for_table(&trace.table);
                let source = found.add_source(Source::Table(Arc::clone(&trace.table)));
                found.push(source, 0, criteria.sort_value(&trace.table, 0));
            }
        }
        Ok(())
    }

    /// The namespace's layered traces for this search's layer index and hot
    /// version: cached, or rebuilt reusing unchanged merged tables.
    async fn merged_traces(
        &self,
        view: &View,
        state: &ScanState,
    ) -> Result<Arc<MergedTraces>, QueryError> {
        let previous = self.search.merged(&state.namespace);
        if let Some(previous) = &previous
            && Arc::ptr_eq(&previous.layers, &view.layers)
            && previous.hot_version == view.hot.version
        {
            return Ok(Arc::clone(previous));
        }
        let tables = self.part_tables(view).await?;
        let previous = previous.as_deref();
        let cached: HashMap<&str, &MergedTrace> = previous
            .iter()
            .flat_map(|previous| previous.traces.iter())
            .map(|trace| (trace.trace_id.as_ref(), trace))
            .collect();
        let mut traces = Vec::new();
        let mut positions = HashSet::new();
        for trace_id in layered_traces(view) {
            let trace = merged_trace(view, &tables, trace_id, cached.get(trace_id).copied())?;
            positions.extend(
                view.layers
                    .locations(trace_id)
                    .iter()
                    .map(|(segment, _)| *segment as usize),
            );
            traces.push(trace);
        }
        let mut positions: Vec<usize> = positions.into_iter().collect();
        positions.sort_unstable();
        let merged = Arc::new(MergedTraces {
            layers: Arc::clone(&view.layers),
            hot_version: view.hot.version,
            traces,
            positions,
        });
        self.search
            .store_merged(state.namespace.clone(), Arc::clone(&merged));
        Ok(merged)
    }

    /// The identity and table of every segment.
    async fn part_tables(&self, view: &View) -> Result<PartTables, QueryError> {
        let mut tables = Vec::with_capacity(view.segments.len());
        for entry in &view.segments {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            table_key(entry)?.hash(&mut hasher);
            tables.push((hasher.finish(), self.segment_table(entry).await?));
        }
        Ok(tables)
    }

    /// Computes the text and custom-filter span sets of every segment that
    /// holds a part of a layered trace, and the hot answers.
    async fn answers(
        &self,
        view: &View,
        merged: &MergedTraces,
        query: &Query<'_>,
        state: &mut ScanState,
    ) -> Result<Answers, QueryError> {
        let count = view.segments.len();
        let mut text = vec![None; count];
        let mut filter = vec![None; count];
        for position in &merged.positions {
            let Some(entry) = view.segments.get(*position) else {
                continue;
            };
            let table = self.segment_table(entry).await?;
            if let Some(text_query) = query.text {
                let bits = state
                    .segment_text(self, *position, entry, &table.table, text_query)
                    .await?;
                text[*position] = Some(bits);
            }
            if query.filter.is_some() {
                let bits = state
                    .segment_filter(self, *position, entry, &table, &query.kinds)
                    .await?;
                filter[*position] = Some(bits);
            }
        }
        let hot_values = match query.filter {
            Some(_) => Some(state.hot_values(self, &view.hot, &query.kinds).await?),
            None => None,
        };
        Ok(Answers {
            text,
            filter,
            hot_values,
        })
    }

    /// Evaluates a custom filter on a layered trace's decoded, merged spans.
    async fn merged_spans_filter(
        &self,
        view: &View,
        trace: &MergedTrace,
        query: &Query<'_>,
    ) -> Result<bool, QueryError> {
        let Some(filter) = query.filter else {
            return Ok(true);
        };
        let trace_id: &str = &trace.trace_id;
        let mut layers: Vec<Vec<Span>> = Vec::new();
        for (segment, _) in view.layers.locations(trace_id) {
            let Some(entry) = view.segments.get(*segment as usize) else {
                continue;
            };
            let mut decoded = self.decode_without_payload(entry, &[trace_id]).await?;
            layers.push(decoded.remove(trace_id).unwrap_or_default());
        }
        if let Some(hot) = view.hot.find(trace_id) {
            let decoded: Result<Vec<Span>, QueryError> = hot
                .trace
                .raw
                .iter()
                .map(|raw| custom::decode_without_payload(raw))
                .collect();
            layers.push(decoded?);
        }
        let spans = crate::merge::merge_spans(&layers);
        let refs: Vec<&Span> = spans.iter().collect();
        Ok(filter.matches_trace_spans_with_schema(&refs, view.schema.as_ref()))
    }
}

/// Whether a live span of the merged trace, judged on its newest copy,
/// matches the text; true without a text query.
fn text_matches(
    view: &View,
    trace: &MergedTrace,
    (answers, hot_text): (&Answers, Option<&HotTextHits>),
    query: &Query<'_>,
) -> bool {
    if query.text.is_none() {
        return true;
    }
    let hot_hits = hot_text.and_then(|hits| hits.get(trace.trace_id.as_ref()));
    let hot = view.hot.find(&trace.trace_id);
    trace.homes.iter().any(|home| match home {
        SpanHome::Segment(position, span) => answers
            .text
            .get(*position as usize)
            .and_then(Option::as_ref)
            .is_some_and(|bits| bits.get(*span as usize)),
        SpanHome::Hot(span) => hot.is_some_and(|hot| {
            let span_id = hot.table.spans.span_id.get(*span as usize);
            hot_hits.is_some_and(|hits| hits.contains(span_id))
        }),
    })
}

/// Evaluates the custom filter on a layered trace from the span sets and hot
/// values; `None` when it needs the decoded spans. True without a filter.
fn filter_matches(
    view: &View,
    trace: &MergedTrace,
    answers: &Answers,
    query: &Query<'_>,
) -> Option<bool> {
    let Some(filter) = query.filter else {
        return Some(true);
    };
    let hot = view.hot.find(&trace.trace_id);
    let hot_values = answers.hot_values.as_deref().map(Vec::as_slice);
    let answer = |span: usize, predicate: usize| match trace.homes.get(span)? {
        SpanHome::Segment(position, ordinal) => answers
            .filter
            .get(*position as usize)?
            .as_ref()?
            .get(predicate)?
            .as_ref()
            .map(|bits| bits.get(*ordinal as usize)),
        SpanHome::Hot(ordinal) => hot_answer(
            hot?,
            hot_values?,
            &query.kinds,
            *ordinal as usize,
            predicate,
        ),
    };
    custom::evaluate(
        filter,
        &query.kinds,
        &TraceSpans {
            answers: &answer,
            live: trace.homes.len(),
            root: merged_root(&trace.table),
            summary: (&trace.table, 0),
        },
    )
}

/// Every trace that lives in more than one layer, deleted or not.
fn layered_traces(view: &View) -> Vec<&str> {
    let mut seen: HashSet<&str> = HashSet::new();
    let hot = view
        .hot
        .traces
        .iter()
        .map(|entry| entry.trace.trace_id.as_str())
        .filter(|trace_id| !view.layers.locations(trace_id).is_empty());
    view.layers
        .multi_segment_traces()
        .chain(hot)
        .filter(|trace_id| seen.insert(trace_id))
        .collect()
}

/// One layered trace, reusing `cached` when its parts did not change.
fn merged_trace(
    view: &View,
    tables: &PartTables,
    trace_id: &str,
    cached: Option<&MergedTrace>,
) -> Result<MergedTrace, QueryError> {
    let mut keys = Vec::new();
    let mut parts: Vec<(u32, &Arc<SegmentTable>, u32)> = Vec::new();
    for (segment, trace) in view.layers.locations(trace_id) {
        if let Some((identity, table)) = tables.get(*segment as usize) {
            keys.push((*identity, *segment, *trace));
            parts.push((*segment, table, *trace));
        }
    }
    let hot = view.hot.find(trace_id);
    let hot_version = hot.map(|hot| hot.trace.version);
    if let Some(cached) = cached
        && cached.keys == keys
        && cached.hot_version == hot_version
    {
        return Ok(cached.clone());
    }
    let mut trace_parts: Vec<TracePart<'_>> = parts
        .iter()
        .map(|(_, table, trace)| TracePart {
            table: &table.table,
            trace: *trace,
        })
        .collect();
    if let Some(hot) = hot {
        trace_parts.push(TracePart {
            table: &hot.table,
            trace: 0,
        });
    }
    let table = SummaryTable::merge(&trace_parts)?;
    let homes = span_homes(&parts, hot, &table);
    Ok(MergedTrace {
        trace_id: trace_id.into(),
        keys,
        hot_version,
        table: Arc::new(table),
        homes: Arc::new(homes),
    })
}

/// Where each live span of the merged trace (in the merged table's live
/// order) has its newest copy.
fn span_homes(
    parts: &[(u32, &Arc<SegmentTable>, u32)],
    hot: Option<&HotTraceTable>,
    merged: &SummaryTable,
) -> Vec<SpanHome> {
    let mut newest: HashMap<&str, SpanHome> = HashMap::new();
    if let Some(hot) = hot {
        for span in hot.table.trace_spans(0) {
            let span_id = hot.table.spans.span_id.get(*span as usize);
            newest.entry(span_id).or_insert(SpanHome::Hot(*span));
        }
    }
    for (position, table, trace) in parts.iter().rev() {
        for span in table.table.trace_spans(*trace) {
            let span_id = table.table.spans.span_id.get(*span as usize);
            newest
                .entry(span_id)
                .or_insert(SpanHome::Segment(*position, *span));
        }
    }
    merged
        .trace_spans(0)
        .iter()
        .filter_map(|span| {
            newest
                .get(merged.spans.span_id.get(*span as usize))
                .copied()
        })
        .collect()
}

/// Position of the merged trace's root span among its live spans.
fn merged_root(merged: &SummaryTable) -> Option<usize> {
    let root = merged.traces.root.first()?;
    merged.trace_spans(0).iter().position(|span| span == root)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace_search::SearchRequest;
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use slatedb::object_store::ObjectStore;
    use slatedb::object_store::memory::InMemory;
    use tracelake_compact::{Compactor, publish_manifest, read_manifest};
    use tracelake_core::{SpanStatus, SpanType};
    use tracelake_ingest::TraceLakeDb;

    const BASE_PATH: &str = "tracelake/segments";
    const TENANT: &str = "tenant-1";
    const NAMESPACE: &str = "default";

    fn span(trace_id: &str, span_id: &str, second: u32) -> Span {
        Span {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, second).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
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

    /// The trace ids a search of the namespace lists, sorted.
    async fn listed(reader: &TraceLakeReader) -> Vec<String> {
        let request: SearchRequest =
            serde_json::from_value(json!({ "tenant_id": TENANT, "namespace": NAMESPACE }))
                .expect("request should parse");
        let page = reader
            .search_page(request)
            .await
            .expect("search should run");
        let mut ids: Vec<String> = page
            .traces
            .iter()
            .map(|trace| trace.trace_id.clone())
            .collect();
        ids.sort();
        ids
    }

    #[tokio::test]
    async fn a_merged_list_cached_before_a_delete_does_not_show_the_deleted_trace() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/merged-cache-and-deletes")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db.clone(), Arc::clone(&store), BASE_PATH);
        let compactor = Compactor::new(Arc::clone(&store), BASE_PATH);

        // Trace t1 lives in two segments, t2 in one, and nothing is hot.
        db.put_span(&span("t1", "a", 1)).await.expect("span writes");
        compactor.compact(&db).await.expect("first pass");
        db.put_spans(&[span("t1", "b", 2), span("t2", "c", 3)])
            .await
            .expect("spans write");
        compactor.compact(&db).await.expect("second pass");

        assert_eq!(listed(&reader).await, ["t1", "t2"]);
        let namespace = (TENANT.to_string(), NAMESPACE.to_string());
        let cached = reader
            .search
            .merged(&namespace)
            .expect("the search keeps its merged traces");
        assert_eq!(cached.traces.len(), 1, "t1 is the one layered trace");
        assert_eq!(cached.hot_version, 0, "an empty hot store has version 0");

        // t1 is deleted, and a pass gets as far as publishing the tombstone
        // in the manifest and deleting the hot tombstone. The hot store is
        // empty again and the segments are the ones of the first search.
        db.delete_trace(TENANT, NAMESPACE, "t1")
            .await
            .expect("trace deletes");
        let tombstones = db.scan_all_tombstones().await.expect("tombstones read");
        let manifest = read_manifest(&store, BASE_PATH, TENANT, NAMESPACE).await;
        let mut manifest = manifest.expect("manifest reads").expect("manifest exists");
        let values: Vec<_> = tombstones.iter().map(|(_, value)| value.clone()).collect();
        manifest.apply_tombstones(&values);
        publish_manifest(&store, BASE_PATH, &manifest)
            .await
            .expect("manifest publishes");
        let keys: Vec<Vec<u8>> = tombstones.into_iter().map(|(key, _)| key).collect();
        db.delete_keys(&keys).await.expect("hot tombstones delete");

        assert_eq!(listed(&reader).await, ["t2"]);
        // The second search had the same layer index and the same hot
        // version as the first, so it answered from the list cached before
        // the delete. That list still holds t1; the search left it out.
        let after = reader
            .search
            .merged(&namespace)
            .expect("the merged traces are still kept");
        assert!(
            Arc::ptr_eq(&cached, &after),
            "the cached list was used again"
        );
        assert_eq!(after.traces.len(), 1);
    }
}
