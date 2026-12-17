//! Full-text matches at span level.
//!
//! A text query matches a trace when one of its live spans matches. Matches
//! are reported per span, so that a hit on a span copy a newer layer replaced
//! does not count.
//!
//! Segment text indexes are unpacked once into a temporary directory and kept
//! open in a process-wide cache, so a search never unpacks an index. Hits are
//! mapped to span ordinals through the index's ordinal fast fields; an index
//! written before those existed is mapped through its stored ids.
//!
//! The hot store has one in-memory index per namespace, kept up to date trace
//! by trace: a trace whose hot spans changed has its documents replaced, so a
//! write costs only its own trace's indexing.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tantivy::query::{AllQuery, BooleanQuery, Occur, Query};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy};
use tempfile::TempDir;
use tracelake_compact::{
    TextIndexError, create_ram_text_index, open_text_index, parse_text_query,
    replace_trace_documents, search_ordinals, search_span_ids,
};
use tracelake_core::{SegmentEntry, SegmentFileKind, Span, SummaryTable};

use super::cache::{Bits, ByteLru, NamespaceKey};
use super::hot::{HotTables, HotTraceTable};
use crate::trace_fetch::{QueryError, TraceLakeReader};

/// Memory budget of a hot index writer per indexing thread; Tantivy's
/// minimum.
const HOT_WRITER_BYTES_PER_THREAD: usize = 15_000_000;

/// Most indexing threads of a hot index writer.
const MAX_HOT_WRITER_THREADS: usize = 4;

/// Fewest changed hot traces worth an indexing thread of their own.
const MIN_TRACES_PER_INDEX_THREAD: usize = 64;

/// Fewest changed hot spans worth a writer thread of their own.
const MIN_SPANS_PER_WRITER_THREAD: usize = 2_048;

/// Bytes accounted to every hot text index on top of the spans it covers,
/// so that many small namespaces are bounded too.
const HOT_INDEX_OVERHEAD_BYTES: usize = 1024 * 1024;

/// An opened segment text index kept in the process-wide cache.
pub struct OpenedText {
    _dir: TempDir,
    index: Index,
    reader: IndexReader,
}

/// Hot text matches: trace id to the ids of its matching spans.
pub type HotTextHits = HashMap<String, HashSet<String>>;

/// A namespace's hot text index and what it was built from.
pub struct HotTextIndex {
    index: Index,
    reader: IndexReader,
    /// Hot version the index reflects.
    version: u64,
    /// Trace id to the trace version indexed.
    traces: HashMap<String, u64>,
    /// Stored bytes of the spans indexed.
    indexed_bytes: usize,
}

/// A namespace's hot text index, locked for one search.
pub struct HotTextLock {
    slot: Arc<HotIndexSlot>,
    guard: tokio::sync::OwnedMutexGuard<HotTextIndex>,
}

/// One namespace's hot index behind an async lock, and the newest hot
/// version a refresh was asked for.
pub struct HotIndexSlot {
    index: Arc<tokio::sync::Mutex<HotTextIndex>>,
    requested: AtomicU64,
}

/// Hot text indexes by namespace, bounded by the stored bytes of the spans
/// they index ([`super::cache::HOT_TEXT_CACHE_BYTES`]); an evicted index is
/// rebuilt when its namespace is searched again.
pub struct HotTextIndexes {
    entries: ByteLru<NamespaceKey, HotIndexSlot>,
}

impl Default for HotTextIndexes {
    fn default() -> Self {
        Self {
            entries: ByteLru::new(super::cache::HOT_TEXT_CACHE_BYTES),
        }
    }
}

fn manual_reader(index: &Index) -> Result<IndexReader, QueryError> {
    Ok(index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .map_err(TextIndexError::from)?)
}

impl TraceLakeReader {
    /// A segment's text index, opened once and cached.
    async fn opened_text(&self, entry: &SegmentEntry) -> Result<Arc<OpenedText>, QueryError> {
        let file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Text)
            .ok_or(QueryError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::Text.extension(),
            })?;
        let key = (file.path.clone(), file.crc32);
        if let Some(opened) = self.search.texts.get(&key) {
            return Ok(opened);
        }
        let bytes = self.fetch_object(&file.path).await?;
        let dir = TempDir::new().map_err(TextIndexError::from)?;
        let index = open_text_index(&bytes, dir.path())?;
        let reader = manual_reader(&index)?;
        let opened = Arc::new(OpenedText {
            _dir: dir,
            index,
            reader,
        });
        self.search.texts.insert(key, Arc::clone(&opened), 1);
        Ok(opened)
    }

    /// The span ordinals of a segment's table whose span matches the text.
    pub(crate) async fn segment_text_spans(
        &self,
        entry: &SegmentEntry,
        table: &SummaryTable,
        text_query: &str,
    ) -> Result<Bits, QueryError> {
        let opened = self.opened_text(entry).await?;
        let searcher = opened.reader.searcher();
        let query = parse_query(&opened.index, text_query)?;
        let mut bits = Bits::new(table.span_count());
        match search_ordinals(&searcher, query.as_ref())? {
            Some(hits) if table_matches_ordinals(table, entry) => {
                hits.iter().for_each(|(_, span)| bits.set(*span as usize));
            }
            _ => {
                for (trace_id, span_id) in search_span_ids(&searcher, query.as_ref())? {
                    mark_span(table, &trace_id, &span_id, &mut bits);
                }
            }
        }
        Ok(bits)
    }

    /// Starts bringing a namespace's hot text index up to `hot` in the
    /// background, so that text searches rarely wait for indexing. Nothing
    /// is started when a refresh to this version was already asked for.
    pub(crate) fn refresh_hot_text(&self, namespace: &NamespaceKey, hot: &Arc<HotTables>) {
        if hot.traces.is_empty() {
            return;
        }
        let Ok(slot) = self.search.hot_text.slot(namespace) else {
            return;
        };
        if slot.requested.fetch_max(hot.version, Ordering::AcqRel) >= hot.version {
            return;
        }
        let (hot, caches, namespace) =
            (Arc::clone(hot), Arc::clone(&self.search), namespace.clone());
        tokio::spawn(async move {
            match bring_up_to(&slot, hot).await {
                Ok(bytes) => caches.hot_text.account(&namespace, &slot, bytes),
                Err(error) => eprintln!("hot text index refresh failed: {error}"),
            }
        });
    }

    /// Locks a namespace's hot text index. A text search takes the lock
    /// before it reads the hot store, so no refresh can move the index past
    /// the hot version the search then reads: the index is brought to
    /// exactly that version, never used at a newer one (a newer index can
    /// lack traces that compaction moved out of the hot store after the
    /// search's snapshot, which would drop them from its results).
    pub(crate) async fn lock_hot_text(
        &self,
        namespace: &NamespaceKey,
    ) -> Result<HotTextLock, QueryError> {
        let slot = self.search.hot_text.slot(namespace)?;
        let guard = Arc::clone(&slot.index).lock_owned().await;
        Ok(HotTextLock { slot, guard })
    }

    /// The hot spans that match the text, by trace, with the namespace's
    /// hot text index locked before `hot` was read. The index is brought to
    /// the version of `hot`; the indexing and the search run on the
    /// blocking pool.
    pub(crate) async fn search_hot_text(
        &self,
        namespace: &NamespaceKey,
        lock: HotTextLock,
        hot: &Arc<HotTables>,
        text_query: &str,
    ) -> Result<HotTextHits, QueryError> {
        if hot.traces.is_empty() {
            return Ok(HotTextHits::new());
        }
        let HotTextLock { slot, guard } = lock;
        slot.requested.fetch_max(hot.version, Ordering::AcqRel);
        let (hot, text_query) = (Arc::clone(hot), text_query.to_string());
        let (hits, bytes) = tokio::task::spawn_blocking(move || {
            let mut index = guard;
            if index.version != hot.version {
                index.update(&hot)?;
            }
            Ok::<_, QueryError>((index.search(&text_query)?, index.indexed_bytes))
        })
        .await
        .map_err(blocking_failed)??;
        self.search.hot_text.account(namespace, &slot, bytes);
        Ok(hits)
    }
}

/// Brings a hot index up to `hot`, unless it already covers it. Returns
/// the stored bytes of the spans it indexes.
async fn bring_up_to(slot: &HotIndexSlot, hot: Arc<HotTables>) -> Result<usize, QueryError> {
    let guard = Arc::clone(&slot.index).lock_owned().await;
    if guard.covers(&hot) {
        return Ok(guard.indexed_bytes);
    }
    tokio::task::spawn_blocking(move || {
        let mut index = guard;
        index.update(&hot)?;
        Ok(index.indexed_bytes)
    })
    .await
    .map_err(blocking_failed)?
}

/// A blocking task that panicked or was cancelled.
pub(crate) fn blocking_failed(error: tokio::task::JoinError) -> QueryError {
    QueryError::InvalidQuery {
        reason: format!("search task failed: {error}"),
    }
}

/// Parses a text query for one index, then completes negated groups.
///
/// Tantivy reads `a AND NOT b` as `a` AND a group holding only `NOT b`, and a
/// group of only excluded clauses matches nothing, so the whole query would
/// match nothing. Every such group is given an "every document" clause, so
/// it means "everything except", and `a AND NOT b` matches what `a -b` does.
fn parse_query(index: &Index, text_query: &str) -> Result<Box<dyn Query>, QueryError> {
    Ok(complete_negations(parse_text_query(
        index, text_query, None,
    )?))
}

fn complete_negations(query: Box<dyn Query>) -> Box<dyn Query> {
    let Some(boolean) = query.downcast_ref::<BooleanQuery>() else {
        return query;
    };
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = boolean
        .clauses()
        .iter()
        .map(|(occur, clause)| (*occur, complete_negations(clause.box_clone())))
        .collect();
    if !clauses.is_empty() && clauses.iter().all(|(occur, _)| *occur == Occur::MustNot) {
        clauses.push((Occur::Should, Box::new(AllQuery)));
    }
    Box::new(BooleanQuery::with_minimum_required_clauses(
        clauses,
        boolean.get_minimum_number_should_match(),
    ))
}

/// Whether a table's span ordinals are the ones the segment's text index
/// records: true for a table read from the segment's summary file, which is
/// built from the same spans in the same order.
fn table_matches_ordinals(table: &SummaryTable, entry: &SegmentEntry) -> bool {
    table.span_count() > 0
        && entry
            .files
            .iter()
            .any(|file| file.kind == SegmentFileKind::Summary)
}

/// Marks the live span of a trace with this span id.
fn mark_span(table: &SummaryTable, trace_id: &str, span_id: &str, bits: &mut Bits) {
    let Some(trace) = table.find_trace(trace_id) else {
        return;
    };
    for span in table.trace_spans(trace) {
        if table.spans.span_id.get(*span as usize) == span_id {
            bits.set(*span as usize);
        }
    }
}

impl HotTextIndexes {
    /// The hot index of a namespace, created empty on first use.
    fn slot(&self, namespace: &NamespaceKey) -> Result<Arc<HotIndexSlot>, QueryError> {
        if let Some(slot) = self.entries.get(namespace) {
            return Ok(slot);
        }
        let index = create_ram_text_index();
        let reader = manual_reader(&index)?;
        let slot = Arc::new(HotIndexSlot {
            index: Arc::new(tokio::sync::Mutex::new(HotTextIndex {
                index,
                reader,
                version: 0,
                traces: HashMap::new(),
                indexed_bytes: 0,
            })),
            requested: AtomicU64::new(0),
        });
        self.entries.insert(
            namespace.clone(),
            Arc::clone(&slot),
            HOT_INDEX_OVERHEAD_BYTES,
        );
        Ok(slot)
    }

    /// Records the bytes a namespace's index now covers.
    fn account(&self, namespace: &NamespaceKey, slot: &Arc<HotIndexSlot>, bytes: usize) {
        if self
            .entries
            .get(namespace)
            .is_some_and(|held| Arc::ptr_eq(&held, slot))
        {
            let bytes = bytes + HOT_INDEX_OVERHEAD_BYTES;
            self.entries
                .insert(namespace.clone(), Arc::clone(slot), bytes);
        }
    }
}

impl HotTextIndex {
    /// Whether the index reflects `hot` or a newer version. Versions come
    /// from one increasing counter, so a newer index covers an older view.
    fn covers(&self, hot: &HotTables) -> bool {
        self.version >= hot.version && (self.version > 0 || hot.traces.is_empty())
    }

    /// Runs a text query and returns the matching spans by trace.
    fn search(&self, text_query: &str) -> Result<HotTextHits, QueryError> {
        let searcher = self.reader.searcher();
        let query = parse_query(&self.index, text_query)?;
        let mut hits = HotTextHits::new();
        for (trace_id, span_id) in search_span_ids(&searcher, query.as_ref())? {
            hits.entry(trace_id).or_default().insert(span_id);
        }
        Ok(hits)
    }

    /// Brings the index to the hot tables' version: replaces the documents of
    /// every trace whose version changed and deletes those of traces that
    /// left the hot store. Changed traces are decoded and indexed on several
    /// threads.
    fn update(&mut self, hot: &HotTables) -> Result<(), QueryError> {
        let changed: Vec<&HotTraceTable> = hot
            .traces
            .iter()
            .filter(|entry| self.traces.get(&entry.trace.trace_id) != Some(&entry.trace.version))
            .collect();
        let writer = self.writer_for(&changed)?;
        index_traces(&writer, &changed)?;
        let current: HashMap<String, u64> = hot
            .traces
            .iter()
            .map(|entry| (entry.trace.trace_id.clone(), entry.trace.version))
            .collect();
        for gone in self.traces.keys().filter(|id| !current.contains_key(*id)) {
            replace_trace_documents(&writer, gone, &[])?;
        }
        close_writer(writer)?;
        self.reader.reload().map_err(TextIndexError::from)?;
        self.traces = current;
        self.version = hot.version;
        self.indexed_bytes = hot
            .traces
            .iter()
            .flat_map(|entry| entry.trace.raw.iter())
            .map(|raw| raw.len())
            .sum();
        Ok(())
    }
}

impl HotTextIndex {
    /// A writer for one update: one indexing thread for a small change, up
    /// to [`MAX_HOT_WRITER_THREADS`] for a large one. Writers live only for
    /// the update, so an idle namespace holds no threads and no arena.
    fn writer_for(&self, changed: &[&HotTraceTable]) -> Result<IndexWriter, QueryError> {
        let spans: usize = changed.iter().map(|entry| entry.trace.raw.len()).sum();
        let threads = std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .min(MAX_HOT_WRITER_THREADS)
            .min(spans / MIN_SPANS_PER_WRITER_THREAD)
            .max(1);
        Ok(self
            .index
            .writer_with_num_threads(threads, threads * HOT_WRITER_BYTES_PER_THREAD)
            .map_err(TextIndexError::from)?)
    }
}

/// Commits an update and waits for the writer's merges, which ends its
/// threads.
fn close_writer(mut writer: IndexWriter) -> Result<(), QueryError> {
    writer.commit().map_err(TextIndexError::from)?;
    writer
        .wait_merging_threads()
        .map_err(TextIndexError::from)?;
    Ok(())
}

/// Replaces the documents of some hot traces with their live spans, on up
/// to [`MAX_HOT_WRITER_THREADS`] threads.
fn index_traces(writer: &IndexWriter, traces: &[&HotTraceTable]) -> Result<(), QueryError> {
    let threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .min(MAX_HOT_WRITER_THREADS)
        .min(traces.len() / MIN_TRACES_PER_INDEX_THREAD)
        .max(1);
    let per_thread = traces.len().div_ceil(threads).max(1);
    std::thread::scope(|scope| {
        let workers: Vec<_> = traces
            .chunks(per_thread)
            .map(|chunk| {
                scope.spawn(move || {
                    chunk
                        .iter()
                        .try_for_each(|entry| index_trace(writer, entry))
                })
            })
            .collect();
        for worker in workers {
            worker
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
        }
        Ok(())
    })
}

/// Replaces one hot trace's documents with its live spans.
fn index_trace(writer: &IndexWriter, entry: &HotTraceTable) -> Result<(), QueryError> {
    let spans = entry.trace.spans()?;
    let live: Vec<&Span> = entry
        .table
        .trace_spans(0)
        .iter()
        .filter_map(|span| spans.get(*span as usize))
        .collect();
    replace_trace_documents(writer, &entry.trace.trace_id, &live)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use slatedb::object_store::memory::InMemory;
    use tracelake_core::{SpanStatus, SpanType};
    use tracelake_ingest::TraceLakeDb;

    fn span(trace_id: &str, text: &str) -> Span {
        Span {
            tenant_id: "tenant".to_string(),
            namespace: "ns".to_string(),
            trace_id: trace_id.to_string(),
            span_id: "root".to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: "step".to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
            input: Some(serde_json::json!(text)),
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

    /// A search that read the hot store before a trace left it must still
    /// find the trace's hot spans, even when the index has since been
    /// brought to the newer hot version.
    #[tokio::test]
    async fn a_search_uses_the_index_at_its_own_hot_version() {
        let db = TraceLakeDb::open_in_memory("/hot-text-version")
            .await
            .unwrap();
        db.put_spans(&[span("trace-1", "needle"), span("trace-2", "hay")])
            .await
            .unwrap();
        let reader = TraceLakeReader::new(db.clone(), Arc::new(InMemory::new()), "base");
        let namespace = ("tenant".to_string(), "ns".to_string());
        let old = reader.hot_tables("tenant", "ns").await.unwrap();
        db.delete_trace("tenant", "ns", "trace-1").await.unwrap();
        let new = reader.hot_tables("tenant", "ns").await.unwrap();
        assert!(new.version > old.version);

        let lock = reader.lock_hot_text(&namespace).await.unwrap();
        let hits = reader
            .search_hot_text(&namespace, lock, &new, "needle")
            .await
            .unwrap();
        assert!(hits.is_empty(), "the newer index has no trace-1");

        let lock = reader.lock_hot_text(&namespace).await.unwrap();
        let hits = reader
            .search_hot_text(&namespace, lock, &old, "needle")
            .await
            .unwrap();
        assert!(
            hits.contains_key("trace-1"),
            "the older snapshot still holds trace-1"
        );
    }
}
