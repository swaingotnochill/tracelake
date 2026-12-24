//! `search_traces()`: filter traces by span status, model, and time range,
//! merging the hot SlateDB store with compacted segments.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use slatedb::object_store::path::Path;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use tracelake_compact::{
    TextIndexError, build_cached_text_index, group_spans, search_index, search_path_text_index,
    search_text_index, validate_text_query,
};
use tracelake_core::{
    NamespaceSchema, SegmentEntry, SegmentFileKind, SegmentStats, Span, SpanStatus, SpanType,
    Trace, TracePack, TracePackError, decode_trace_pack, namespace_prefix,
};

use crate::path_filter::PathFilter;
use crate::path_index::PathLookup;
use crate::trace_fetch::{HotTextState, QueryError, TraceLakeReader, deleted_ids};

/// How many delta indexes may accumulate before a full hot rebuild.
const MAX_HOT_DELTAS: usize = 8;
/// How many spans the deltas may hold before a full hot rebuild.
const MAX_DELTA_SPANS: usize = 10_000;

/// Default result cap when the caller does not set one.
pub const DEFAULT_SEARCH_LIMIT: usize = 100;

/// Cap handed to the text indexes: none. Every trace the text query matches
/// is collected, and [`TraceSearch::limit`] is applied after the final sort,
/// so a text search returns its most recent matches.
const ALL_TEXT_HITS: usize = usize::MAX;

/// Most threads one search uses to decode a pack. Trace blocks decode
/// independently, so the work splits cleanly; the cap keeps one search from
/// taking every core.
const MAX_DECODE_THREADS: usize = 4;

/// Fewest traces worth a thread of their own. Below this a pack is decoded on
/// the calling thread. Tests use a small value so that their small packs
/// take the threaded path too.
const MIN_TRACES_PER_DECODE_THREAD: usize = if cfg!(test) { 4 } else { 256 };

/// Spans kept for a search: trace id, then span id, to the span and the layer
/// it came from. Segments are layers in manifest order, oldest first, and
/// the hot store is the last layer; a later layer's copy of a span wins.
type TraceSpans = HashMap<String, HashMap<String, (usize, Span)>>;

/// Layer of the hot store: above every segment.
const HOT_LAYER: usize = usize::MAX;

/// A segment a search did not read in full, with its layer and the traces
/// that were read from it (none when the segment was pruned).
type PartlyReadSegment<'a> = (usize, &'a SegmentEntry, HashSet<String>);

/// Keeps a span unless a copy from a later layer is already kept.
fn insert_span(kept: &mut TraceSpans, layer: usize, span: Span) {
    let spans = kept.entry(span.trace_id.clone()).or_default();
    if spans
        .get(&span.span_id)
        .is_none_or(|(existing, _)| *existing <= layer)
    {
        spans.insert(span.span_id.clone(), (layer, span));
    }
}

/// How a search reads a segment pack that no path index narrowed down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PackRead {
    /// Only what the search needs: the traces its text query hit (every trace
    /// without one), and only the summary fields of each span when the search
    /// has no path filter and no projection.
    Needed,
    /// Every field of every span of every trace, and the hot store scanned
    /// whatever its statistics say. This is the reference the differential
    /// tests compare [`PackRead::Needed`] against.
    #[cfg_attr(not(test), allow(dead_code))]
    Everything,
}

/// The span fields a trace summary is built from when a search has no path
/// filter and no projection. Deserializing a stored span into this skips its
/// attributes, input, and output without building them.
#[derive(Debug, Deserialize)]
struct SpanHead {
    trace_id: String,
    span_id: String,
    start_time: DateTime<Utc>,
    status: SpanStatus,
    model: Option<String>,
    error: Option<String>,
}

impl SpanHead {
    /// An ordinary span that carries these fields and no payload, so the
    /// merge and summary code treats it like any other span.
    fn into_span(self) -> Span {
        Span {
            tenant_id: String::new(),
            namespace: String::new(),
            trace_id: self.trace_id,
            span_id: self.span_id,
            parent_span_id: None,
            span_type: SpanType::System,
            name: String::new(),
            start_time: self.start_time,
            end_time: None,
            status: self.status,
            attributes: Value::Null,
            input: None,
            output: None,
            tokens: None,
            cost_usd: None,
            model: self.model,
            provider: None,
            error: self.error,
            tags: Vec::new(),
            scores: Vec::new(),
        }
    }
}

/// Trace search filters. A span matches when it satisfies every filter that
/// is set; a trace matches when at least one of its spans matches.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceSearch {
    /// Inclusive lower bound on span `start_time`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_start: Option<DateTime<Utc>>,
    /// Inclusive upper bound on span `start_time`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_end: Option<DateTime<Utc>>,
    /// Match spans with exactly this status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<SpanStatus>,
    /// Match spans whose model equals this string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Full-text query over span name, input, output, and error. A trace
    /// matches when any of its spans matches the query.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_query: Option<String>,
    /// Custom-path filter over span attributes, input, output, or the derived
    /// trace view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<PathFilter>,
    /// Paths to return with each summary, e.g. `attributes.user_id`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include_paths: Vec<String>,
    /// Maximum number of traces to return, most recent match first.
    #[serde(default = "default_limit")]
    pub limit: usize,
}

fn default_limit() -> usize {
    DEFAULT_SEARCH_LIMIT
}

impl Default for TraceSearch {
    fn default() -> Self {
        Self {
            time_start: None,
            time_end: None,
            status: None,
            model: None,
            text_query: None,
            filter: None,
            include_paths: Vec::new(),
            limit: DEFAULT_SEARCH_LIMIT,
        }
    }
}

/// One matching trace: enough to list it in a UI without fetching spans.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceSummary {
    pub trace_id: String,
    /// Every span of the trace, deduplicated across sources.
    pub span_count: u64,
    /// Spans that satisfied all filters.
    pub matched_spans: u64,
    /// Earliest matching span `start_time`.
    pub first_match_time: DateTime<Utc>,
    /// Latest matching span `start_time`.
    pub last_match_time: DateTime<Utc>,
    /// Models on matching spans, sorted and deduplicated.
    pub models: Vec<String>,
    /// First error message among matching spans, in span order.
    pub error: Option<String>,
    /// Worst status over every span of the trace, matching or not: `error`
    /// if any span failed, else `timeout` if any timed out, else `ok`.
    pub status: SpanStatus,
    /// Requested path projection, deduplicated across the trace's spans.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub paths: BTreeMap<String, Vec<Value>>,
}

/// What one attempt of a search took from the hot store and, after it, from
/// the manifest.
struct Taken {
    /// The hot store's write counter from before the hot spans were read.
    hot_version: u64,
    hot_spans: Vec<Span>,
    /// Trace ids deleted in the hot store or listed as deleted by the
    /// manifest.
    deleted: HashSet<String>,
    manifest: Option<tracelake_core::SegmentManifest>,
}

impl TraceLakeReader {
    /// Searches traces by span status, model, and time range.
    ///
    /// Segments whose stats cannot overlap the time filter are skipped when
    /// looking for matches. A remaining pack is read once: only the traces a
    /// text query hit, and only summary fields unless a path filter, a
    /// projection, or live-text verification asks for payloads. Candidate
    /// traces are then looked up in the skipped segments and re-evaluated, so
    /// filters and projections see the complete live trace. Its span count and
    /// status cover the whole trace. Its spans are merged with the hot store —
    /// on a span_id conflict the hot span wins and newer segments override older ones, mirroring [`TraceLakeReader::get_trace`]. Results
    /// are ordered by latest matching span time, most recent first, and
    /// truncated to [`TraceSearch::limit`].
    pub async fn search_traces(
        &self,
        tenant_id: &str,
        namespace: &str,
        search: &TraceSearch,
    ) -> Result<Vec<TraceSummary>, QueryError> {
        self.search_traces_reading(tenant_id, namespace, search, PackRead::Needed)
            .await
    }

    async fn search_traces_reading(
        &self,
        tenant_id: &str,
        namespace: &str,
        search: &TraceSearch,
        read: PackRead,
    ) -> Result<Vec<TraceSummary>, QueryError> {
        namespace_prefix(tenant_id, namespace)?;
        if let Some(filter) = &search.filter {
            filter.validate()?;
        }
        crate::path_filter::validate_projection(&search.include_paths)?;
        if let Some(text_query) = &search.text_query {
            check_text_query(text_query)?;
        }

        self.read_beside_compaction(
            || async move {
                // Read before the hot store. The hot text index built from
                // that read is cached under this version, so it must not be
                // newer than the read: a write that lands while this search
                // runs has to make the next search see a changed version and
                // rebuild.
                let hot_version = self.db.write_version();
                // Scanning a namespace's hot keys is slow right after
                // compaction, when the scan steps over the deleted copies;
                // the statistics can prove there is nothing to find.
                let (hot_spans, hot_deleted) = if read == PackRead::Everything
                    || self.db.may_hold_hot_spans(tenant_id, namespace).await?
                {
                    self.hot_spans(tenant_id, namespace).await?
                } else {
                    (Vec::new(), self.hot_tombstones(tenant_id, namespace).await?)
                };
                let manifest = tracelake_compact::read_manifest(
                    &self.store,
                    &self.base_path,
                    tenant_id,
                    namespace,
                )
                .await?;
                Ok(Taken {
                    hot_version,
                    hot_spans,
                    deleted: deleted_ids(hot_deleted, manifest.as_ref()),
                    manifest,
                })
            },
            |taken| async move {
                self.search_traces_taken(tenant_id, namespace, search, read, taken)
                    .await
            },
        )
        .await
    }

    /// Answers a search from the hot spans and the manifest one attempt
    /// took.
    async fn search_traces_taken(
        &self,
        tenant_id: &str,
        namespace: &str,
        search: &TraceSearch,
        read: PackRead,
        taken: Taken,
    ) -> Result<Vec<TraceSummary>, QueryError> {
        let Taken {
            hot_version,
            hot_spans,
            deleted,
            manifest,
        } = taken;
        let path_schema = tracelake_compact::read_path_schema(
            &self.store,
            &self.base_path,
            tenant_id,
            namespace,
            "spans",
        )
        .await?;
        let path_text = search
            .filter
            .as_ref()
            .and_then(crate::path_filter::indexed_text_filter);
        let text_hits = self
            .text_hits(
                tenant_id,
                namespace,
                manifest.as_ref(),
                (&hot_spans, hot_version),
                search,
            )
            .await?;

        let mut by_trace = TraceSpans::new();
        let mut partly_read: Vec<PartlyReadSegment<'_>> = Vec::new();
        let mut keep = |layer: usize, span: Span| {
            if deleted.contains(&span.trace_id) {
                return;
            }
            if let Some(hits) = &text_hits
                && !hits.contains(&span.trace_id)
            {
                return;
            }
            insert_span(&mut by_trace, layer, span);
        };

        let segments = manifest
            .as_ref()
            .map_or(&[][..], |manifest| &manifest.segments);
        for (layer, entry) in segments.iter().enumerate() {
            if !segment_may_match(entry, search) {
                partly_read.push((layer, entry, HashSet::new()));
                continue;
            }

            if let Some((path, text_query)) = path_text
                && let Some(trace_ids) = self
                    .search_segment_path_text(entry, path, text_query)
                    .await?
            {
                for trace_id in &trace_ids {
                    if let Some(spans) = self.read_segment_trace(entry, trace_id).await? {
                        for span in spans {
                            keep(layer, span);
                        }
                    }
                }
                partly_read.push((layer, entry, trace_ids));
                continue;
            }

            if let Some(filter) = &search.filter {
                match self.lookup_path(entry, filter).await? {
                    PathLookup::Found(slice) => {
                        for trace_id in &slice.trace_ids {
                            if let Some(spans) = self.read_segment_trace(entry, trace_id).await? {
                                for span in spans {
                                    keep(layer, span);
                                }
                            }
                        }
                        partly_read.push((layer, entry, slice.trace_ids.into_iter().collect()));
                        continue;
                    }
                    PathLookup::Absent => {
                        partly_read.push((layer, entry, HashSet::new()));
                        continue;
                    }
                    PathLookup::Unsupported => {}
                }
            }

            if let Some(filter) = &search.filter
                && let Some(index) = self.read_path_index(entry).await?
                && let Some(trace_ids) = filter.matching_trace_ids(&index)
            {
                for trace_id in &trace_ids {
                    if let Some(spans) = self.read_segment_trace(entry, trace_id).await? {
                        for span in spans {
                            keep(layer, span);
                        }
                    }
                }
                partly_read.push((layer, entry, trace_ids.into_iter().collect()));
                continue;
            }

            // Read in full, or every trace the text query hit, which covers
            // every trace the search can list.
            let spans = match read {
                PackRead::Needed => {
                    self.read_segment_spans(entry, text_hits.as_ref(), search)
                        .await?
                }
                PackRead::Everything => {
                    let traces = self.read_segment_traces(entry).await?;
                    traces.into_iter().flatten().collect()
                }
            };
            for span in spans {
                keep(layer, span);
            }
        }

        // Hot spans are inserted last so they override compacted copies.
        for span in hot_spans {
            keep(HOT_LAYER, span);
        }

        let candidate_ids: Vec<String> = by_trace.keys().cloned().collect();
        let needs_payloads = search.filter.is_some()
            || !search.include_paths.is_empty()
            || search.text_query.is_some();
        self.complete_candidate_traces(&partly_read, &mut by_trace, &candidate_ids, needs_payloads)
            .await?;
        let mut summaries =
            summarize_candidates(&by_trace, &candidate_ids, search, path_schema.as_ref())?;

        summaries.sort_by(|a, b| {
            b.last_match_time
                .cmp(&a.last_match_time)
                .then_with(|| a.trace_id.cmp(&b.trace_id))
        });
        summaries.truncate(search.limit);

        Ok(summaries)
    }

    /// Hydrates candidate traces before filters and projections are evaluated,
    /// so decisions only depend on the complete, newest-copy live trace.
    ///
    /// The filters decide which traces are listed and which of their spans
    /// matched, and a segment the filters rule out is not read for that. But
    /// a listed trace can have spans in such a segment, pruned by time or
    /// narrowed by a path index, and its count and status must not depend on
    /// where its spans are stored. So candidates are looked up in every segment
    /// that was not read in full before filtering and projection. The bloom
    /// filter rules most of them out, and the pack is read only for the rest.
    async fn complete_candidate_traces(
        &self,
        partly_read: &[PartlyReadSegment<'_>],
        kept: &mut TraceSpans,
        candidates: &[String],
        needs_payloads: bool,
    ) -> Result<(), QueryError> {
        if partly_read.is_empty() || candidates.is_empty() {
            return Ok(());
        }

        for (layer, entry, read) in partly_read {
            let unseen: Vec<String> = candidates
                .iter()
                .filter(|trace_id| !read.contains(*trace_id))
                .cloned()
                .collect();
            let candidates = self.traces_segment_may_hold(entry, unseen).await?;
            if candidates.is_empty() {
                continue;
            }

            let bytes = self.fetch_segment_pack(entry).await?;
            let pack = decode_trace_pack(&bytes)?;
            for span in decode_pack_traces(pack, &candidates, needs_payloads)? {
                insert_span(kept, *layer, span);
            }
        }

        Ok(())
    }

    /// The trace ids a segment's bloom filter cannot rule out; all of them
    /// when the segment has no bloom file.
    async fn traces_segment_may_hold(
        &self,
        entry: &SegmentEntry,
        trace_ids: Vec<String>,
    ) -> Result<Vec<String>, QueryError> {
        let bloom_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Bloom);
        let Some(bloom_file) = bloom_file.filter(|_| !trace_ids.is_empty()) else {
            return Ok(trace_ids);
        };

        let bloom = self.bloom_for_file(&bloom_file.path).await?;

        Ok(trace_ids
            .into_iter()
            .filter(|trace_id| bloom.contains(trace_id.as_bytes()))
            .collect())
    }

    /// Trace ids matched by the text query, over every compacted segment and
    /// the hot store. `None` when the query has no text term. `hot` is the
    /// hot scan and the write version read before it was taken.
    ///
    /// No segment is skipped here, not even one the time filter rules out:
    /// the text selects traces, and the span that mentions it need not be
    /// the span that satisfies the other filters, so it can sit in a segment
    /// that holds no structural match.
    async fn text_hits(
        &self,
        tenant_id: &str,
        namespace: &str,
        manifest: Option<&tracelake_core::SegmentManifest>,
        hot: (&[Span], u64),
        search: &TraceSearch,
    ) -> Result<Option<HashSet<String>>, QueryError> {
        let Some(text_query) = &search.text_query else {
            return Ok(None);
        };

        let mut hits = HashSet::new();
        if let Some(manifest) = manifest {
            for entry in &manifest.segments {
                hits.extend(
                    self.search_segment_text(entry, text_query, ALL_TEXT_HITS)
                        .await?,
                );
            }
        }

        hits.extend(
            self.hot_text_hits(tenant_id, namespace, hot, text_query, ALL_TEXT_HITS)
                .await?,
        );

        Ok(Some(hits))
    }

    async fn search_segment_path_text(
        &self,
        entry: &SegmentEntry,
        path: &str,
        text_query: &str,
    ) -> Result<Option<HashSet<String>>, QueryError> {
        if let Some(indexed) = &entry.stats.text_paths
            && !indexed.iter().any(|declared| declared == path)
        {
            return Ok(None);
        }
        let Some(text_file) = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Text)
        else {
            return Ok(None);
        };

        let bytes = self
            .store
            .get(&Path::from(text_file.path.as_str()))
            .await?
            .bytes()
            .await?;

        match search_path_text_index(&bytes, path, text_query) {
            Ok(trace_ids) => Ok(Some(trace_ids.into_iter().collect())),
            // An older segment index has no JSON attribute field; the exact
            // span scan is still correct. It is also what answers a text the
            // parser is not given because it is over a limit.
            Err(TextIndexError::Query(_))
            | Err(TextIndexError::QueryLimit(_))
            | Err(TextIndexError::Tantivy(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn search_segment_text(
        &self,
        entry: &SegmentEntry,
        text_query: &str,
        limit: usize,
    ) -> Result<HashSet<String>, QueryError> {
        let text_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Text)
            .ok_or(QueryError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::Text.extension(),
            })?;

        let bytes = self
            .store
            .get(&Path::from(text_file.path.as_str()))
            .await?
            .bytes()
            .await?;

        Ok(search_text_index(&bytes, text_query, limit)?
            .into_iter()
            .collect())
    }

    /// Reads one segment pack for a search. With text hits only those traces
    /// are decoded, otherwise every trace. Spans are decoded in full when the
    /// search has a path filter or a projection, which read payloads, and as
    /// [`SpanHead`] otherwise. Spans of one trace keep their stored order.
    async fn read_segment_spans(
        &self,
        entry: &SegmentEntry,
        text_hits: Option<&HashSet<String>>,
        search: &TraceSearch,
    ) -> Result<Vec<Span>, QueryError> {
        if text_hits.is_some_and(HashSet::is_empty) {
            return Ok(Vec::new());
        }

        let bytes = self.fetch_segment_pack(entry).await?;
        let pack = decode_trace_pack(&bytes)?;
        let trace_ids: Vec<String> = match text_hits {
            Some(hits) => hits.iter().cloned().collect(),
            None => pack.trace_ids()?,
        };
        let needs_payloads = search.filter.is_some()
            || !search.include_paths.is_empty()
            || search.text_query.is_some();

        Ok(decode_pack_traces(pack, &trace_ids, needs_payloads)?)
    }

    /// Fetches the whole trace pack of one segment.
    async fn fetch_segment_pack(
        &self,
        entry: &SegmentEntry,
    ) -> Result<slatedb::bytes::Bytes, QueryError> {
        let pack_file = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .ok_or(QueryError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::TracePack.extension(),
            })?;

        Ok(self
            .store
            .get(&Path::from(pack_file.path.as_str()))
            .await?
            .bytes()
            .await?)
    }

    /// Reads every trace of one segment pack. The pack is fetched and
    /// validated once, then each directory entry is decoded.
    pub(crate) async fn read_segment_traces(
        &self,
        entry: &SegmentEntry,
    ) -> Result<Vec<Vec<Span>>, QueryError> {
        let bytes = self.fetch_segment_pack(entry).await?;
        let pack = decode_trace_pack(&bytes)?;
        let mut traces = Vec::with_capacity(pack.trace_count());
        for trace_id in pack.trace_ids()? {
            traces.push(pack.read_trace(&trace_id)?.unwrap_or_default());
        }

        Ok(traces)
    }
}

/// Hot text hits for one namespace, reusing a cached index until the hot store
/// changes.
impl TraceLakeReader {
    async fn hot_text_hits(
        &self,
        tenant_id: &str,
        namespace: &str,
        (hot_spans, version): (&[Span], u64),
        text_query: &str,
        limit: usize,
    ) -> Result<HashSet<String>, QueryError> {
        if hot_spans.is_empty() {
            return Ok(HashSet::new());
        }

        // A reader process has no write counter to invalidate the cache, so it
        // rebuilds the hot index per query instead of serving a stale one.
        if self.db.is_read_only() {
            let traces = traces_of(hot_spans);
            let index = build_cached_text_index(&traces)?;
            self.hot_text.record_build();
            return Ok(search_index(index.index(), text_query, limit)?
                .into_iter()
                .collect());
        }

        // `version` was read before `hot_spans` were scanned, so an index
        // built from them is never filed under a newer version than its data.
        let key = (tenant_id.to_string(), namespace.to_string());
        let state = match self.hot_text.state(&key) {
            Some(state) => state,
            None => {
                let built = Arc::new(std::sync::Mutex::new(full_hot_state(hot_spans, version)?));
                self.hot_text.record_build();
                self.hot_text.store_state(key.clone(), Arc::clone(&built));
                built
            }
        };

        let mut state = match state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        if state.version != version {
            let mut seen = HashSet::new();
            let mut new_spans = Vec::new();
            let mut needs_rebuild = false;

            for span in hot_spans {
                seen.insert((span.trace_id.clone(), span.span_id.clone()));
                let fingerprint = text_fingerprint(span);
                match state
                    .fingerprints
                    .get(&(span.trace_id.clone(), span.span_id.clone()))
                {
                    Some(existing) if *existing == fingerprint => {}
                    Some(_) => {
                        needs_rebuild = true;
                        break;
                    }
                    None => new_spans.push((span.clone(), fingerprint)),
                }
            }
            if !needs_rebuild && state.fingerprints.keys().any(|id| !seen.contains(id)) {
                needs_rebuild = true;
            }

            if needs_rebuild {
                *state = full_hot_state(hot_spans, version)?;
                self.hot_text.record_build();
            } else if !new_spans.is_empty() {
                if state.deltas.len() >= MAX_HOT_DELTAS
                    || state.delta_spans + new_spans.len() > MAX_DELTA_SPANS
                {
                    *state = full_hot_state(hot_spans, version)?;
                    self.hot_text.record_build();
                } else {
                    let spans: Vec<Span> = new_spans.iter().map(|(span, _)| span.clone()).collect();
                    let traces = traces_of(&spans);
                    let delta = Arc::new(build_cached_text_index(&traces)?);
                    state.deltas.push(delta);
                    state.delta_spans += spans.len();
                    for (span, fingerprint) in new_spans {
                        state
                            .fingerprints
                            .insert((span.trace_id.clone(), span.span_id.clone()), fingerprint);
                    }
                    state.version = version;
                    self.hot_text.record_build();
                }
            } else {
                // A write touched fields the text index does not cover.
                state.version = version;
            }
        }

        let mut hits = HashSet::new();
        for index in std::iter::once(&state.base).chain(state.deltas.iter()) {
            hits.extend(search_index(index.index(), text_query, limit)?);
        }
        Ok(hits)
    }
}

/// Rejects a text query that is over a size limit or that the parser cannot
/// read before any data is touched, so the answer is the same whether the
/// namespace is hot, compacted, or empty. The caller's mistake is reported as an invalid query, not as a
/// text index failure.
fn check_text_query(text_query: &str) -> Result<(), QueryError> {
    match validate_text_query(text_query) {
        Ok(()) => Ok(()),
        Err(TextIndexError::Query(error)) => Err(QueryError::InvalidQuery {
            reason: format!("invalid text_query: {error}"),
        }),
        Err(TextIndexError::QueryLimit(reason)) => Err(QueryError::InvalidQuery {
            reason: format!("invalid text_query: {reason}"),
        }),
        Err(error) => Err(error.into()),
    }
}

/// Decodes the named traces of a pack, in order, on up to
/// [`MAX_DECODE_THREADS`] threads. Ids the pack does not hold are skipped.
fn decode_pack_traces(
    pack: TracePack<'_>,
    trace_ids: &[String],
    needs_payloads: bool,
) -> Result<Vec<Span>, TracePackError> {
    let threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZero::get)
        .min(MAX_DECODE_THREADS)
        .min(trace_ids.len() / MIN_TRACES_PER_DECODE_THREAD);
    if threads <= 1 {
        return decode_traces(pack, trace_ids, needs_payloads);
    }

    let per_thread = trace_ids.len().div_ceil(threads);
    std::thread::scope(|scope| {
        let workers: Vec<_> = trace_ids
            .chunks(per_thread)
            .map(|ids| scope.spawn(move || decode_traces(pack, ids, needs_payloads)))
            .collect();

        let mut spans = Vec::new();
        for worker in workers {
            let decoded = worker
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            spans.extend(decoded?);
        }
        Ok(spans)
    })
}

/// Decodes the named traces of a pack on the calling thread: full spans when
/// the search reads payloads, [`SpanHead`] otherwise.
fn decode_traces(
    pack: TracePack<'_>,
    trace_ids: &[String],
    needs_payloads: bool,
) -> Result<Vec<Span>, TracePackError> {
    let mut spans = Vec::new();
    for trace_id in trace_ids {
        if needs_payloads {
            spans.extend(pack.read_trace(trace_id)?.unwrap_or_default());
        } else {
            let heads: Vec<SpanHead> = pack.read_trace_as(trace_id)?.unwrap_or_default();
            spans.extend(heads.into_iter().map(SpanHead::into_span));
        }
    }

    Ok(spans)
}

fn full_hot_state(hot_spans: &[Span], version: u64) -> Result<HotTextState, QueryError> {
    let traces = traces_of(hot_spans);
    let base = Arc::new(build_cached_text_index(&traces)?);
    let fingerprints = hot_spans
        .iter()
        .map(|span| {
            (
                (span.trace_id.clone(), span.span_id.clone()),
                text_fingerprint(span),
            )
        })
        .collect();

    Ok(HotTextState {
        version,
        base,
        fingerprints,
        deltas: Vec::new(),
        delta_spans: 0,
    })
}

fn traces_of(spans: &[Span]) -> Vec<Trace> {
    group_spans(spans.to_vec())
        .into_iter()
        .flat_map(|group| group.traces)
        .collect()
}

fn text_fingerprint(span: &Span) -> u64 {
    let mut hasher = DefaultHasher::new();
    span.span_id.hash(&mut hasher);
    span.name.hash(&mut hasher);
    span.error.hash(&mut hasher);
    serde_json::to_string(&span.input)
        .unwrap_or_default()
        .hash(&mut hasher);
    serde_json::to_string(&span.output)
        .unwrap_or_default()
        .hash(&mut hasher);
    hasher.finish()
}

/// Whether a segment's stats and path bounds leave any possibility of a
/// matching span for this search. Missing stats never prune.
fn segment_may_match(entry: &SegmentEntry, search: &TraceSearch) -> bool {
    stats_may_overlap(&entry.stats, search)
        && search
            .filter
            .as_ref()
            .is_none_or(|filter| filter.may_match_segment(&entry.stats))
}

/// Whether a segment's stats leave any possibility of a matching span for
/// this search. Missing stats never prune.
fn stats_may_overlap(stats: &SegmentStats, search: &TraceSearch) -> bool {
    if let Some(query_start) = search.time_start
        && let Some(segment_max) = stats.start_time_max
        && segment_max < query_start
    {
        return false;
    }
    if let Some(query_end) = search.time_end
        && let Some(segment_min) = stats.start_time_min
        && segment_min > query_end
    {
        return false;
    }

    true
}

/// Whether one span satisfies every set filter.
fn span_matches(span: &Span, search: &TraceSearch) -> bool {
    if let Some(start) = search.time_start
        && span.start_time < start
    {
        return false;
    }
    if let Some(end) = search.time_end
        && span.start_time > end
    {
        return false;
    }
    if let Some(status) = &search.status
        && &span.status != status
    {
        return false;
    }
    if let Some(model) = &search.model
        && span.model.as_deref() != Some(model.as_str())
    {
        return false;
    }

    true
}

/// Summarizes hydrated candidates, dropping stale text hits whose live span
/// copies no longer answer the query. One index over every candidate's live
/// spans answers the whole text recheck, so the cost is a single build per
/// query rather than one per candidate.
fn summarize_candidates(
    by_trace: &TraceSpans,
    candidates: &[String],
    search: &TraceSearch,
    schema: Option<&NamespaceSchema>,
) -> Result<Vec<TraceSummary>, QueryError> {
    let text_matches: Option<HashSet<String>> = match &search.text_query {
        Some(text_query) => {
            let live: Vec<Span> = candidates
                .iter()
                .filter_map(|trace_id| by_trace.get(trace_id))
                .flat_map(|spans| spans.values().map(|(_, span)| span.clone()))
                .collect();
            let index = build_cached_text_index(&traces_of(&live))?;
            let limit = candidates.len().max(1);
            let matches = search_index(index.index(), text_query, limit)?;
            Some(matches.into_iter().collect())
        }
        None => None,
    };
    let mut summaries = Vec::new();
    for trace_id in candidates {
        let Some(spans) = by_trace.get(trace_id) else {
            continue;
        };
        if let Some(matches) = &text_matches
            && !matches.contains(trace_id)
        {
            continue;
        }
        let Some(summary) = summarize_trace(trace_id, spans, search, schema) else {
            continue;
        };
        summaries.push(summary);
    }
    Ok(summaries)
}

/// Builds one trace's summary from its deduplicated spans, or `None` when no
/// span matches the search.
fn summarize_trace(
    trace_id: &str,
    spans: &HashMap<String, (usize, Span)>,
    search: &TraceSearch,
    schema: Option<&NamespaceSchema>,
) -> Option<TraceSummary> {
    let mut all: Vec<&Span> = spans.values().map(|(_, span)| span).collect();
    let status = worst_status(all.iter().copied());
    all.sort_by(|a, b| {
        a.start_time
            .cmp(&b.start_time)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });

    if let Some(filter) = &search.filter
        && !filter.matches_trace_spans_with_schema(&all, schema)
    {
        return None;
    }

    let paths =
        crate::path_filter::project_trace_paths_with_schema(&all, &search.include_paths, schema)
            .unwrap_or_default();

    let mut matched: Vec<&Span> = all
        .into_iter()
        .filter(|span| span_matches(span, search))
        .collect();
    if matched.is_empty() {
        return None;
    }

    matched.sort_by(|a, b| {
        a.start_time
            .cmp(&b.start_time)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });

    let mut models: Vec<String> = {
        let unique: HashSet<&str> = matched
            .iter()
            .filter_map(|span| span.model.as_deref())
            .collect();
        unique.into_iter().map(str::to_string).collect()
    };
    models.sort();

    Some(TraceSummary {
        trace_id: trace_id.to_string(),
        span_count: spans.len() as u64,
        matched_spans: matched.len() as u64,
        first_match_time: matched[0].start_time,
        last_match_time: matched[matched.len() - 1].start_time,
        models,
        error: matched.iter().find_map(|span| span.error.clone()),
        status,
        paths,
    })
}

/// The most severe status among spans: an error outranks a timeout, which
/// outranks ok. No spans at all is ok.
fn worst_status<'a>(spans: impl IntoIterator<Item = &'a Span>) -> SpanStatus {
    let mut worst = SpanStatus::Ok;
    for span in spans {
        match span.status {
            SpanStatus::Error => return SpanStatus::Error,
            SpanStatus::Timeout => worst = SpanStatus::Timeout,
            SpanStatus::Ok => {}
        }
    }
    worst
}

#[cfg(test)]
mod differential;

#[cfg(test)]
mod verification;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path_filter::{FilterScope, PathOperator, PathPredicate};
    use chrono::TimeZone;
    use serde_json::json;
    use slatedb::object_store::ObjectStore;
    use slatedb::object_store::memory::InMemory;
    use std::sync::Arc;
    use tracelake_compact::Compactor;
    use tracelake_core::{EvalScore, SpanType};
    use tracelake_ingest::TraceLakeDb;

    const BASE_PATH: &str = "tracelake/segments";

    fn make_span(trace_id: &str, span_id: &str, nanos: i64) -> Span {
        Span {
            tenant_id: "tenantid-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap()
                + chrono::Duration::nanoseconds(nanos),
            end_time: None,
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
            input: Some(json!({ "prompt": "hello" })),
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

    /// Compacts `spans` through a fresh hot store, giving each batch its own
    /// segment.
    async fn compact_spans(store: &Arc<dyn ObjectStore>, spans: &[Span]) {
        let db = TraceLakeDb::open_in_memory("/search-compact-source")
            .await
            .expect("compaction source db should open");
        db.put_spans(spans).await.expect("spans should write");
        Compactor::new(Arc::clone(store), BASE_PATH)
            .compact(&db)
            .await
            .expect("compaction should succeed");
    }

    /// A reader over a fresh store whose hot store holds `hot`.
    async fn reader_with_hot(hot: &[Span]) -> TraceLakeReader {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = TraceLakeDb::open_in_memory("/search-reader")
            .await
            .expect("db should open");
        if !hot.is_empty() {
            db.put_spans(hot).await.expect("hot spans should write");
        }
        TraceLakeReader::new(db, store, BASE_PATH)
    }

    fn failed_search() -> TraceSearch {
        TraceSearch {
            status: Some(SpanStatus::Error),
            ..TraceSearch::default()
        }
    }

    fn path_filter(
        scope: FilterScope,
        path: &str,
        op: PathOperator,
        value: serde_json::Value,
    ) -> TraceSearch {
        TraceSearch {
            filter: Some(PathFilter::Predicate(PathPredicate {
                scope,
                path: path.to_string(),
                op,
                value: Some(value),
            })),
            ..TraceSearch::default()
        }
    }

    fn path_trace_spans() -> Vec<Span> {
        let mut root_one = make_span("trace-one", "root-one", 1_000_000_000);
        root_one.attributes = json!({ "user_id": "u1", "tags": ["a", "b"] });
        root_one.status = SpanStatus::Error;

        root_one.scores = vec![EvalScore {
            name: "quality".to_string(),
            value: 0.95,
        }];

        let mut child_one = make_span("trace-one", "child-one", 2_000_000_000);
        child_one.parent_span_id = Some("root-one".to_string());
        child_one.attributes = json!({
            "tool": "search",
            "tool_output": "Tool timeout after 30s"
        });
        child_one.scores = vec![EvalScore {
            name: "quality".to_string(),
            value: 0.4,
        }];

        let mut root_two = make_span("trace-two", "root-two", 3_000_000_000);
        root_two.attributes = json!({ "user_id": "u2", "tags": ["b"] });

        vec![root_one, child_one, root_two]
    }

    #[tokio::test]
    async fn path_filters_match_hot_and_compacted_traces() {
        let spans = path_trace_spans();
        let hot = reader_with_hot(&spans).await;
        let any = path_filter(
            FilterScope::Any,
            "attributes.user_id",
            PathOperator::Eq,
            json!("u1"),
        );
        let root = path_filter(
            FilterScope::Root,
            "attributes.user_id",
            PathOperator::Eq,
            json!("u1"),
        );
        let trace = path_filter(
            FilterScope::Trace,
            "trace.status",
            PathOperator::Eq,
            json!("error"),
        );
        let all = path_filter(
            FilterScope::All,
            "attributes.user_id",
            PathOperator::Eq,
            json!("u1"),
        );

        for search in [&any, &root, &trace] {
            let summaries = hot
                .search_traces("tenantid-1", "default", search)
                .await
                .expect("hot path search should succeed");
            assert_eq!(summaries.len(), 1, "{search:?}");
            assert_eq!(summaries[0].trace_id, "trace-one");
        }

        let summaries = hot
            .search_traces("tenantid-1", "default", &all)
            .await
            .expect("all-scope search should succeed");
        assert!(summaries.is_empty());

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        compact_spans(&store, &spans).await;
        let cold_db = TraceLakeDb::open_in_memory("/search-path-cold")
            .await
            .expect("cold db should open");
        let cold = TraceLakeReader::new(cold_db, store, BASE_PATH);

        for search in [&any, &root, &trace] {
            let summaries = cold
                .search_traces("tenantid-1", "default", search)
                .await
                .expect("cold path search should succeed");
            assert_eq!(summaries.len(), 1, "{search:?}");
            assert_eq!(summaries[0].trace_id, "trace-one");
        }
    }

    #[tokio::test]
    async fn path_text_filters_match_hot_and_compacted_traces() {
        let spans = path_trace_spans();
        let search = TraceSearch {
            filter: Some(PathFilter::Predicate(PathPredicate {
                scope: FilterScope::Any,
                path: "attributes.tool_output".to_string(),
                op: PathOperator::Text,
                value: Some(json!("TIMEOUT")),
            })),
            ..TraceSearch::default()
        };

        let hot = reader_with_hot(&spans).await;
        let summaries = hot
            .search_traces("tenantid-1", "default", &search)
            .await
            .expect("hot path text search should succeed");
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].trace_id, "trace-one");

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        compact_spans(&store, &spans).await;
        let cold_db = TraceLakeDb::open_in_memory("/search-path-text-cold")
            .await
            .expect("cold db should open");
        let cold = TraceLakeReader::new(cold_db, store, BASE_PATH);
        let summaries = cold
            .search_traces("tenantid-1", "default", &search)
            .await
            .expect("cold path text search should succeed");
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].trace_id, "trace-one");
    }

    #[tokio::test]
    async fn projection_returns_selected_span_and_trace_paths() {
        let spans = path_trace_spans();
        let hot = reader_with_hot(&spans).await;
        let search = TraceSearch {
            filter: Some(PathFilter::Predicate(PathPredicate {
                scope: FilterScope::Any,
                path: "attributes.user_id".to_string(),
                op: PathOperator::Eq,
                value: Some(json!("u1")),
            })),
            include_paths: vec![
                "attributes.user_id".to_string(),
                "trace.status".to_string(),
                "trace.max_score".to_string(),
            ],
            ..TraceSearch::default()
        };

        let summaries = hot
            .search_traces("tenantid-1", "default", &search)
            .await
            .expect("projected search should succeed");
        assert_eq!(summaries.len(), 1);
        assert_eq!(
            summaries[0].paths.get("attributes.user_id"),
            Some(&vec![json!("u1")])
        );
        assert_eq!(
            summaries[0].paths.get("trace.status"),
            Some(&vec![json!("error")])
        );
        assert_eq!(
            summaries[0].paths.get("trace.max_score"),
            Some(&vec![json!(0.95)])
        );
    }

    #[tokio::test]
    async fn invalid_path_filters_are_rejected_before_reading() {
        let reader = reader_with_hot(&[]).await;
        let search = path_filter(
            FilterScope::Any,
            "not-a-root.user_id",
            PathOperator::Eq,
            json!("u1"),
        );

        assert!(matches!(
            reader.search_traces("tenantid-1", "default", &search).await,
            Err(QueryError::InvalidQuery { .. })
        ));
    }

    #[tokio::test]
    async fn search_returns_empty_when_no_source_holds_matches() {
        let reader = reader_with_hot(&[]).await;

        let summaries = reader
            .search_traces("tenantid-1", "default", &failed_search())
            .await
            .expect("empty search should not error");

        assert!(summaries.is_empty());
    }

    #[tokio::test]
    async fn search_finds_failed_traces_in_the_hot_store() {
        let mut failed_root = make_span("trace-failed", "span-a", 1_000_000_000);
        failed_root.status = SpanStatus::Error;
        failed_root.error = Some("model timeout".to_string());
        failed_root.model = Some("gpt-4o".to_string());

        let mut failed_child = make_span("trace-failed", "span-b", 2_000_000_000);
        failed_child.status = SpanStatus::Error;
        failed_child.error = Some("child crashed".to_string());
        failed_child.model = Some("claude-3".to_string());

        let mut ok_trace = make_span("trace-ok", "span-a", 3_000_000_000);
        ok_trace.model = Some("gpt-4o".to_string());

        let reader = reader_with_hot(&[failed_root, failed_child, ok_trace]).await;

        let summaries = reader
            .search_traces("tenantid-1", "default", &failed_search())
            .await
            .expect("failed search should succeed");

        assert_eq!(summaries.len(), 1);
        let summary = &summaries[0];
        assert_eq!(summary.trace_id, "trace-failed");
        assert_eq!(summary.span_count, 2);
        assert_eq!(summary.matched_spans, 2);
        assert_eq!(
            summary.models,
            vec!["claude-3".to_string(), "gpt-4o".to_string()]
        );
        assert_eq!(summary.error.as_deref(), Some("model timeout"));
    }

    #[tokio::test]
    async fn search_filters_by_model() {
        let mut gpt = make_span("trace-gpt", "span-a", 1);
        gpt.model = Some("gpt-4o".to_string());
        let mut claude = make_span("trace-claude", "span-a", 2);
        claude.model = Some("claude-3".to_string());

        let reader = reader_with_hot(&[gpt, claude]).await;

        let summaries = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    model: Some("claude-3".to_string()),
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("model search should succeed");

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].trace_id, "trace-claude");
    }

    #[tokio::test]
    async fn search_time_range_uses_stats_to_skip_segments() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let second = 1_000_000_000i64;
        let early = vec![
            make_span("trace-early", "span-a", 1),
            make_span("trace-early-2", "span-a", 2),
        ];
        compact_spans(&store, &early).await;

        let late: Vec<Span> = (0..2)
            .map(|i| make_span(&format!("trace-late-{i}"), "span-a", second + i + 1))
            .collect();
        compact_spans(&store, &late).await;

        // Delete the late pack: the query window only touches the early
        // segment, so a working stats prune never reads it.
        let manifest = tracelake_compact::read_manifest(&store, BASE_PATH, "tenantid-1", "default")
            .await
            .expect("manifest should read")
            .expect("manifest should exist");
        let late_pack = manifest.segments[1]
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::TracePack)
            .expect("pack should exist");
        store
            .delete(&Path::from(late_pack.path.as_str()))
            .await
            .expect("late pack should delete");

        let db = TraceLakeDb::open_in_memory("/search-stats-prune")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let window = TraceSearch {
            time_start: Some(Utc.with_ymd_and_hms(2026, 6, 16, 9, 59, 59).unwrap()),
            time_end: Some(Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 1).unwrap()),
            ..TraceSearch::default()
        };
        let summaries = reader
            .search_traces("tenantid-1", "default", &window)
            .await
            .expect("pruned search must not read the late pack");

        let mut ids: Vec<&str> = summaries.iter().map(|s| s.trace_id.as_str()).collect();
        ids.sort();
        assert_eq!(ids, vec!["trace-early", "trace-early-2"]);
    }

    #[tokio::test]
    async fn search_prefers_hot_span_versions_over_compacted() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let original = make_span("trace-1", "span-a", 1);
        compact_spans(&store, std::slice::from_ref(&original)).await;

        // The same span re-written with a newer status after compaction.
        let mut updated = original.clone();
        updated.status = SpanStatus::Error;
        updated.error = Some("failed on retry".to_string());

        let db = TraceLakeDb::open_in_memory("/search-hot-precedence")
            .await
            .expect("db should open");
        db.put_spans(std::slice::from_ref(&updated))
            .await
            .expect("hot span should write");

        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);
        let summaries = reader
            .search_traces("tenantid-1", "default", &failed_search())
            .await
            .expect("precedence search should succeed");

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].trace_id, "trace-1");
        assert_eq!(
            summaries[0].span_count, 1,
            "hot copy should dedup the compacted one"
        );
    }

    #[tokio::test]
    async fn search_merges_matches_across_compacted_and_hot() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let mut compacted = make_span("trace-1", "span-a", 1);
        compacted.status = SpanStatus::Error;
        compacted.error = Some("compacted failure".to_string());
        compact_spans(&store, std::slice::from_ref(&compacted)).await;

        let mut hot = make_span("trace-1", "span-b", 2);
        hot.status = SpanStatus::Error;

        let db = TraceLakeDb::open_in_memory("/search-merge")
            .await
            .expect("db should open");
        db.put_spans(std::slice::from_ref(&hot))
            .await
            .expect("hot span should write");

        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);
        let summaries = reader
            .search_traces("tenantid-1", "default", &failed_search())
            .await
            .expect("merged search should succeed");

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].span_count, 2);
        assert_eq!(summaries[0].matched_spans, 2);
    }

    #[tokio::test]
    async fn search_returns_most_recent_matches_first_up_to_limit() {
        let spans: Vec<Span> = (0..5)
            .map(|i| make_span(&format!("trace-{i}"), "span-a", (5 - i) as i64))
            .collect();
        let reader = reader_with_hot(&spans).await;

        let summaries = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    limit: 2,
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("limit search should succeed");

        let ids: Vec<&str> = summaries.iter().map(|s| s.trace_id.as_str()).collect();
        // trace-0's span is the latest (5ns), so most-recent-first puts it
        // first.
        assert_eq!(ids, vec!["trace-0", "trace-1"]);
    }

    #[tokio::test]
    async fn search_over_1000_traces_finds_exactly_the_failed_ones() {
        const TRACE_COUNT: usize = 1_000;
        const SPANS_PER_TRACE: usize = 3;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let mut spans = Vec::with_capacity(TRACE_COUNT * SPANS_PER_TRACE);
        let mut expected_failed: Vec<String> = Vec::new();
        for trace_num in 0..TRACE_COUNT {
            let trace_id = format!("trace-{trace_num:04}");
            let failed = trace_num % 7 == 3;
            if failed {
                expected_failed.push(trace_id.clone());
            }

            for span_num in 0..SPANS_PER_TRACE {
                let mut span = make_span(
                    &trace_id,
                    &format!("span-{span_num}"),
                    (trace_num * SPANS_PER_TRACE + span_num) as i64 * 1_000_000,
                );
                span.model = Some(
                    if trace_num % 2 == 0 {
                        "gpt-4o"
                    } else {
                        "claude-3"
                    }
                    .to_string(),
                );
                if failed && span_num == 1 {
                    span.status = SpanStatus::Error;
                    span.error = Some(format!("failure in {trace_id}"));
                }
                spans.push(span);
            }
        }
        compact_spans(&store, &spans).await;

        let db = TraceLakeDb::open_in_memory("/search-1000")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let summaries = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    status: Some(SpanStatus::Error),
                    limit: TRACE_COUNT,
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("failed search should succeed");

        // Results come back most recent first: highest trace number first.
        let mut expected: Vec<&str> = expected_failed.iter().map(String::as_str).collect();
        expected.reverse();
        let found: Vec<&str> = summaries.iter().map(|s| s.trace_id.as_str()).collect();
        assert_eq!(
            found, expected,
            "search must return exactly the failed traces"
        );

        for summary in &summaries {
            assert_eq!(summary.span_count, SPANS_PER_TRACE as u64);
            assert_eq!(summary.matched_spans, 1);
            assert_eq!(
                summary.error.as_deref(),
                Some(format!("failure in {}", summary.trace_id).as_str())
            );
        }
    }

    #[tokio::test]
    async fn text_search_finds_compacted_traces_by_prompt_and_output() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let mut hallucination = make_span("trace-hallucination", "span-a", 1);
        hallucination.input = Some(json!({ "prompt": "explain the refund policy" }));
        hallucination.output = Some(json!({ "text": "the agent invented a 90 day window" }));

        let mut refund = make_span("trace-refund", "span-a", 2);
        refund.output = Some(json!({ "text": "refunds post within five business days" }));

        compact_spans(&store, &[hallucination, refund]).await;

        let db = TraceLakeDb::open_in_memory("/search-text")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let summaries = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    text_query: Some("invented".to_string()),
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("text search should succeed");

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].trace_id, "trace-hallucination");
    }

    #[tokio::test]
    async fn text_search_covers_hot_spans_before_compaction() {
        let mut hot = make_span("trace-hot", "span-a", 1);
        hot.error = Some("tool timeout after 30s".to_string());
        let reader = reader_with_hot(&[hot]).await;

        let summaries = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    text_query: Some("timeout".to_string()),
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("hot text search should succeed");

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].trace_id, "trace-hot");
    }

    #[tokio::test]
    async fn hot_text_tracks_equal_span_ids_in_different_traces() {
        let mut first = make_span("trace-first", "shared", 1);
        first.input = Some(json!({ "prompt": "first-word" }));
        let reader = reader_with_hot(std::slice::from_ref(&first)).await;
        let query = TraceSearch {
            text_query: Some("first-word".to_string()),
            ..TraceSearch::default()
        };
        assert_eq!(
            reader
                .search_traces("tenantid-1", "default", &query)
                .await
                .unwrap()
                .len(),
            1
        );

        let mut second = make_span("trace-second", "shared", 2);
        second.input = Some(json!({ "prompt": "second-word" }));
        reader.db.put_span(&second).await.unwrap();
        let found = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    text_query: Some("second-word".to_string()),
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("a same-named span in another trace needs a hot delta");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].trace_id, "trace-second");
    }

    #[tokio::test]
    async fn text_hits_are_rechecked_after_newest_copies_are_merged() {
        let mut cold = make_span("trace-stale", "shared", 1);
        cold.input = Some(json!({ "prompt": "stale-word" }));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        compact_spans(&store, std::slice::from_ref(&cold)).await;

        let mut live = cold.clone();
        live.input = Some(json!({ "prompt": "replacement" }));
        let db = TraceLakeDb::open_in_memory("/search-stale-text")
            .await
            .unwrap();
        db.put_span(&live).await.unwrap();
        let reader = TraceLakeReader::new(db, store, BASE_PATH);
        let found = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    text_query: Some("stale-word".to_string()),
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("stale text candidates are safe to evaluate exactly");
        assert!(found.is_empty());
    }

    #[tokio::test]
    async fn filters_and_projection_use_the_hydrated_trace() {
        let mut early = make_span("trace-split", "early", 1);
        early.attributes = json!({ "user_id": "u2" });
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        compact_spans(&store, std::slice::from_ref(&early)).await;
        let mut late = make_span("trace-split", "late", 2);
        late.attributes = json!({ "user_id": "u1" });
        compact_spans(&store, std::slice::from_ref(&late)).await;
        let reader = TraceLakeReader::new(
            TraceLakeDb::open_in_memory("/search-hydrated-filter")
                .await
                .unwrap(),
            store,
            BASE_PATH,
        );

        let all_u1 = path_filter(
            FilterScope::All,
            "attributes.user_id",
            PathOperator::Eq,
            json!("u1"),
        );
        assert!(
            reader
                .search_traces("tenantid-1", "default", &all_u1)
                .await
                .unwrap()
                .is_empty()
        );
        let found = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    filter: Some(
                        path_filter(
                            FilterScope::Any,
                            "attributes.user_id",
                            PathOperator::Eq,
                            json!("u1"),
                        )
                        .filter
                        .unwrap(),
                    ),
                    include_paths: vec!["attributes.user_id".to_string()],
                    ..TraceSearch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].span_count, 2);
        assert_eq!(
            found[0].paths.get("attributes.user_id"),
            Some(&vec![json!("u2"), json!("u1")])
        );
    }

    #[tokio::test]
    async fn composite_and_candidates_can_match_different_spans() {
        let spans = path_trace_spans();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        compact_spans(&store, &spans).await;
        let reader = TraceLakeReader::new(
            TraceLakeDb::open_in_memory("/search-cross-span-and")
                .await
                .unwrap(),
            store,
            BASE_PATH,
        );
        let filter = PathFilter::And(vec![
            PathFilter::Predicate(PathPredicate {
                scope: FilterScope::Any,
                path: "attributes.user_id".to_string(),
                op: PathOperator::Eq,
                value: Some(json!("u1")),
            }),
            PathFilter::Predicate(PathPredicate {
                scope: FilterScope::Any,
                path: "attributes.tool".to_string(),
                op: PathOperator::Eq,
                value: Some(json!("search")),
            }),
        ]);
        let found = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    filter: Some(filter),
                    ..TraceSearch::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].trace_id, "trace-one");
    }

    #[tokio::test]
    async fn repeated_text_searches_reuse_the_hot_index() {
        let mut hot = make_span("trace-hot", "span-a", 1);
        hot.output = Some(json!({ "text": "hallucination in the answer" }));
        let reader = reader_with_hot(&[hot]).await;
        let query = TraceSearch {
            text_query: Some("hallucination".to_string()),
            ..TraceSearch::default()
        };

        let first = reader
            .search_traces("tenantid-1", "default", &query)
            .await
            .expect("first search");
        assert_eq!(first.len(), 1);
        assert_eq!(reader.hot_text_index_builds(), 1);

        let second = reader
            .search_traces("tenantid-1", "default", &query)
            .await
            .expect("second search");
        assert_eq!(second, first);
        assert_eq!(
            reader.hot_text_index_builds(),
            1,
            "a repeated search reuses the index"
        );

        let mut fresh = make_span("trace-new", "span-a", 2);
        fresh.output = Some(json!({ "text": "hallucination again" }));
        reader
            .db
            .put_spans(std::slice::from_ref(&fresh))
            .await
            .expect("fresh span writes");

        let third = reader
            .search_traces("tenantid-1", "default", &query)
            .await
            .expect("third search");
        assert_eq!(third.len(), 2);
        assert_eq!(
            reader.hot_text_index_builds(),
            2,
            "a write invalidates the cached index"
        );
    }

    /// The text query selects traces, the structural filters select spans:
    /// a trace is listed when some span matches the structural filters and
    /// some span, not necessarily the same one, matches the text.
    #[tokio::test]
    async fn text_matches_a_trace_through_any_span_and_matched_spans_ignore_it() {
        let mut failed_quietly = make_span("trace-split", "span-failed", 1);
        failed_quietly.status = SpanStatus::Error;
        let mut mentions_refund = make_span("trace-split", "span-text", 2);
        mentions_refund.output = Some(json!({ "text": "refund issued" }));

        let mut failed_refund = make_span("trace-same", "span-a", 3);
        failed_refund.status = SpanStatus::Error;
        failed_refund.output = Some(json!({ "text": "refund failed" }));
        let mut failed_other = make_span("trace-same", "span-b", 4);
        failed_other.status = SpanStatus::Error;

        let mut refund_without_error = make_span("trace-text-only", "span-a", 5);
        refund_without_error.output = Some(json!({ "text": "refund issued" }));
        let mut error_without_refund = make_span("trace-error-only", "span-a", 6);
        error_without_refund.status = SpanStatus::Error;

        let spans = [
            failed_quietly,
            mentions_refund,
            failed_refund,
            failed_other,
            refund_without_error,
            error_without_refund,
        ];
        let query = TraceSearch {
            text_query: Some("refund".to_string()),
            status: Some(SpanStatus::Error),
            ..TraceSearch::default()
        };

        let hot = reader_with_hot(&spans).await;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        compact_spans(&store, &spans).await;
        let compacted = TraceLakeReader::new(
            TraceLakeDb::open_in_memory("/search-text-scope")
                .await
                .expect("db should open"),
            store,
            BASE_PATH,
        );

        for reader in [&hot, &compacted] {
            let mut found: Vec<(String, u64)> = reader
                .search_traces("tenantid-1", "default", &query)
                .await
                .expect("search should succeed")
                .into_iter()
                .map(|summary| (summary.trace_id, summary.matched_spans))
                .collect();
            found.sort();

            assert_eq!(
                found,
                [
                    // Both error spans count, though only one mentions refund.
                    ("trace-same".to_string(), 2),
                    // The error span and the refund span are different spans.
                    ("trace-split".to_string(), 1),
                ]
            );
        }
    }

    #[tokio::test]
    async fn a_write_during_a_text_search_is_seen_by_the_next_one() {
        let mut first = make_span("trace-old", "span-a", 1);
        first.output = Some(json!({ "text": "alpha answer" }));
        let reader = reader_with_hot(&[first]).await;

        // A search in flight has read the write version and scanned the hot
        // store...
        let version = reader.db.write_version();
        let scanned = reader
            .db
            .get_namespace_spans("tenantid-1", "default")
            .await
            .expect("hot scan");

        // ...when a write is acknowledged...
        let mut fresh = make_span("trace-new", "span-a", 2);
        fresh.output = Some(json!({ "text": "reprotokenx appears" }));
        reader
            .db
            .put_spans(std::slice::from_ref(&fresh))
            .await
            .expect("fresh span writes");

        // ...and only then reaches the hot text index, which it builds and
        // caches from its older scan.
        let hits = reader
            .hot_text_hits(
                "tenantid-1",
                "default",
                (&scanned, version),
                "alpha",
                usize::MAX,
            )
            .await
            .expect("hot text search");
        assert_eq!(hits, HashSet::from(["trace-old".to_string()]));

        // That index lacks the new span and must not pass for current.
        let found = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    text_query: Some("reprotokenx".to_string()),
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("text search");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].trace_id, "trace-new");
    }

    #[tokio::test]
    async fn text_search_combines_with_structural_filters() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let mut failed = make_span("trace-failed", "span-a", 1);
        failed.status = SpanStatus::Error;
        failed.output = Some(json!({ "text": "hallucination in the answer" }));
        let mut ok = make_span("trace-ok", "span-a", 2);
        ok.output = Some(json!({ "text": "hallucination in the answer" }));

        compact_spans(&store, &[failed, ok]).await;
        let db = TraceLakeDb::open_in_memory("/search-text-filter")
            .await
            .expect("db should open");
        let reader = TraceLakeReader::new(db, Arc::clone(&store), BASE_PATH);

        let summaries = reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    text_query: Some("hallucination".to_string()),
                    status: Some(SpanStatus::Error),
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("combined search should succeed");

        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].trace_id, "trace-failed");
    }

    #[tokio::test]
    #[ignore = "builds 10 segments over 100K spans; run in release for meaningful numbers"]
    async fn bench_search_latency_across_segments() {
        const TRACE_COUNT: usize = 10_000;
        const SPANS_PER_TRACE: usize = 10;
        const BATCH_COUNT: usize = 10;
        const TRACES_PER_BATCH: usize = TRACE_COUNT / BATCH_COUNT;
        const SECOND: i64 = 1_000_000_000;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        fn bench_span(trace_num: usize, span_num: usize) -> Span {
            // Each batch sits in its own one-second window, so segment stats
            // can prune; spans within a batch are nanoseconds apart.
            let batch = trace_num / TRACES_PER_BATCH;
            let within = ((trace_num % TRACES_PER_BATCH) * SPANS_PER_TRACE + span_num) as i64;
            let mut span = make_span(
                &format!("trace-{trace_num:05}"),
                &format!("span-{span_num:03}"),
                batch as i64 * SECOND + within,
            );
            if trace_num % 9 == 4 && span_num == 0 {
                span.status = SpanStatus::Error;
                span.error = Some("synthetic failure".to_string());
            }
            span.model = Some(
                if trace_num.is_multiple_of(2) {
                    "gpt-4o"
                } else {
                    "claude-3"
                }
                .to_string(),
            );
            span.input = Some(json!({
                "prompt": "The user asks the support agent to explain the refund policy "
                    .repeat(6)
            }));
            span.output = Some(json!({
                "text": "The agent explains that refunds post within five business days "
                    .repeat(6)
            }));
            span
        }

        // Hot phase: 100K spans in SlateDB, no segments yet.
        let spans: Vec<Span> = (0..TRACE_COUNT)
            .flat_map(|trace_num| {
                (0..SPANS_PER_TRACE).map(move |span_num| bench_span(trace_num, span_num))
            })
            .collect();

        let hot_db = TraceLakeDb::open_in_memory("/bench-search-hot")
            .await
            .expect("hot db should open");
        hot_db.put_spans(&spans).await.expect("spans should write");
        let hot_reader = TraceLakeReader::new(hot_db, Arc::clone(&store), BASE_PATH);

        let hot_started = std::time::Instant::now();
        let hot_summaries = hot_reader
            .search_traces(
                "tenantid-1",
                "default",
                &TraceSearch {
                    status: Some(SpanStatus::Error),
                    limit: 100,
                    ..TraceSearch::default()
                },
            )
            .await
            .expect("hot search should succeed");
        let hot_elapsed = hot_started.elapsed();
        assert_eq!(hot_summaries.len(), 100);

        // Cold phase: compact in batches, each in its own time window.
        for batch in 0..BATCH_COUNT {
            let batch_spans: Vec<Span> = ((batch * TRACES_PER_BATCH)
                ..((batch + 1) * TRACES_PER_BATCH))
                .flat_map(|trace_num| {
                    (0..SPANS_PER_TRACE).map(move |span_num| bench_span(trace_num, span_num))
                })
                .collect();
            compact_spans(&store, &batch_spans).await;
        }

        let cold_db = TraceLakeDb::open_in_memory("/bench-search-cold")
            .await
            .expect("cold db should open");
        let cold_reader = TraceLakeReader::new(cold_db, Arc::clone(&store), BASE_PATH);

        let full_scan = TraceSearch {
            status: Some(SpanStatus::Error),
            limit: 100,
            ..TraceSearch::default()
        };
        let full_started = std::time::Instant::now();
        let full_summaries = cold_reader
            .search_traces("tenantid-1", "default", &full_scan)
            .await
            .expect("full scan should succeed");
        let full_elapsed = full_started.elapsed();
        assert_eq!(full_summaries.len(), 100);

        // Window over exactly one batch: the other nine segments are
        // pruned by stats and never read.
        let base = Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 0).unwrap();
        let pruned = TraceSearch {
            time_start: Some(base + chrono::Duration::seconds(1)),
            time_end: Some(base + chrono::Duration::seconds(1) + chrono::Duration::milliseconds(1)),
            status: Some(SpanStatus::Error),
            limit: 100,
            ..TraceSearch::default()
        };
        let pruned_started = std::time::Instant::now();
        let pruned_summaries = cold_reader
            .search_traces("tenantid-1", "default", &pruned)
            .await
            .expect("pruned search should succeed");
        let pruned_elapsed = pruned_started.elapsed();
        assert!(!pruned_summaries.is_empty());

        println!(
            "search bench: {TRACE_COUNT} traces x {SPANS_PER_TRACE} spans over \
             {BATCH_COUNT} segments (disjoint 1s windows), in-memory object store"
        );
        println!(
            "hot_error_scan={hot_elapsed:?} cold_full_scan={full_elapsed:?} \
             cold_stats_pruned_1_segment={pruned_elapsed:?}"
        );
    }
}
