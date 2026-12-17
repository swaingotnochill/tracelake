//! One search, from request to page.
//!
//! 1. Read the namespace: hot traces first, then the manifest (compaction
//!    publishes a segment before it deletes the hot copies, so this order
//!    sees every span at least once), tombstones, and the layer index.
//! 2. Prune: a segment whose manifest statistics rule out the filters is
//!    not read at all.
//! 3. Scan the summary table of every other segment. A trace that lives in
//!    this segment only is decided from its rows here.
//! 4. Scan hot traces that no segment holds.
//! 5. Rebuild every trace that lives in several layers (segments, or
//!    segments and the hot store) from all its parts, pruned segments
//!    included, and decide it on the merged values.
//! 6. Order the matches, count them, and cut the page after the cursor.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracelake_compact::{read_manifest, read_path_schema};
use tracelake_core::{
    NamespaceSchema, SegmentEntry, SegmentManifest, SegmentStats, SummaryTable, set_may_contain_any,
};

use super::cache::{Bits, NamespaceKey};
use super::cursor::{decode_cursor, encode_cursor, fingerprint};
use super::custom::{self, PredicateKind};
use super::filter::Criteria;
use super::hot::HotTables;
use super::hot_values::TraceValues;
use super::layers::{LayerIndex, SegmentTable};
use super::order::{SortKey, SortValue, page_after};
use super::request::{SearchFilters, SearchPlan, SearchRequest};
use super::response::{SearchResponse, TOTAL_CAP};
use super::text::{HotTextHits, HotTextLock};
use crate::path_filter::PathFilter;
use crate::trace_fetch::{QueryError, TraceLakeReader};

/// Where a matching trace's summary lives.
pub(crate) enum Source {
    Segment(Arc<SegmentTable>),
    Table(Arc<SummaryTable>),
}

impl Source {
    fn table(&self) -> &SummaryTable {
        match self {
            Source::Segment(segment) => &segment.table,
            Source::Table(table) => table,
        }
    }
}

/// A matching trace: its source table, ordinal in it, and sort value.
struct Candidate {
    source: u32,
    trace: u32,
    value: Option<SortValue>,
}

/// Matches collected so far.
#[derive(Default)]
pub(crate) struct Found {
    sources: Vec<Source>,
    candidates: Vec<Candidate>,
}

impl Found {
    /// Registers a table that matching traces point into.
    pub(crate) fn add_source(&mut self, source: Source) -> u32 {
        self.sources.push(source);
        u32::try_from(self.sources.len() - 1).unwrap_or(u32::MAX)
    }

    /// Records a matching trace.
    pub(crate) fn push(&mut self, source: u32, trace: u32, value: Option<SortValue>) {
        self.candidates.push(Candidate {
            source,
            trace,
            value,
        });
    }
}

/// What one search sees of its namespace.
pub(crate) struct View {
    pub hot: Arc<HotTables>,
    pub segments: Vec<SegmentEntry>,
    pub deleted: HashSet<String>,
    pub layers: Arc<LayerIndex>,
    /// Segment parts of traces the hot store also holds.
    pub hot_parts: HashSet<(u32, u32)>,
    pub schema: Option<NamespaceSchema>,
}

impl View {
    /// Whether a segment's trace must be decided from all its layers.
    pub(crate) fn is_layered(&self, segment: usize, trace: u32) -> bool {
        self.layers.is_multi(segment, trace)
            || self
                .hot_parts
                .contains(&(u32::try_from(segment).unwrap_or(u32::MAX), trace))
    }

    /// Whether a trace is deleted.
    pub(crate) fn is_deleted(&self, trace_id: &str) -> bool {
        !self.deleted.is_empty() && self.deleted.contains(trace_id)
    }
}

/// What one attempt of a search took from the hot store and, after it, from
/// the manifest.
struct Taken {
    /// The hot text index, locked before the hot store was read; for a
    /// text search.
    text_lock: Option<HotTextLock>,
    hot: Arc<HotTables>,
    manifest: Option<SegmentManifest>,
}

/// The parts of a search every scan reads.
pub(crate) struct Query<'a> {
    pub criteria: Criteria,
    pub text: Option<&'a str>,
    pub filter: Option<&'a PathFilter>,
    /// How each predicate of `filter` is answered, depth first.
    pub kinds: Vec<PredicateKind>,
}

/// Work one search shares between its scans: text matches and custom-filter
/// span sets per segment position, and the hot text matches.
pub(crate) struct ScanState {
    pub namespace: NamespaceKey,
    text: HashMap<usize, Arc<Bits>>,
    filter: HashMap<usize, Arc<Vec<Option<Bits>>>>,
    pub hot_text: Option<HotTextHits>,
    hot_values: Option<Arc<HotPredicateValues>>,
}

/// Per predicate (`None` for predicates not answered per span), every hot
/// trace's values of the predicate's path.
pub(crate) type HotPredicateValues = Vec<Option<HashMap<String, TraceValues>>>;

impl TraceLakeReader {
    /// Runs one search and returns one page. See `docs/api.md`. A search
    /// that compaction overtakes starts over, as
    /// [`Self::read_beside_compaction`] describes.
    pub async fn search_page(&self, request: SearchRequest) -> Result<SearchResponse, QueryError> {
        let plan = request.into_plan()?;
        let fingerprint = fingerprint(&plan.filters, &plan.sort)?;
        let after = plan
            .cursor
            .as_deref()
            .map(|text| decode_cursor(text, fingerprint))
            .transpose()?;
        let namespace = (plan.tenant_id.clone(), plan.namespace.clone());
        let (plan, namespace, after) = (&plan, &namespace, after.as_ref());
        self.read_beside_compaction(
            || async move {
                // A text search locks the hot text index before reading the
                // hot store, so the index it searches is at exactly the
                // version it reads.
                let text_lock = match plan.filters.text_query {
                    Some(_) => Some(self.lock_hot_text(namespace).await?),
                    None => None,
                };
                let hot = self.hot_tables(&plan.tenant_id, &plan.namespace).await?;
                let manifest = read_manifest(
                    &self.store,
                    &self.base_path,
                    &plan.tenant_id,
                    &plan.namespace,
                )
                .await?;
                Ok(Taken {
                    text_lock,
                    hot,
                    manifest,
                })
            },
            |taken| async move {
                self.search_page_taken(plan, fingerprint, after, taken)
                    .await
            },
        )
        .await
    }

    /// Answers a search from the hot tables and the manifest one attempt
    /// took.
    async fn search_page_taken(
        &self,
        plan: &SearchPlan,
        fingerprint: u64,
        after: Option<&SortKey>,
        taken: Taken,
    ) -> Result<SearchResponse, QueryError> {
        let Taken {
            text_lock,
            hot,
            manifest,
        } = taken;
        let namespace = (plan.tenant_id.clone(), plan.namespace.clone());
        let hot_text = match (text_lock, plan.filters.text_query.as_deref()) {
            (Some(lock), Some(text_query)) => Some(
                self.search_hot_text(&namespace, lock, &hot, text_query)
                    .await?,
            ),
            _ => None,
        };
        let view = self.namespace_view(plan, hot, manifest).await?;
        self.refresh_hot_text(&namespace, &view.hot);
        let filter = plan.filters.filter.as_ref();
        let query = Query {
            criteria: Criteria::new(&plan.filters, &plan.sort),
            text: plan.filters.text_query.as_deref(),
            filter,
            kinds: filter
                .map(|filter| custom::classify(filter, view.schema.as_ref()))
                .unwrap_or_default(),
        };
        let pruned: Vec<bool> = view
            .segments
            .iter()
            .map(|entry| !segment_may_match(&entry.stats, &plan.filters))
            .collect();
        let mut found = Found::default();
        let mut state = ScanState {
            namespace: (plan.tenant_id.clone(), plan.namespace.clone()),
            text: HashMap::new(),
            filter: HashMap::new(),
            hot_text,
            hot_values: None,
        };
        self.scan_segments(&view, &pruned, &query, &mut found, &mut state)
            .await?;
        self.scan_hot(&view, &query, &mut found, &mut state).await?;
        self.scan_merged(&view, &query, &mut found, &mut state)
            .await?;
        let counts = Counts::new(&view, &pruned);
        Ok(finish(found, plan, fingerprint, after, counts))
    }

    /// Builds a namespace's search structures (hot tables, layer index,
    /// layered traces) and starts its hot text index, ahead of its first
    /// search.
    pub async fn warm_namespace(&self, tenant_id: &str, namespace: &str) -> Result<(), QueryError> {
        let body =
            serde_json::json!({ "tenant_id": tenant_id, "namespace": namespace, "limit": 1 });
        let request: SearchRequest =
            serde_json::from_value(body).map_err(|error| QueryError::InvalidQuery {
                reason: format!("warm-up request: {error}"),
            })?;
        self.search_page(request).await.map(|_| ())
    }

    /// Waits until the hot store has loaded, then warms every namespace that
    /// has hot data. Run in the background after a start.
    pub async fn warm_hot_namespaces(&self) -> Result<(), QueryError> {
        self.db.hot_loaded().await?;
        for (tenant_id, namespace) in self.db.hot_namespaces().await? {
            self.warm_namespace(&tenant_id, &namespace).await?;
        }
        Ok(())
    }

    /// Builds the view of a search from the hot store (`hot`) and the
    /// manifest read after it: tombstones, layer index, and (for a custom
    /// filter) the path schema.
    async fn namespace_view(
        &self,
        plan: &SearchPlan,
        hot: Arc<HotTables>,
        manifest: Option<SegmentManifest>,
    ) -> Result<View, QueryError> {
        let (tenant_id, namespace) = (plan.tenant_id.as_str(), plan.namespace.as_str());
        let mut deleted: HashSet<String> = hot.tombstones.iter().cloned().collect();
        let segments = match manifest {
            Some(manifest) => {
                deleted.extend(manifest.deleted.into_iter().map(|tombstone| tombstone.id));
                manifest.segments
            }
            None => Vec::new(),
        };
        let layers = self.layer_index(tenant_id, namespace, &segments).await?;
        let hot_parts = hot
            .traces
            .iter()
            .flat_map(|entry| layers.locations(&entry.trace.trace_id).iter().copied())
            .collect();
        let schema = match plan.filters.filter {
            Some(_) => {
                read_path_schema(&self.store, &self.base_path, tenant_id, namespace, "spans")
                    .await?
            }
            None => None,
        };
        Ok(View {
            hot,
            segments,
            deleted,
            layers,
            hot_parts,
            schema,
        })
    }
}

impl ScanState {
    /// The span ordinals of a segment that match the text, computed once per
    /// search.
    pub(crate) async fn segment_text(
        &mut self,
        reader: &TraceLakeReader,
        position: usize,
        entry: &SegmentEntry,
        table: &SummaryTable,
        text_query: &str,
    ) -> Result<Arc<Bits>, QueryError> {
        if let Some(bits) = self.text.get(&position) {
            return Ok(Arc::clone(bits));
        }
        let bits = Arc::new(reader.segment_text_spans(entry, table, text_query).await?);
        self.text.insert(position, Arc::clone(&bits));
        Ok(bits)
    }

    /// Per predicate, the span ordinals of a segment that satisfy it,
    /// computed once per search.
    pub(crate) async fn segment_filter(
        &mut self,
        reader: &TraceLakeReader,
        position: usize,
        entry: &SegmentEntry,
        table: &Arc<SegmentTable>,
        kinds: &[PredicateKind],
    ) -> Result<Arc<Vec<Option<Bits>>>, QueryError> {
        if let Some(bits) = self.filter.get(&position) {
            return Ok(Arc::clone(bits));
        }
        let bits = Arc::new(reader.filter_bits(entry, table, kinds).await?);
        self.filter.insert(position, Arc::clone(&bits));
        Ok(bits)
    }

    /// Every hot trace's values for each span predicate, computed once per
    /// search from the cache of decoded hot values.
    pub(crate) async fn hot_values(
        &mut self,
        reader: &TraceLakeReader,
        hot: &Arc<HotTables>,
        kinds: &[PredicateKind],
    ) -> Result<Arc<HotPredicateValues>, QueryError> {
        if let Some(values) = &self.hot_values {
            return Ok(Arc::clone(values));
        }
        let (caches, namespace) = (Arc::clone(&reader.search), self.namespace.clone());
        let (hot, kinds) = (Arc::clone(hot), kinds.to_vec());
        let values = tokio::task::spawn_blocking(move || {
            kinds
                .iter()
                .map(|kind| match kind {
                    PredicateKind::Span(predicate) => caches
                        .hot_values
                        .path_values(&namespace, &predicate.path, &hot)
                        .map(Some),
                    _ => Ok(None),
                })
                .collect::<Result<HotPredicateValues, QueryError>>()
        })
        .await
        .map_err(super::text::blocking_failed)??;
        let values = Arc::new(values);
        self.hot_values = Some(Arc::clone(&values));
        Ok(values)
    }

    /// Whether a segment's custom-filter span sets are computed.
    pub(crate) fn has_filter(&self, position: usize) -> bool {
        self.filter.contains_key(&position)
    }

    /// Stores a segment's custom-filter span sets.
    pub(crate) fn store_filter(&mut self, position: usize, bits: Vec<Option<Bits>>) {
        self.filter.insert(position, Arc::new(bits));
    }
}

/// Whether a segment's manifest statistics leave any possibility that a
/// trace living only in it matches. Unknown statistics never prune.
pub(crate) fn segment_may_match(stats: &SegmentStats, filters: &SearchFilters) -> bool {
    fn set_ok(set: Option<&[String]>, wanted: &[String]) -> bool {
        let wanted: Vec<&str> = wanted.iter().map(String::as_str).collect();
        wanted.is_empty() || set_may_contain_any(set, &wanted)
    }
    time_may_match(stats, filters)
        && set_ok(stats.statuses.as_deref(), &filters.statuses)
        && set_ok(stats.models.as_deref(), &filters.models)
        && set_ok(stats.span_types.as_deref(), &filters.span_types)
        && set_ok(stats.tags.as_deref(), &filters.tags)
        && filters
            .scores
            .iter()
            .all(|score| set_may_contain_any(stats.score_names.as_deref(), &[score.name.as_str()]))
        && filters
            .filter
            .as_ref()
            .is_none_or(|filter| filter.may_match_segment(stats))
}

/// The trace start range of a segment's single-layer traces against the
/// time filter; the span start range when the trace range is unknown.
fn time_may_match(stats: &SegmentStats, filters: &SearchFilters) -> bool {
    let (min, max) = match (stats.trace_start_min, stats.trace_start_max) {
        (Some(min), Some(max)) => (Some(min), Some(max)),
        _ => (stats.start_time_min, stats.start_time_max),
    };
    let after_end = matches!((min, filters.time_end), (Some(min), Some(end)) if min > end);
    let before_start = matches!((max, filters.time_start), (Some(max), Some(start)) if max < start);
    !(after_end || before_start)
}

/// Segment and hot counts for the response.
struct Counts {
    segments_total: usize,
    segments_pruned: usize,
    hot_traces: usize,
}

impl Counts {
    fn new(view: &View, pruned: &[bool]) -> Self {
        Self {
            segments_total: view.segments.len(),
            segments_pruned: pruned.iter().filter(|pruned| **pruned).count(),
            hot_traces: view
                .hot
                .traces
                .iter()
                .filter(|entry| !view.is_deleted(&entry.trace.trace_id))
                .count(),
        }
    }
}

/// Pairs every candidate with its trace id.
fn with_trace_ids(candidates: Vec<Candidate>, sources: &[Source]) -> Vec<(Candidate, &str)> {
    candidates
        .into_iter()
        .map(|candidate| {
            let id = sources.get(candidate.source as usize).map_or("", |source| {
                source.table().traces.trace_id.get(candidate.trace as usize)
            });
            (candidate, id)
        })
        .collect()
}

/// Orders the matches, counts them, and builds the page after the cursor.
fn finish(
    found: Found,
    plan: &SearchPlan,
    fingerprint: u64,
    after: Option<&SortKey>,
    counts: Counts,
) -> SearchResponse {
    let Found {
        sources,
        candidates,
    } = found;
    let total = candidates.len();
    let (page, remaining) = page_after(
        with_trace_ids(candidates, &sources),
        |(candidate, id)| (candidate.value.as_ref(), id),
        plan.sort.order,
        after,
        plan.limit,
    );
    let next_cursor = page
        .last()
        .filter(|_| remaining > page.len())
        .map(|(last, id)| {
            encode_cursor(
                fingerprint,
                &SortKey {
                    value: last.value,
                    trace_id: (*id).to_string(),
                },
            )
        });
    let traces = page
        .iter()
        .filter_map(|(candidate, _)| {
            let source = sources.get(candidate.source as usize)?;
            Some(source.table().trace_row(candidate.trace).into())
        })
        .collect();
    SearchResponse {
        traces,
        next_cursor,
        total: total.min(TOTAL_CAP),
        total_capped: total > TOTAL_CAP,
        segments_total: counts.segments_total,
        segments_pruned: counts.segments_pruned,
        segments_examined: counts.segments_total - counts.segments_pruned,
        hot_traces: counts.hot_traces,
    }
}
