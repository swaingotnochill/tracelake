//! Segment summary tables and the namespace's trace-to-layers index.
//!
//! A segment's summary table is read from its `.summary` file, or, for a
//! segment written before summaries existed, built once from its trace pack.
//! Either way it is cached process-wide by file path and checksum.
//!
//! The layer index maps every compacted trace id to the segments (and trace
//! ordinals) that hold a part of it. It is built once per manifest: when
//! segments are only appended it is extended, otherwise rebuilt. A search
//! uses it to find the traces that live in more than one segment, which are
//! always rebuilt from all their parts, pruned segments included, so pruning
//! can never drop or misreport such a trace.

use slatedb::object_store::path::Path;
use std::collections::HashMap;
use std::sync::Arc;
use tracelake_core::{SegmentEntry, SegmentFileKind, SummaryTable};

use super::cache::Bits;
use crate::trace_fetch::{QueryError, TraceLakeReader};

/// Object path and checksum of a file; a rewritten file gets a new key.
pub type FileKey = (String, u32);

/// A segment's summary table.
pub struct SegmentTable {
    /// The table.
    pub table: SummaryTable,
    /// Whether span ordinals equal the segment's path-index document ids.
    /// True for tables read from a summary file; a table built from an old
    /// pack lists traces in pack order, which need not match.
    pub aligned: bool,
}

/// Where each compacted trace of a namespace lives.
#[derive(Clone, Default)]
pub struct LayerIndex {
    /// The table key of every segment, in manifest order.
    keys: Vec<FileKey>,
    /// Every trace id to its (segment position, trace ordinal) parts,
    /// oldest segment first.
    locations: HashMap<Box<str>, Vec<(u32, u32)>>,
    /// Per segment, the trace ordinals whose trace has parts elsewhere too.
    multi: Vec<Bits>,
    /// Trace ids with parts in more than one segment.
    multi_ids: Vec<Box<str>>,
}

impl LayerIndex {
    /// The parts of a trace, oldest first; empty when no segment holds it.
    pub fn locations(&self, trace_id: &str) -> &[(u32, u32)] {
        self.locations.get(trace_id).map_or(&[], Vec::as_slice)
    }

    /// Whether trace `trace` of segment `segment` has parts in other segments.
    pub fn is_multi(&self, segment: usize, trace: u32) -> bool {
        self.multi
            .get(segment)
            .is_some_and(|bits| bits.get(trace as usize))
    }

    /// Trace ids that live in more than one segment.
    pub fn multi_segment_traces(&self) -> impl Iterator<Item = &str> {
        self.multi_ids.iter().map(AsRef::as_ref)
    }

    /// Approximate heap bytes held.
    pub fn heap_bytes(&self) -> usize {
        let entry = std::mem::size_of::<(Box<str>, Vec<(u32, u32)>)>() + 16;
        let locations: usize = self
            .locations
            .iter()
            .map(|(id, parts)| entry + id.len() + parts.len() * 8)
            .sum();
        let multi: usize = self.multi.iter().map(Bits::heap_bytes).sum();
        let ids: usize = self.multi_ids.iter().map(|id| id.len() + 16).sum();
        locations + multi + ids
    }

    /// Lists the trace ids with parts in several segments, after segments
    /// were added.
    fn collect_multi(&mut self) {
        self.multi_ids = self
            .locations
            .iter()
            .filter(|(_, parts)| parts.len() > 1)
            .map(|(trace_id, _)| trace_id.clone())
            .collect();
    }

    /// Adds the next segment's traces.
    fn push_segment(&mut self, key: FileKey, table: &SummaryTable) {
        let segment = u32::try_from(self.keys.len()).unwrap_or(u32::MAX);
        self.keys.push(key);
        self.multi.push(Bits::new(table.trace_count()));
        for trace in 0..table.trace_count() {
            let ordinal = u32::try_from(trace).unwrap_or(u32::MAX);
            let trace_id = table.traces.trace_id.get(trace);
            let parts = self.locations.entry(trace_id.into()).or_default();
            parts.push((segment, ordinal));
            if parts.len() > 1 {
                let marks: Vec<(u32, u32)> = parts.clone();
                for (part_segment, part_trace) in marks {
                    if let Some(bits) = self.multi.get_mut(part_segment as usize) {
                        bits.set(part_trace as usize);
                    }
                }
            }
        }
    }
}

/// The key a segment's table is cached under: its summary file, or its pack
/// for a segment without one.
pub fn table_key(entry: &SegmentEntry) -> Result<FileKey, QueryError> {
    let file = entry
        .files
        .iter()
        .find(|file| file.kind == SegmentFileKind::Summary)
        .or_else(|| {
            entry
                .files
                .iter()
                .find(|file| file.kind == SegmentFileKind::TracePack)
        })
        .ok_or(QueryError::MissingSegmentFile {
            segment_id: entry.segment_id.clone(),
            kind: SegmentFileKind::TracePack.extension(),
        })?;
    Ok((file.path.clone(), file.crc32))
}

impl TraceLakeReader {
    /// A segment's summary table, from the cache or loaded into it.
    pub(crate) async fn segment_table(
        &self,
        entry: &SegmentEntry,
    ) -> Result<Arc<SegmentTable>, QueryError> {
        let key = table_key(entry)?;
        if let Some(table) = self.search.tables.get(&key) {
            return Ok(table);
        }
        let summary = entry
            .files
            .iter()
            .find(|file| file.kind == SegmentFileKind::Summary);
        let table = match summary {
            Some(file) => {
                let bytes = self.fetch_object(&file.path).await?;
                let table = tokio::task::spawn_blocking(move || SummaryTable::decode(&bytes))
                    .await
                    .map_err(|error| QueryError::InvalidQuery {
                        reason: format!("summary decode task failed: {error}"),
                    })??;
                SegmentTable {
                    table,
                    aligned: true,
                }
            }
            None => self.table_from_pack(entry).await?,
        };
        let bytes = table.table.heap_bytes();
        let table = Arc::new(table);
        self.search.tables.insert(key, Arc::clone(&table), bytes);
        Ok(table)
    }

    /// Builds a summary table from a whole trace pack, for a segment written
    /// before summary files existed. Runs once per segment and process, until
    /// the server's background pass stores the segment's summary.
    async fn table_from_pack(&self, entry: &SegmentEntry) -> Result<SegmentTable, QueryError> {
        let summary = tracelake_compact::build_summary_from_pack(&self.store, entry).await?;
        Ok(SegmentTable {
            table: summary.table,
            aligned: summary.aligned,
        })
    }

    /// Reads a whole object.
    pub(crate) async fn fetch_object(
        &self,
        path: &str,
    ) -> Result<slatedb::bytes::Bytes, QueryError> {
        Ok(self.store.get(&Path::from(path)).await?.bytes().await?)
    }

    /// Loads several segments' tables concurrently, in the given order.
    async fn load_tables(
        &self,
        entries: &[&SegmentEntry],
    ) -> Result<Vec<Arc<SegmentTable>>, QueryError> {
        let mut tasks = tokio::task::JoinSet::new();
        for (position, entry) in entries.iter().enumerate() {
            let (reader, entry) = (self.clone(), (*entry).clone());
            tasks.spawn(async move {
                Ok::<_, QueryError>((position, reader.segment_table(&entry).await?))
            });
        }
        let mut tables: Vec<Option<Arc<SegmentTable>>> = entries.iter().map(|_| None).collect();
        while let Some(joined) = tasks.join_next().await {
            let (position, table) = joined.map_err(|error| QueryError::InvalidQuery {
                reason: format!("table load task failed: {error}"),
            })??;
            if let Some(slot) = tables.get_mut(position) {
                *slot = Some(table);
            }
        }
        Ok(tables.into_iter().flatten().collect())
    }

    /// The layer index for a namespace's current segments.
    pub(crate) async fn layer_index(
        &self,
        tenant_id: &str,
        namespace: &str,
        segments: &[SegmentEntry],
    ) -> Result<Arc<LayerIndex>, QueryError> {
        let keys: Vec<FileKey> = segments.iter().map(table_key).collect::<Result<_, _>>()?;
        let name = (tenant_id.to_string(), namespace.to_string());
        let cached = self.search.layers(&name);
        if let Some(cached) = &cached
            && cached.keys == keys
        {
            return Ok(Arc::clone(cached));
        }
        let mut index = match cached {
            Some(cached) if keys.starts_with(&cached.keys) => (*cached).clone(),
            _ => LayerIndex::default(),
        };
        let missing: Vec<&SegmentEntry> = segments.iter().skip(index.keys.len()).collect();
        let tables = self.load_tables(&missing).await?;
        for (key, table) in keys.iter().skip(index.keys.len()).zip(tables) {
            index.push_segment(key.clone(), &table.table);
        }
        index.collect_multi();
        let index = Arc::new(index);
        self.search.store_layers(name, Arc::clone(&index));
        Ok(index)
    }
}
