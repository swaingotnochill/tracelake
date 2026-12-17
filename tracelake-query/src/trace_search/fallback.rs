//! Span sets for custom-filter predicates, and the decoded-spans fallback.
//!
//! A span predicate is answered for every span of a segment at once: from
//! the segment's path index when it can answer exactly, otherwise from the
//! path's values decoded once from the pack ([`super::columns`]). A trace
//! whose filter still needs its spans (a declared rollup) has them decoded
//! without payloads and the whole filter evaluated on them.

use slatedb::object_store::path::Path;
use std::collections::HashMap;
use std::sync::Arc;
use tracelake_core::{
    PathDirectory, PathEntry, PathIndex, SegmentEntry, SegmentFile, SegmentFileKind, Span,
    decode_trace_pack,
};

use super::cache::Bits;
use super::custom::{self, PredicateKind, SpanWithoutPayload};
use super::engine::{Found, Query, View};
use super::layers::{FileKey, SegmentTable};
use crate::merge::merge_spans;
use crate::path_filter::{PathOperator, PathPredicate};
use crate::trace_fetch::{QueryError, TraceLakeReader};

/// Above this many traces to decode from one segment, the whole pack is
/// fetched once instead of one range read per trace.
const WHOLE_PACK_MIN_TRACES: usize = 16;

impl TraceLakeReader {
    /// Per predicate, the span ordinals of a segment that satisfy it; `None`
    /// for predicates that are not answered per span.
    pub(crate) async fn filter_bits(
        &self,
        entry: &SegmentEntry,
        table: &Arc<SegmentTable>,
        kinds: &[PredicateKind],
    ) -> Result<Vec<Option<Bits>>, QueryError> {
        let directory = match table.aligned {
            true => self.path_directory(entry).await?,
            false => None,
        };
        let directory =
            directory.filter(|directory| directory.doc_count as usize == table.table.span_count());
        let mut bits = Vec::with_capacity(kinds.len());
        for kind in kinds {
            let PredicateKind::Span(predicate) = kind else {
                bits.push(None);
                continue;
            };
            let indexed = match &directory {
                Some(directory) => self.indexed_spans(entry, directory, predicate).await?,
                None => None,
            };
            let spans = match indexed {
                Some(spans) => spans,
                None => self
                    .segment_path_values(entry, table, &predicate.path)
                    .await?
                    .matching(predicate, table.table.span_count()),
            };
            bits.push(Some(spans));
        }
        Ok(bits)
    }

    /// A predicate's span set from the path index, or `None` when the index
    /// cannot answer it exactly.
    async fn indexed_spans(
        &self,
        entry: &SegmentEntry,
        directory: &PathDirectory,
        predicate: &PathPredicate,
    ) -> Result<Option<Bits>, QueryError> {
        let span_count = directory.doc_count as usize;
        // Leaves recorded under longer paths mean some spans hold an object
        // or an array of objects here, which the path's own entry does not
        // list; presence-based answers then need the values.
        let nested = directory.entries.iter().any(|entry| {
            entry
                .path
                .strip_prefix(predicate.path.as_str())
                .is_some_and(|rest| rest.starts_with('.') || rest.starts_with('['))
        });
        match self.path_entry(entry, directory, &predicate.path).await? {
            Some(_) if !custom::index_can_answer(predicate) => Ok(None),
            Some(_)
                if nested && matches!(predicate.op, PathOperator::Exists | PathOperator::Ne) =>
            {
                Ok(None)
            }
            Some(path_entry) => Ok(custom::entry_spans(predicate, &path_entry, span_count)),
            // A path the index did not record is on no span, unless the
            // index was cut short or the path holds objects.
            None => Ok((!directory.truncated && !nested).then(|| Bits::new(span_count))),
        }
    }

    /// A segment's path directory, cached; `None` for a segment without one.
    async fn path_directory(
        &self,
        entry: &SegmentEntry,
    ) -> Result<Option<Arc<PathDirectory>>, QueryError> {
        let Some(file) = segment_file(entry, SegmentFileKind::PathDirectory) else {
            return Ok(None);
        };
        let key: FileKey = (file.path.clone(), file.crc32);
        if let Some(directory) = self.search.directories.get(&key) {
            return Ok(Some(directory));
        }
        let directory = PathDirectory::decode(&self.fetch_object(&file.path).await?)?;
        let bytes = directory
            .entries
            .iter()
            .map(|entry| entry.path.len() + std::mem::size_of_val(entry))
            .sum::<usize>()
            .max(1);
        let directory = Arc::new(directory);
        self.search
            .directories
            .insert(key, Arc::clone(&directory), bytes);
        Ok(Some(directory))
    }

    /// One decoded path entry of a segment, cached; `None` when the
    /// directory does not list the path.
    async fn path_entry(
        &self,
        entry: &SegmentEntry,
        directory: &PathDirectory,
        path: &str,
    ) -> Result<Option<Arc<PathEntry>>, QueryError> {
        let (Some(chunk), Some(file)) = (
            directory.entry(path),
            segment_file(entry, SegmentFileKind::Paths),
        ) else {
            return Ok(None);
        };
        let key = ((file.path.clone(), file.crc32), path.to_string());
        if let Some(cached) = self.search.path_entries.get(&key) {
            return Ok(Some(cached));
        }
        let range = chunk.offset..chunk.offset + u64::from(chunk.len);
        let bytes = self
            .store
            .get_range(&Path::from(file.path.as_str()), range)
            .await?;
        let decoded = Arc::new(PathIndex::decode_entry(&bytes, directory.doc_count)?);
        self.search
            .path_entries
            .insert(key, Arc::clone(&decoded), bytes.len().max(1));
        Ok(Some(decoded))
    }

    /// Decides the single-layer traces of one segment whose custom filter
    /// needs their spans, by decoding them without payloads.
    pub(crate) async fn decide_undecided(
        &self,
        view: &View,
        entry: &SegmentEntry,
        table: &SegmentTable,
        (source, undecided): (u32, Vec<u32>),
        query: &Query<'_>,
        found: &mut Found,
    ) -> Result<(), QueryError> {
        let Some(filter) = query.filter.filter(|_| !undecided.is_empty()) else {
            return Ok(());
        };
        let summary = &table.table;
        let ids: Vec<&str> = undecided
            .iter()
            .map(|trace| summary.traces.trace_id.get(*trace as usize))
            .collect();
        let decoded = self.decode_without_payload(entry, &ids).await?;
        let criteria = query.criteria.for_table(summary);
        for trace in undecided {
            let trace_id = summary.traces.trace_id.get(trace as usize);
            let spans = merge_spans(&[decoded.get(trace_id).cloned().unwrap_or_default()]);
            let refs: Vec<&Span> = spans.iter().collect();
            if filter.matches_trace_spans_with_schema(&refs, view.schema.as_ref()) {
                found.push(source, trace, criteria.sort_value(summary, trace));
            }
        }
        Ok(())
    }

    /// Decodes the spans of some traces of a segment without payloads.
    pub(crate) async fn decode_without_payload(
        &self,
        entry: &SegmentEntry,
        trace_ids: &[&str],
    ) -> Result<HashMap<String, Vec<Span>>, QueryError> {
        let pack = segment_file(entry, SegmentFileKind::TracePack).ok_or(
            QueryError::MissingSegmentFile {
                segment_id: entry.segment_id.clone(),
                kind: SegmentFileKind::TracePack.extension(),
            },
        )?;
        let mut decoded = HashMap::new();
        if trace_ids.len() >= WHOLE_PACK_MIN_TRACES {
            let bytes = self.fetch_object(&pack.path).await?;
            let pack = decode_trace_pack(&bytes)?;
            for trace_id in trace_ids {
                let spans: Vec<SpanWithoutPayload> =
                    pack.read_trace_as(trace_id)?.unwrap_or_default();
                let spans = spans
                    .into_iter()
                    .map(SpanWithoutPayload::into_span)
                    .collect();
                decoded.insert(trace_id.to_string(), spans);
            }
            return Ok(decoded);
        }
        for trace_id in trace_ids {
            let spans: Option<Vec<SpanWithoutPayload>> = self
                .packs
                .read_trace_tiered_as(&pack.path, trace_id, entry.tier)
                .await?;
            let spans = spans.unwrap_or_default();
            let spans = spans
                .into_iter()
                .map(SpanWithoutPayload::into_span)
                .collect();
            decoded.insert(trace_id.to_string(), spans);
        }
        Ok(decoded)
    }
}

fn segment_file(entry: &SegmentEntry, kind: SegmentFileKind) -> Option<&SegmentFile> {
    entry.files.iter().find(|file| file.kind == kind)
}
