//! The models, tags, span types and score names a namespace's spans carry,
//! for the schema endpoint's filter pickers.
//!
//! Compacted segments answer from their manifest statistics; a segment whose
//! sets are unknown (written before they existed, or over the size bound)
//! answers from its summary table. Hot traces answer from theirs.

use serde::Serialize;
use std::collections::BTreeSet;
use tracelake_compact::read_manifest;
use tracelake_core::trace_summary::NO_ID;
use tracelake_core::{SegmentStats, SummaryTable};

use crate::trace_fetch::{QueryError, TraceLakeReader};

/// Sorted distinct values over a namespace's hot and compacted spans.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct NamespaceValues {
    /// Span models.
    pub models: Vec<String>,
    /// Span tags.
    pub tags: Vec<String>,
    /// Span type strings.
    pub span_types: Vec<String>,
    /// Score names.
    pub score_names: Vec<String>,
    /// Whether the namespace holds any span, hot or compacted.
    #[serde(skip)]
    pub has_spans: bool,
}

#[derive(Default)]
struct ValueSets {
    models: BTreeSet<String>,
    tags: BTreeSet<String>,
    span_types: BTreeSet<String>,
    score_names: BTreeSet<String>,
}

impl ValueSets {
    /// Adds a segment's sets; false when one of them is unknown.
    fn add_stats(&mut self, stats: &SegmentStats) -> bool {
        let (Some(models), Some(tags), Some(span_types), Some(score_names)) = (
            &stats.models,
            &stats.tags,
            &stats.span_types,
            &stats.score_names,
        ) else {
            return false;
        };
        self.models.extend(models.iter().cloned());
        self.tags.extend(tags.iter().cloned());
        self.span_types.extend(span_types.iter().cloned());
        self.score_names.extend(score_names.iter().cloned());
        true
    }

    fn add_table(&mut self, table: &SummaryTable) {
        let name = |id: &u32| table.dict.get(*id).to_string();
        let spans = &table.spans;
        self.models
            .extend(spans.model.iter().filter(|id| **id != NO_ID).map(name));
        self.tags.extend(spans.tags.values().iter().map(name));
        self.span_types.extend(spans.span_type.iter().map(name));
        self.score_names
            .extend(spans.scores.values().iter().map(|(id, _)| name(id)));
    }

    fn finish(self, has_spans: bool) -> NamespaceValues {
        NamespaceValues {
            models: self.models.into_iter().collect(),
            tags: self.tags.into_iter().collect(),
            span_types: self.span_types.into_iter().collect(),
            score_names: self.score_names.into_iter().collect(),
            has_spans,
        }
    }
}

impl TraceLakeReader {
    /// The distinct models, tags, span types and score names of a
    /// namespace's hot and compacted spans.
    pub async fn namespace_values(
        &self,
        tenant_id: &str,
        namespace: &str,
    ) -> Result<NamespaceValues, QueryError> {
        tracelake_core::namespace_prefix(tenant_id, namespace)?;
        self.read_beside_compaction(
            || async move {
                let hot = self.hot_tables(tenant_id, namespace).await?;
                let manifest =
                    read_manifest(&self.store, &self.base_path, tenant_id, namespace).await?;
                Ok((hot, manifest))
            },
            |(hot, manifest)| async move {
                let segments = manifest
                    .map(|manifest| manifest.segments)
                    .unwrap_or_default();
                let mut sets = ValueSets::default();
                for entry in &segments {
                    if !sets.add_stats(&entry.stats) {
                        sets.add_table(&self.segment_table(entry).await?.table);
                    }
                }
                for entry in &hot.traces {
                    sets.add_table(&entry.table);
                }
                let has_spans =
                    !hot.traces.is_empty() || segments.iter().any(|entry| entry.span_count > 0);
                Ok(sets.finish(has_spans))
            },
        )
        .await
    }
}
