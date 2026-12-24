//! Per-segment path index: presence and typed values for custom paths.
//!
//! One index maps document ids (span positions in the segment) to the paths and
//! values observed in `Span.attributes`. Per-path stats live in the segment
//! manifest, so a query can prune a segment without reading this file.

use crate::crc::checksum;
use crate::path_schema::{
    DEFAULT_MAX_INDEXED_VALUE_BYTES, ExtractLimits, Path, PathError, PathType, PathTypeNameError,
    infer_value_type, merge_types, visit_paths,
};
use crate::schema::I64_UPPER_EXCLUSIVE_F64;
use crate::span::Span;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use thiserror::Error;

/// Magic bytes at the start of every path index file.
pub const PATH_INDEX_MAGIC: [u8; 8] = *b"TLPATH01";
/// Format version. Bump when the byte layout changes.
pub const PATH_INDEX_VERSION: u32 = 1;
/// Magic bytes at the start of a path-index directory.
pub const PATH_DIRECTORY_MAGIC: [u8; 8] = *b"TLPATHD1";
/// Directory format version.
pub const PATH_DIRECTORY_VERSION: u32 = 1;
/// Most paths one segment indexes. Higher-cardinality segments keep the
/// remaining paths in the pack and report `truncated`.
pub const MAX_INDEXED_PATHS_PER_SEGMENT: usize = 512;
/// Hard decoder bound, so a crafted file cannot allocate arbitrarily.
pub const MAX_DECODED_PATHS: usize = 4_096;
/// Most scalar values one path may keep in one segment.
const MAX_VALUES_PER_PATH: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// The comparison a path filter asks for.
pub enum PathComparison {
    Eq,
    Gt,
    Ge,
    Lt,
    Le,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// One typed scalar value.
pub enum PathScalar {
    Bool(bool),
    I64(i64),
    F64(f64),
    Timestamp(i64),
    String(String),
}

impl PathScalar {
    /// Converts a JSON scalar. Objects, arrays, nulls, and out-of-range u64
    /// values have no scalar form.
    pub fn from_json(value: &Value) -> Option<Self> {
        match value {
            Value::Bool(value) => Some(PathScalar::Bool(*value)),
            Value::Number(number) => {
                if let Some(value) = number.as_i64() {
                    Some(PathScalar::I64(value))
                } else if number.is_u64() {
                    None
                } else {
                    number.as_f64().map(PathScalar::F64)
                }
            }
            Value::String(value) => Some(PathScalar::String(value.clone())),
            _ => None,
        }
    }

    /// Whether this value can be compared with a path of `field_type`. Numeric
    /// widening is allowed; a string and a number never overlap.
    pub fn matches_type(&self, field_type: &PathType) -> bool {
        matches!(
            (self, field_type),
            (PathScalar::Bool(_), PathType::Bool)
                | (
                    PathScalar::I64(_),
                    PathType::I64 | PathType::F64 | PathType::Timestamp
                )
                | (PathScalar::F64(_), PathType::F64 | PathType::I64)
                | (
                    PathScalar::Timestamp(_),
                    PathType::Timestamp | PathType::I64
                )
                | (PathScalar::String(_), PathType::String)
        )
    }

    /// Orders two values. Numeric variants compare across the i64/f64 boundary;
    /// a type mismatch has no ordering.
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (PathScalar::Bool(left), PathScalar::Bool(right)) => Some(left.cmp(right)),
            (PathScalar::I64(left), PathScalar::I64(right)) => Some(left.cmp(right)),
            (PathScalar::Timestamp(left), PathScalar::Timestamp(right)) => Some(left.cmp(right)),
            (PathScalar::I64(left), PathScalar::Timestamp(right)) => Some(left.cmp(right)),
            (PathScalar::Timestamp(left), PathScalar::I64(right)) => Some(left.cmp(right)),
            (PathScalar::F64(left), PathScalar::F64(right)) => Some(left.total_cmp(right)),
            (PathScalar::I64(left), PathScalar::F64(right)) => Some(compare_i64_f64(*left, *right)),
            (PathScalar::F64(left), PathScalar::I64(right)) => {
                Some(compare_i64_f64(*right, *left).reverse())
            }
            (PathScalar::String(left), PathScalar::String(right)) => Some(left.cmp(right)),
            _ => None,
        }
    }
}

/// Compares an integer and a float without first rounding the integer. Integral
/// in-range floats compare as integers; a fractional part breaks the tie.
fn compare_i64_f64(left: i64, right: f64) -> Ordering {
    if !right.is_finite() || right == 0.0 {
        return (left as f64).total_cmp(&right);
    }
    if right >= I64_UPPER_EXCLUSIVE_F64 {
        return Ordering::Less;
    }
    if right < i64::MIN as f64 {
        return Ordering::Greater;
    }

    let integer = right.trunc() as i64;
    match left.cmp(&integer) {
        Ordering::Equal => 0.0f64.total_cmp(&right.fract()),
        ordering => ordering,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// Bounds and presence for one path in one segment.
pub struct PathStats {
    pub field_type: PathType,
    pub present: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<PathScalar>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<PathScalar>,
}

impl PathStats {
    /// Whether a segment with these bounds can contain a matching value.
    ///
    /// A path with no scalar bounds, or a JSON/array path, never prunes. A
    /// string bound and a numeric predicate never overlap.
    pub fn may_match(&self, comparison: PathComparison, value: &PathScalar) -> bool {
        if self.present == 0 {
            return false;
        }
        if !self.field_type.is_ordered() {
            return true;
        }

        let (Some(min), Some(max)) = (&self.min, &self.max) else {
            return true;
        };
        if !value.matches_type(&self.field_type) {
            return false;
        }

        match comparison {
            PathComparison::Eq => {
                matches!(min.compare(value), Some(Ordering::Less | Ordering::Equal))
                    && matches!(value.compare(max), Some(Ordering::Less | Ordering::Equal))
            }
            PathComparison::Gt => matches!(max.compare(value), Some(Ordering::Greater)),
            PathComparison::Ge => !matches!(max.compare(value), Some(Ordering::Less)),
            PathComparison::Lt => matches!(min.compare(value), Some(Ordering::Less)),
            PathComparison::Le => !matches!(min.compare(value), Some(Ordering::Greater)),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
/// The physical values for one path. JSON and array paths keep presence only.
pub enum PathColumn {
    Presence(Vec<u32>),
    Bool(Vec<(u32, bool)>),
    I64(Vec<(u32, i64)>),
    F64(Vec<(u32, f64)>),
    Timestamp(Vec<(u32, i64)>),
    String(Vec<(u32, String)>),
}

impl PathColumn {
    /// Documents where the path is present, sorted and deduplicated.
    pub fn distinct_docs(&self) -> BTreeSet<u32> {
        match self {
            PathColumn::Presence(docs) => docs.iter().copied().collect(),
            PathColumn::Bool(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::I64(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::F64(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::Timestamp(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::String(values) => values.iter().map(|(doc, _)| *doc).collect(),
        }
    }

    /// Min and max scalar bounds, if this column carries typed values.
    pub fn bounds(&self) -> (Option<PathScalar>, Option<PathScalar>) {
        let mut min: Option<PathScalar> = None;
        let mut max: Option<PathScalar> = None;

        self.for_each_scalar(|value| {
            if min
                .as_ref()
                .is_none_or(|current| current.compare(value) == Some(Ordering::Greater))
            {
                min = Some(value.clone());
            }
            if max
                .as_ref()
                .is_none_or(|current| current.compare(value) == Some(Ordering::Less))
            {
                max = Some(value.clone());
            }
        });

        (min, max)
    }

    /// Documents whose value satisfies the comparison.
    pub fn matching_docs(&self, comparison: PathComparison, value: &PathScalar) -> Vec<u32> {
        let mut docs = BTreeSet::new();
        match self {
            PathColumn::Presence(_) => {}
            PathColumn::Bool(values) => {
                for (doc, candidate) in values {
                    if scalar_matches(&PathScalar::Bool(*candidate), comparison, value) {
                        docs.insert(*doc);
                    }
                }
            }
            PathColumn::I64(values) => {
                for (doc, candidate) in values {
                    if scalar_matches(&PathScalar::I64(*candidate), comparison, value) {
                        docs.insert(*doc);
                    }
                }
            }
            PathColumn::F64(values) => {
                for (doc, candidate) in values {
                    if scalar_matches(&PathScalar::F64(*candidate), comparison, value) {
                        docs.insert(*doc);
                    }
                }
            }
            PathColumn::Timestamp(values) => {
                for (doc, candidate) in values {
                    if scalar_matches(&PathScalar::Timestamp(*candidate), comparison, value) {
                        docs.insert(*doc);
                    }
                }
            }
            PathColumn::String(values) => {
                for (doc, candidate) in values {
                    if scalar_matches(&PathScalar::String(candidate.clone()), comparison, value) {
                        docs.insert(*doc);
                    }
                }
            }
        }
        docs.into_iter().collect()
    }

    fn for_each_scalar(&self, mut visit: impl FnMut(&PathScalar)) {
        match self {
            PathColumn::Presence(_) => {}
            PathColumn::Bool(values) => {
                for (_, value) in values {
                    visit(&PathScalar::Bool(*value));
                }
            }
            PathColumn::I64(values) => {
                for (_, value) in values {
                    visit(&PathScalar::I64(*value));
                }
            }
            PathColumn::F64(values) => {
                for (_, value) in values {
                    visit(&PathScalar::F64(*value));
                }
            }
            PathColumn::Timestamp(values) => {
                for (_, value) in values {
                    visit(&PathScalar::Timestamp(*value));
                }
            }
            PathColumn::String(values) => {
                for (_, value) in values {
                    visit(&PathScalar::String(value.clone()));
                }
            }
        }
    }
}

fn scalar_matches(candidate: &PathScalar, comparison: PathComparison, value: &PathScalar) -> bool {
    let Some(ordering) = candidate.compare(value) else {
        return false;
    };
    match comparison {
        PathComparison::Eq => ordering == Ordering::Equal,
        PathComparison::Gt => ordering == Ordering::Greater,
        PathComparison::Ge => ordering != Ordering::Less,
        PathComparison::Lt => ordering == Ordering::Less,
        PathComparison::Le => ordering != Ordering::Greater,
    }
}

#[derive(Debug, Clone, PartialEq)]
/// One path and its per-document values.
pub struct PathEntry {
    pub path: String,
    pub field_type: PathType,
    pub column: PathColumn,
}

impl PathEntry {
    /// Bounds for the segment manifest.
    pub fn stats(&self) -> PathStats {
        let (min, max) = self.column.bounds();
        PathStats {
            field_type: self.field_type.clone(),
            present: self.column.distinct_docs().len() as u64,
            min,
            max,
        }
    }

    /// Documents whose value satisfies the comparison.
    pub fn matching_docs(
        &self,
        comparison: PathComparison,
        value: &PathScalar,
    ) -> Option<Vec<u32>> {
        if !self.field_type.is_ordered() || matches!(self.column, PathColumn::Presence(_)) {
            return None;
        }
        Some(self.column.matching_docs(comparison, value))
    }
}

#[derive(Debug, Clone, PartialEq)]
/// One path's byte range inside a `.paths` object.
pub struct PathDirectoryEntry {
    pub path: String,
    pub offset: u64,
    pub len: u32,
}

/// Sidecar metadata that lets a reader fetch one path entry instead of
/// decoding the whole `.paths` object.
#[derive(Debug, Clone, PartialEq)]
pub struct PathDirectory {
    pub doc_count: u32,
    pub trace_count: u32,
    pub trace_offset: u64,
    pub trace_len: u32,
    pub doc_trace_offset: u64,
    pub entries: Vec<PathDirectoryEntry>,
    pub truncated: bool,
}

impl PathDirectory {
    /// Encodes the directory with a trailing CRC32.
    pub fn encode(&self) -> Result<Vec<u8>, PathIndexError> {
        let mut out = Vec::new();
        out.extend_from_slice(&PATH_DIRECTORY_MAGIC);
        put_u32(&mut out, PATH_DIRECTORY_VERSION);
        out.push(u8::from(self.truncated));
        put_u32(&mut out, self.doc_count);
        put_u32(&mut out, self.trace_count);
        out.extend_from_slice(&self.trace_offset.to_le_bytes());
        put_u32(&mut out, self.trace_len);
        out.extend_from_slice(&self.doc_trace_offset.to_le_bytes());
        put_u32(
            &mut out,
            u32::try_from(self.entries.len()).map_err(|_| PathIndexError::TooManyPaths)?,
        );
        for entry in &self.entries {
            put_str(&mut out, &entry.path)?;
            out.extend_from_slice(&entry.offset.to_le_bytes());
            put_u32(&mut out, entry.len);
        }
        let crc = checksum(&out);
        put_u32(&mut out, crc);
        Ok(out)
    }

    /// Decodes a directory.
    pub fn decode(bytes: &[u8]) -> Result<Self, PathIndexError> {
        if bytes.len() < 4 {
            return Err(PathIndexError::Truncated);
        }
        let (payload, crc) = bytes.split_at(bytes.len() - 4);
        let expected = u32::from_le_bytes(crc.try_into().map_err(|_| PathIndexError::Truncated)?);
        let actual = checksum(payload);
        if expected != actual {
            return Err(PathIndexError::Checksum { expected, actual });
        }

        let mut reader = Reader::new(payload);
        if reader.take(8)? != PATH_DIRECTORY_MAGIC {
            return Err(PathIndexError::BadMagic);
        }
        let version = reader.u32()?;
        if version != PATH_DIRECTORY_VERSION {
            return Err(PathIndexError::UnsupportedVersion(version));
        }
        let truncated = reader.u8()? & 1 == 1;
        let doc_count = reader.u32()?;
        let trace_count = reader.u32()?;
        let trace_offset = reader.u64()?;
        let trace_len = reader.u32()?;
        let doc_trace_offset = reader.u64()?;
        let count = reader.u32()? as usize;
        if count > MAX_DECODED_PATHS {
            return Err(PathIndexError::TooManyPaths);
        }
        if count > reader.remaining() / 17 {
            return Err(PathIndexError::Truncated);
        }

        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let path = reader.string()?;
            Path::parse(&path)?;
            entries.push(PathDirectoryEntry {
                path,
                offset: reader.u64()?,
                len: reader.u32()?,
            });
        }
        if reader.remaining() != 0 {
            return Err(PathIndexError::TrailingBytes);
        }

        Ok(Self {
            doc_count,
            trace_count,
            trace_offset,
            trace_len,
            doc_trace_offset,
            entries,
            truncated,
        })
    }

    /// One path's directory entry.
    pub fn entry(&self, path: &str) -> Option<&PathDirectoryEntry> {
        self.entries.iter().find(|entry| entry.path == path)
    }
}

#[derive(Debug, Clone, PartialEq)]
/// The path index for one segment.
pub struct PathIndex {
    /// Unique trace ids, referenced by `doc_trace`.
    pub trace_ids: Vec<String>,
    /// Trace index for every document (span position).
    pub doc_trace: Vec<u32>,
    /// Path entries, sorted by path.
    pub entries: Vec<PathEntry>,
    /// Whether the path or document budget stopped indexing.
    pub truncated: bool,
}

impl PathIndex {
    /// Builds an index from spans in segment order.
    pub fn from_spans(spans: &[Span]) -> Result<Self, PathIndexError> {
        let mut builder = PathIndexBuilder::new();
        for span in spans {
            builder.push_span(span)?;
        }
        Ok(builder.finish())
    }

    /// Number of documents (spans) in the segment.
    pub fn doc_count(&self) -> usize {
        self.doc_trace.len()
    }

    /// One path entry by its canonical path.
    pub fn entry(&self, path: &str) -> Option<&PathEntry> {
        self.entries.iter().find(|entry| entry.path == path)
    }

    /// Per-path bounds for the segment manifest.
    pub fn stats(&self) -> BTreeMap<String, PathStats> {
        self.entries
            .iter()
            .map(|entry| (entry.path.clone(), entry.stats()))
            .collect()
    }

    /// Documents where the path is present, or `None` when a truncated index
    /// cannot prove absence.
    pub fn present_docs(&self, path: &str) -> Option<Vec<u32>> {
        match self.entry(path) {
            Some(entry) => Some(entry.column.distinct_docs().into_iter().collect()),
            None if self.truncated => None,
            None => Some(Vec::new()),
        }
    }

    /// Documents matching one path predicate, or `None` when this segment
    /// cannot answer and the caller must scan its pack.
    pub fn matching_docs(
        &self,
        path: &str,
        comparison: PathComparison,
        value: &PathScalar,
    ) -> Option<Vec<u32>> {
        match self.entry(path) {
            Some(entry) => entry.matching_docs(comparison, value),
            None if self.truncated => None,
            None => Some(Vec::new()),
        }
    }

    /// The trace id for one document.
    pub fn trace_for_doc(&self, doc: u32) -> Option<&str> {
        let index = *self.doc_trace.get(doc as usize)?;
        self.trace_ids.get(index as usize).map(String::as_str)
    }

    /// Encodes the index; the last four bytes are a CRC32.
    pub fn encode(&self) -> Result<Vec<u8>, PathIndexError> {
        Ok(self.encode_with_directory()?.0)
    }

    /// Encodes the index and a sidecar directory that records the byte range
    /// of every path entry and of the trace/document mapping.
    pub fn encode_with_directory(&self) -> Result<(Vec<u8>, PathDirectory), PathIndexError> {
        let doc_count =
            u32::try_from(self.doc_trace.len()).map_err(|_| PathIndexError::TooManyDocuments)?;
        let trace_count =
            u32::try_from(self.trace_ids.len()).map_err(|_| PathIndexError::TooManyDocuments)?;
        let path_count =
            u32::try_from(self.entries.len()).map_err(|_| PathIndexError::TooManyPaths)?;

        let mut out = Vec::new();
        out.extend_from_slice(&PATH_INDEX_MAGIC);
        put_u32(&mut out, PATH_INDEX_VERSION);
        out.push(u8::from(self.truncated));
        put_u32(&mut out, doc_count);
        put_u32(&mut out, trace_count);
        put_u32(&mut out, path_count);

        let trace_offset = out.len() as u64;
        for trace_id in &self.trace_ids {
            put_str(&mut out, trace_id)?;
        }
        let trace_len = u32::try_from(out.len() - trace_offset as usize)
            .map_err(|_| PathIndexError::TooManyValues)?;
        let doc_trace_offset = out.len() as u64;
        for index in &self.doc_trace {
            put_u32(&mut out, *index);
        }

        let mut directory_entries = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            let offset = out.len() as u64;
            put_str(&mut out, &entry.path)?;
            put_str(&mut out, &entry.field_type.name())?;
            encode_column(&mut out, &entry.column)?;
            directory_entries.push(PathDirectoryEntry {
                path: entry.path.clone(),
                offset,
                len: u32::try_from(out.len() - offset as usize)
                    .map_err(|_| PathIndexError::TooManyValues)?,
            });
        }

        let directory = PathDirectory {
            doc_count,
            trace_count,
            trace_offset,
            trace_len,
            doc_trace_offset,
            entries: directory_entries,
            truncated: self.truncated,
        };

        let crc = checksum(&out);
        put_u32(&mut out, crc);
        Ok((out, directory))
    }

    /// Decodes one path entry from a byte range produced by
    /// [`PathIndex::encode_with_directory`].
    pub fn decode_entry(bytes: &[u8], doc_count: u32) -> Result<PathEntry, PathIndexError> {
        let mut reader = Reader::new(bytes);
        let path = reader.string()?;
        Path::parse(&path)?;
        let field_type = PathType::parse_name(&reader.string()?)?;
        let column = decode_column(&mut reader, doc_count)?;
        if reader.remaining() != 0 {
            return Err(PathIndexError::TrailingBytes);
        }
        Ok(PathEntry {
            path,
            field_type,
            column,
        })
    }

    /// Decodes the trace dictionary and document-to-trace map from bytes.
    pub fn decode_mapping(
        trace_bytes: &[u8],
        trace_count: u32,
        doc_trace_bytes: &[u8],
        doc_count: u32,
    ) -> Result<(Vec<String>, Vec<u32>), PathIndexError> {
        // The counts come from a directory that may be corrupt. Bound them by
        // the bytes actually read before allocating.
        if trace_count as usize > trace_bytes.len() / 2 {
            return Err(PathIndexError::Truncated);
        }
        if !doc_trace_bytes.len().is_multiple_of(4)
            || doc_count as usize != doc_trace_bytes.len() / 4
        {
            return Err(PathIndexError::Truncated);
        }

        let mut trace_reader = Reader::new(trace_bytes);
        let mut trace_ids = Vec::with_capacity(trace_count as usize);
        for _ in 0..trace_count {
            trace_ids.push(trace_reader.string()?);
        }
        if trace_reader.remaining() != 0 {
            return Err(PathIndexError::TrailingBytes);
        }

        let mut doc_reader = Reader::new(doc_trace_bytes);
        let mut doc_trace = Vec::with_capacity(doc_count as usize);
        for _ in 0..doc_count {
            let index = doc_reader.u32()?;
            if index >= trace_count {
                return Err(PathIndexError::BadTraceIndex { index, trace_count });
            }
            doc_trace.push(index);
        }
        if doc_reader.remaining() != 0 {
            return Err(PathIndexError::TrailingBytes);
        }
        Ok((trace_ids, doc_trace))
    }

    /// Decodes an index. Arbitrary bytes are rejected, never trusted.
    pub fn decode(bytes: &[u8]) -> Result<Self, PathIndexError> {
        if bytes.len() < 4 {
            return Err(PathIndexError::Truncated);
        }
        let (payload, crc) = bytes.split_at(bytes.len() - 4);
        let expected = u32::from_le_bytes(crc.try_into().map_err(|_| PathIndexError::Truncated)?);
        let actual = checksum(payload);
        if expected != actual {
            return Err(PathIndexError::Checksum { expected, actual });
        }

        let mut reader = Reader::new(payload);
        let magic = reader.take(8)?;
        if magic != PATH_INDEX_MAGIC {
            return Err(PathIndexError::BadMagic);
        }
        let version = reader.u32()?;
        if version != PATH_INDEX_VERSION {
            return Err(PathIndexError::UnsupportedVersion(version));
        }
        let truncated = reader.u8()? & 1 == 1;
        let doc_count = reader.u32()?;
        let trace_count = reader.u32()?;
        let path_count = reader.u32()?;

        if trace_count > doc_count {
            return Err(PathIndexError::BadTraceCount {
                trace_count,
                doc_count,
            });
        }
        if path_count as usize > MAX_DECODED_PATHS {
            return Err(PathIndexError::TooManyPaths);
        }
        if trace_count as usize > reader.remaining() / 4 {
            return Err(PathIndexError::Truncated);
        }

        let mut trace_ids = Vec::with_capacity(trace_count as usize);
        for _ in 0..trace_count {
            trace_ids.push(reader.string()?);
        }

        if doc_count as usize > reader.remaining() / 4 {
            return Err(PathIndexError::Truncated);
        }

        let mut doc_trace = Vec::with_capacity(doc_count as usize);
        for _ in 0..doc_count {
            let index = reader.u32()?;
            if index >= trace_count {
                return Err(PathIndexError::BadTraceIndex { index, trace_count });
            }
            doc_trace.push(index);
        }

        if path_count as usize > reader.remaining() / 13 {
            return Err(PathIndexError::Truncated);
        }

        let mut entries = Vec::with_capacity(path_count as usize);
        for _ in 0..path_count {
            let path = reader.string()?;
            Path::parse(&path)?;
            let field_type = PathType::parse_name(&reader.string()?)?;
            let column = decode_column(&mut reader, doc_count)?;
            entries.push(PathEntry {
                path,
                field_type,
                column,
            });
        }

        if reader.remaining() != 0 {
            return Err(PathIndexError::TrailingBytes);
        }

        Ok(Self {
            trace_ids,
            doc_trace,
            entries,
            truncated,
        })
    }
}

#[derive(Default)]
/// Builds a path index one span at a time.
pub struct PathIndexBuilder {
    trace_ids: Vec<String>,
    trace_index: HashMap<String, u32>,
    doc_trace: Vec<u32>,
    entries: BTreeMap<String, PathEntryBuilder>,
    limits: ExtractLimits,
    truncated: bool,
}

impl PathIndexBuilder {
    /// A builder with default extraction bounds.
    pub fn new() -> Self {
        Self {
            limits: ExtractLimits::default(),
            ..Self::default()
        }
    }

    /// Observes one span and assigns it the next document id.
    pub fn push_span(&mut self, span: &Span) -> Result<(), PathIndexError> {
        let doc_id =
            u32::try_from(self.doc_trace.len()).map_err(|_| PathIndexError::TooManyDocuments)?;

        let trace_index = match self.trace_index.get(&span.trace_id) {
            Some(index) => *index,
            None => {
                let index = u32::try_from(self.trace_ids.len())
                    .map_err(|_| PathIndexError::TooManyDocuments)?;
                self.trace_ids.push(span.trace_id.clone());
                self.trace_index.insert(span.trace_id.clone(), index);
                index
            }
        };
        self.doc_trace.push(trace_index);

        let limits = self.limits;
        let entries = &mut self.entries;
        let mut path_limit = false;
        let visited = visit_paths("attributes", &span.attributes, &limits, |path, value| {
            let key = path.to_string();
            if !entries.contains_key(&key) && entries.len() >= MAX_INDEXED_PATHS_PER_SEGMENT {
                path_limit = true;
                return;
            }
            entries.entry(key).or_default().observe(doc_id, value);
        })?;

        self.truncated |= visited.truncated || path_limit;
        Ok(())
    }

    /// Finishes the index and freezes its dictionaries.
    pub fn finish(self) -> PathIndex {
        PathIndex {
            trace_ids: self.trace_ids,
            doc_trace: self.doc_trace,
            entries: self
                .entries
                .into_iter()
                .map(|(path, builder)| builder.finish(path))
                .collect(),
            truncated: self.truncated,
        }
    }
}

#[derive(Default)]
struct PathEntryBuilder {
    field_type: Option<PathType>,
    docs: BTreeSet<u32>,
    values: Vec<(u32, Value)>,
    values_truncated: bool,
}

impl PathEntryBuilder {
    fn observe(&mut self, doc_id: u32, value: &Value) {
        let Some(observed) = infer_value_type(value) else {
            return;
        };
        self.docs.insert(doc_id);
        self.field_type = Some(match &self.field_type {
            None => observed.clone(),
            Some(existing) => merge_types(existing, &observed),
        });
        let too_large = value
            .as_str()
            .is_some_and(|text| text.len() > DEFAULT_MAX_INDEXED_VALUE_BYTES);
        if observed.is_ordered() && !too_large {
            if self.values.len() < MAX_VALUES_PER_PATH {
                self.values.push((doc_id, value.clone()));
            } else {
                self.values_truncated = true;
            }
        }
    }

    fn finish(self, path: String) -> PathEntry {
        let field_type = match &self.field_type {
            Some(field_type) => field_type.clone(),
            None => PathType::Json,
        };
        let column = if field_type.is_ordered() {
            self.scalar_column(&field_type)
                .unwrap_or_else(|| PathColumn::Presence(self.docs.iter().copied().collect()))
        } else {
            PathColumn::Presence(self.docs.iter().copied().collect())
        };

        PathEntry {
            path,
            field_type,
            column,
        }
    }

    fn scalar_column(&self, field_type: &PathType) -> Option<PathColumn> {
        if self.values_truncated {
            return None;
        }

        let column = match field_type {
            PathType::Bool => {
                let mut values = Vec::with_capacity(self.values.len());
                for (doc, value) in &self.values {
                    values.push((*doc, value.as_bool()?));
                }
                PathColumn::Bool(values)
            }
            PathType::I64 => {
                let mut values = Vec::with_capacity(self.values.len());
                for (doc, value) in &self.values {
                    values.push((*doc, value.as_i64()?));
                }
                PathColumn::I64(values)
            }
            PathType::F64 => {
                let mut values = Vec::with_capacity(self.values.len());
                for (doc, value) in &self.values {
                    values.push((*doc, value.as_f64()?));
                }
                PathColumn::F64(values)
            }
            PathType::Timestamp => {
                let mut values = Vec::with_capacity(self.values.len());
                for (doc, value) in &self.values {
                    values.push((*doc, value.as_i64()?));
                }
                PathColumn::Timestamp(values)
            }
            PathType::String => {
                let mut values = Vec::with_capacity(self.values.len());
                for (doc, value) in &self.values {
                    values.push((*doc, value.as_str()?.to_string()));
                }
                PathColumn::String(values)
            }
            PathType::Json | PathType::Array(_) => return None,
        };

        let covered: BTreeSet<u32> = match &column {
            PathColumn::Presence(docs) => docs.iter().copied().collect(),
            PathColumn::Bool(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::I64(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::F64(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::Timestamp(values) => values.iter().map(|(doc, _)| *doc).collect(),
            PathColumn::String(values) => values.iter().map(|(doc, _)| *doc).collect(),
        };

        (covered == self.docs).then_some(column)
    }
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_str(out: &mut Vec<u8>, value: &str) -> Result<(), PathIndexError> {
    let length = u32::try_from(value.len()).map_err(|_| PathIndexError::StringTooLong)?;
    put_u32(out, length);
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn encode_column(out: &mut Vec<u8>, column: &PathColumn) -> Result<(), PathIndexError> {
    let (tag, count) = match column {
        PathColumn::Presence(values) => (0u8, values.len()),
        PathColumn::Bool(values) => (1, values.len()),
        PathColumn::I64(values) => (2, values.len()),
        PathColumn::F64(values) => (3, values.len()),
        PathColumn::Timestamp(values) => (4, values.len()),
        PathColumn::String(values) => (5, values.len()),
    };
    out.push(tag);
    put_u32(
        out,
        u32::try_from(count).map_err(|_| PathIndexError::TooManyValues)?,
    );

    match column {
        PathColumn::Presence(values) => {
            for doc in values {
                put_u32(out, *doc);
            }
        }
        PathColumn::Bool(values) => {
            for (doc, value) in values {
                put_u32(out, *doc);
                out.push(u8::from(*value));
            }
        }
        PathColumn::I64(values) | PathColumn::Timestamp(values) => {
            for (doc, value) in values {
                put_u32(out, *doc);
                out.extend_from_slice(&value.to_le_bytes());
            }
        }
        PathColumn::F64(values) => {
            for (doc, value) in values {
                put_u32(out, *doc);
                out.extend_from_slice(&value.to_bits().to_le_bytes());
            }
        }
        PathColumn::String(values) => {
            for (doc, value) in values {
                put_u32(out, *doc);
                put_str(out, value)?;
            }
        }
    }

    Ok(())
}

fn decode_column(reader: &mut Reader<'_>, doc_count: u32) -> Result<PathColumn, PathIndexError> {
    let tag = reader.u8()?;
    let count = reader.u32()?;

    let minimum = match tag {
        0 => 4,
        1 => 5,
        2..=4 => 12,
        5 => 8,
        _ => return Err(PathIndexError::BadColumnTag(tag)),
    };
    if u64::from(count) * minimum > reader.remaining() as u64 {
        return Err(PathIndexError::Truncated);
    }

    let mut docs = Vec::with_capacity(count as usize);
    let mut bools = Vec::new();
    let mut i64s = Vec::new();
    let mut f64s = Vec::new();
    let mut strings = Vec::new();

    for _ in 0..count {
        let doc = reader.u32()?;
        if doc >= doc_count {
            return Err(PathIndexError::BadDocument { doc, doc_count });
        }
        match tag {
            0 => docs.push(doc),
            1 => bools.push((doc, reader.u8()? & 1 == 1)),
            2 => i64s.push((doc, reader.i64()?)),
            3 => f64s.push((doc, f64::from_bits(reader.u64()?))),
            4 => i64s.push((doc, reader.i64()?)),
            5 => strings.push((doc, reader.string()?)),
            _ => return Err(PathIndexError::BadColumnTag(tag)),
        }
    }

    Ok(match tag {
        0 => PathColumn::Presence(docs),
        1 => PathColumn::Bool(bools),
        2 => PathColumn::I64(i64s),
        3 => PathColumn::F64(f64s),
        4 => PathColumn::Timestamp(i64s),
        5 => PathColumn::String(strings),
        _ => return Err(PathIndexError::BadColumnTag(tag)),
    })
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8], PathIndexError> {
        let end = self
            .position
            .checked_add(length)
            .ok_or(PathIndexError::Truncated)?;
        if end > self.bytes.len() {
            return Err(PathIndexError::Truncated);
        }
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, PathIndexError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, PathIndexError> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| PathIndexError::Truncated)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64, PathIndexError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| PathIndexError::Truncated)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn i64(&mut self) -> Result<i64, PathIndexError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| PathIndexError::Truncated)?;
        Ok(i64::from_le_bytes(bytes))
    }

    fn string(&mut self) -> Result<String, PathIndexError> {
        let length = self.u32()? as usize;
        let bytes = self.take(length)?;
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|_| PathIndexError::BadUtf8)
    }
}

#[derive(Debug, Error, PartialEq)]
/// Why a path index could not be built, encoded, or decoded.
pub enum PathIndexError {
    #[error("bad path index magic")]
    BadMagic,

    #[error("unsupported path index version {0}")]
    UnsupportedVersion(u32),

    #[error("path index checksum mismatch: expected {expected:#x}, got {actual:#x}")]
    Checksum { expected: u32, actual: u32 },

    #[error("path index is truncated")]
    Truncated,

    #[error("path index has trailing bytes")]
    TrailingBytes,

    #[error("path index string is not UTF-8")]
    BadUtf8,

    #[error("path index string is too long")]
    StringTooLong,

    #[error("path index holds too many documents")]
    TooManyDocuments,

    #[error("path index holds too many paths")]
    TooManyPaths,

    #[error("path index column holds too many values")]
    TooManyValues,

    #[error("path index column tag {0} is unknown")]
    BadColumnTag(u8),

    #[error("trace count {trace_count} exceeds document count {doc_count}")]
    BadTraceCount { trace_count: u32, doc_count: u32 },

    #[error("trace index {index} exceeds trace count {trace_count}")]
    BadTraceIndex { index: u32, trace_count: u32 },

    #[error("document {doc} exceeds document count {doc_count}")]
    BadDocument { doc: u32, doc_count: u32 },

    #[error("path is invalid: {0}")]
    Path(#[from] PathError),

    #[error("path type is invalid: {0}")]
    Type(#[from] PathTypeNameError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::span::{SpanStatus, SpanType};
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    fn span(trace_id: &str, span_id: &str, attributes: Value) -> Span {
        Span {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: "step".to_string(),
            start_time: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            end_time: None,
            status: SpanStatus::Ok,
            attributes,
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

    fn index() -> PathIndex {
        PathIndex::from_spans(&[
            span("trace-a", "span-1", json!({ "score": 1, "user_id": "u1" })),
            span("trace-a", "span-2", json!({ "score": 5, "user_id": "u2" })),
            span("trace-b", "span-3", json!({ "score": 3 })),
        ])
        .expect("index builds")
    }

    #[test]
    fn paths_and_values_are_indexed_in_segment_order() {
        let index = index();

        assert_eq!(index.doc_count(), 3);
        assert_eq!(index.trace_for_doc(0), Some("trace-a"));
        assert_eq!(index.trace_for_doc(2), Some("trace-b"));
        assert_eq!(
            index.entry("attributes.user_id").unwrap().field_type,
            PathType::String
        );
        assert_eq!(
            index
                .matching_docs(
                    "attributes.user_id",
                    PathComparison::Eq,
                    &PathScalar::String("u1".to_string()),
                )
                .unwrap(),
            vec![0]
        );
        assert_eq!(
            index
                .matching_docs("attributes.score", PathComparison::Gt, &PathScalar::I64(1),)
                .unwrap(),
            vec![1, 2]
        );
    }

    #[test]
    fn stats_prune_only_when_the_range_cannot_overlap() {
        let stats = index().entry("attributes.score").unwrap().stats();

        assert_eq!(stats.present, 3);
        assert_eq!(stats.min, Some(PathScalar::I64(1)));
        assert_eq!(stats.max, Some(PathScalar::I64(5)));
        assert!(stats.may_match(PathComparison::Eq, &PathScalar::I64(3)));
        assert!(!stats.may_match(PathComparison::Eq, &PathScalar::I64(10)));
        assert!(!stats.may_match(PathComparison::Gt, &PathScalar::I64(5)));
        assert!(stats.may_match(PathComparison::Ge, &PathScalar::I64(5)));
        assert!(!stats.may_match(PathComparison::Lt, &PathScalar::I64(1)));
        assert!(stats.may_match(PathComparison::Le, &PathScalar::I64(1)));
        assert!(stats.may_match(PathComparison::Eq, &PathScalar::F64(3.5)));
        assert!(!stats.may_match(
            PathComparison::Eq,
            &PathScalar::String("not a number".to_string())
        ));
    }

    #[test]
    fn mixed_integer_float_comparison_is_exact_and_prunes_soundly() {
        let odd = PathScalar::I64(9_007_199_254_740_993);
        let rounded = PathScalar::F64(9_007_199_254_740_992.0);
        assert_eq!(odd.compare(&rounded), Some(Ordering::Greater));
        assert_eq!(rounded.compare(&odd), Some(Ordering::Less));

        let stats = PathStats {
            field_type: PathType::I64,
            present: 1,
            min: Some(odd.clone()),
            max: Some(odd),
        };
        assert!(!stats.may_match(PathComparison::Eq, &rounded));

        assert_eq!(
            PathScalar::I64(i64::MAX).compare(&PathScalar::F64(I64_UPPER_EXCLUSIVE_F64)),
            Some(Ordering::Less)
        );
        assert_eq!(
            PathScalar::I64(i64::MIN).compare(&PathScalar::F64(i64::MIN as f64)),
            Some(Ordering::Equal)
        );
        for integer in [i64::MIN, i64::MAX] {
            assert_eq!(
                PathScalar::from_json(&json!(integer)),
                Some(PathScalar::I64(integer))
            );
        }
    }

    #[test]
    fn a_mixed_type_path_keeps_presence_and_cannot_prune() {
        let index = PathIndex::from_spans(&[
            span("trace-a", "span-1", json!({ "value": 1 })),
            span("trace-a", "span-2", json!({ "value": "text" })),
        ])
        .unwrap();
        let entry = index.entry("attributes.value").unwrap();

        assert_eq!(entry.field_type, PathType::Json);
        assert!(matches!(entry.column, PathColumn::Presence(_)));
        assert!(
            entry
                .stats()
                .may_match(PathComparison::Eq, &PathScalar::I64(1))
        );
        assert!(
            entry
                .matching_docs(PathComparison::Eq, &PathScalar::I64(1))
                .is_none()
        );
    }

    #[test]
    fn arrays_are_presence_only_and_wildcard_leaves_keep_every_element() {
        let index = PathIndex::from_spans(&[span(
            "trace-a",
            "span-1",
            json!({
                "tags": ["a", "b"],
                "messages": [{ "role": "user" }, { "role": "assistant" }]
            }),
        )])
        .unwrap();

        assert!(matches!(
            index.entry("attributes.tags").unwrap().column,
            PathColumn::Presence(_)
        ));
        assert_eq!(
            index
                .matching_docs(
                    "attributes.messages[].role",
                    PathComparison::Eq,
                    &PathScalar::String("assistant".to_string()),
                )
                .unwrap(),
            vec![0]
        );
    }

    #[test]
    fn a_document_without_the_path_is_not_a_match() {
        let index =
            PathIndex::from_spans(&[span("trace-a", "span-1", json!({ "other": 1 }))]).unwrap();

        assert!(
            index
                .matching_docs(
                    "attributes.missing",
                    PathComparison::Eq,
                    &PathScalar::I64(1),
                )
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_truncated_index_cannot_answer_for_a_missing_path() {
        let mut attributes = serde_json::Map::new();
        for number in 0..=MAX_INDEXED_PATHS_PER_SEGMENT {
            attributes.insert(format!("path_{number}"), json!(number));
        }

        let index =
            PathIndex::from_spans(&[span("trace-a", "span-1", Value::Object(attributes))]).unwrap();

        assert!(index.truncated);
        assert!(
            index
                .matching_docs("attributes.absent", PathComparison::Eq, &PathScalar::I64(1),)
                .is_none()
        );
    }

    #[test]
    fn oversized_string_values_keep_presence_without_bounds() {
        let oversized = "x".repeat(DEFAULT_MAX_INDEXED_VALUE_BYTES + 1);
        let index =
            PathIndex::from_spans(&[span("trace-a", "span-1", json!({ "blob": oversized }))])
                .unwrap();
        let entry = index.entry("attributes.blob").unwrap();

        assert_eq!(entry.field_type, PathType::String);
        assert!(matches!(entry.column, PathColumn::Presence(_)));
        assert_eq!(entry.stats().min, None);
        assert!(
            entry
                .stats()
                .may_match(PathComparison::Eq, &PathScalar::String("x".to_string()))
        );
    }

    #[test]
    fn a_corrupt_mapping_count_is_rejected_before_allocating() {
        assert!(PathIndex::decode_mapping(&[], 1_000_000, &[0u8; 8], 2).is_err());
        assert!(PathIndex::decode_mapping(&[], 0, &[0u8; 4], 2).is_err());
    }

    #[test]
    fn a_directory_addresses_each_path_and_the_document_mapping() {
        let index = index();
        let (bytes, directory) = index.encode_with_directory().unwrap();
        let decoded = PathDirectory::decode(&directory.encode().unwrap()).unwrap();
        assert_eq!(decoded, directory);

        for entry in &directory.entries {
            let start = entry.offset as usize;
            let end = start + entry.len as usize;
            let path_entry =
                PathIndex::decode_entry(&bytes[start..end], directory.doc_count).unwrap();
            assert_eq!(&path_entry, index.entry(&entry.path).unwrap());
        }

        let trace_start = directory.trace_offset as usize;
        let trace_end = trace_start + directory.trace_len as usize;
        let doc_start = directory.doc_trace_offset as usize;
        let doc_end = doc_start + directory.doc_count as usize * 4;
        let (trace_ids, doc_trace) = PathIndex::decode_mapping(
            &bytes[trace_start..trace_end],
            directory.trace_count,
            &bytes[doc_start..doc_end],
            directory.doc_count,
        )
        .unwrap();
        assert_eq!(trace_ids, index.trace_ids);
        assert_eq!(doc_trace, index.doc_trace);
    }

    #[test]
    fn encode_decode_round_trips_exactly() {
        let index = index();
        let bytes = index.encode().expect("index encodes");
        let decoded = PathIndex::decode(&bytes).expect("index decodes");

        assert_eq!(decoded, index);
    }

    #[test]
    fn corrupt_bytes_are_rejected() {
        let index = index();
        let mut bytes = index.encode().expect("index encodes");
        bytes[0] ^= 0xff;

        assert!(matches!(
            PathIndex::decode(&bytes),
            Err(PathIndexError::Checksum { .. })
        ));
    }
}

#[cfg(kani)]
mod verify {
    use super::*;

    /// Integral in-range floats follow ordinary integer ordering exactly.
    #[kani::proof]
    fn mixed_comparison_matches_integers_for_integral_floats() {
        let left: i64 = kani::any();
        let right: f64 = kani::any();
        kani::assume(right.is_finite());
        kani::assume(right.fract() == 0.0);
        kani::assume(right != 0.0);
        kani::assume(right >= i64::MIN as f64);
        kani::assume(right < I64_UPPER_EXCLUSIVE_F64);

        assert_eq!(compare_i64_f64(left, right), left.cmp(&(right as i64)));
    }
}
