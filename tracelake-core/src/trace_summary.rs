//! Per-trace summaries for search: the derived values of every trace and a
//! compact row per span, computed once from spans and stored beside a
//! segment, so a search never deserializes a payload.
//!
//! A [`SummaryTable`] holds one layer (one segment, or the hot spans) as
//! columns: span columns indexed by the *span ordinal* and trace columns
//! indexed by the *trace ordinal*. In a segment summary the span ordinal is
//! the span's position in the segment (its path-index document id), and the
//! trace ordinal is the order in which traces first appear (the path index's
//! trace index).
//!
//! # Derived trace values
//!
//! Computed from the trace's spans after duplicates are dropped (for one
//! span_id the later copy wins: the later layer in a merge, the later row
//! inside one layer). Spans are visited in (start_time, span_id) order, which
//! also fixes the order in which costs are added.
//!
//! - root span: the span with parent_span_id = null; several → earliest
//!   start_time, ties by smallest span_id. None → the earliest span whose
//!   parent_span_id is not a span of the trace. None of those (a cycle) → the
//!   earliest span.
//! - start_time = min span start_time. end_time = max span end_time over
//!   spans that have one (null if none). duration = end_time − start_time,
//!   saturating at the i64 bounds for extreme timestamps (null if end_time is
//!   null). The root's duration = root.end − root.start with the same
//!   saturation (null if unfinished).
//! - status = worst span status: error > timeout > ok. The root's status is
//!   the root span's own status.
//! - span_count; error_count = spans with status error.
//! - tokens = sum of tokens.total (null when no span has tokens). cost_usd =
//!   sum of cost_usd (null when none has one).
//! - models, tags, span_types, score names: sorted distinct values over all
//!   spans. Span type strings are "llm", "tool", "retriever", "agent",
//!   "chain", "eval", "system"; a custom type is "custom:<name>".
//! - scores: per name {name, min, max, count}. A trace's value for score N
//!   (filters, sort) is the max of N over its spans.
//! - first_error: the earliest-starting span (ties smallest span_id) with
//!   status error OR a non-empty error text: {span_id, name, message (error
//!   text or null)}; null when none.
//! - previews: see [`make_preview`].
//!
//! Times are i64 nanoseconds since the UNIX epoch; durations are i64
//! nanoseconds ([`duration_ms`] converts).

mod build;
mod codec;
mod codec_check;
mod columns;
mod preview;
#[cfg(test)]
mod tests;

pub use build::SummaryBuilder;
pub use columns::{Dict, ListColumn, OptStrColumn, StrColumn};
pub use preview::make_preview;

use crate::span::{SpanStatus, SpanType};
use thiserror::Error;

/// Longest preview text, in bytes.
pub const MAX_PREVIEW_BYTES: usize = 512;

/// Dictionary id meaning "no value" (a span without a model).
pub const NO_ID: u32 = u32::MAX;

/// Magic bytes at the start of every summary file.
pub const SUMMARY_MAGIC: [u8; 8] = *b"TLSUMM01";

/// Summary file format version. Bump when the byte layout changes.
pub const SUMMARY_VERSION: u32 = 1;

/// Errors returned while building, encoding or decoding a summary.
#[derive(Debug, Error)]
pub enum TraceSummaryError {
    #[error("not a trace summary: bad magic")]
    BadMagic,

    #[error("trace summary version {0} is not supported")]
    UnsupportedVersion(u32),

    #[error("trace summary truncated while reading {what}")]
    Truncated { what: &'static str },

    #[error("trace summary checksum mismatch: expected {expected:#x}, found {found:#x}")]
    Checksum { expected: u32, found: u32 },

    #[error("trace summary is invalid: {what}")]
    Invalid { what: &'static str },

    #[error("trace summary {what} exceeds the format limit")]
    TooLarge { what: &'static str },

    #[error("trace summary compression failed: {0}")]
    Compression(#[from] std::io::Error),

    #[error("span {span_id} of trace {trace_id} has a time outside the nanosecond range")]
    TimestampOutOfRange { trace_id: String, span_id: String },
}

/// A span or trace status. The order is severity: `Ok < Timeout < Error`,
/// so a trace's status is the maximum over its spans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Status {
    Ok = 0,
    Timeout = 1,
    Error = 2,
}

impl Status {
    /// The status of a span.
    pub fn from_span(status: &SpanStatus) -> Self {
        match status {
            SpanStatus::Ok => Status::Ok,
            SpanStatus::Timeout => Status::Timeout,
            SpanStatus::Error => Status::Error,
        }
    }

    /// The API string: "ok", "timeout" or "error".
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Ok => "ok",
            Status::Timeout => "timeout",
            Status::Error => "error",
        }
    }

    /// Parses the API string.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "ok" => Some(Status::Ok),
            "timeout" => Some(Status::Timeout),
            "error" => Some(Status::Error),
            _ => None,
        }
    }

    /// Decodes the stored byte.
    pub(crate) fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Status::Ok),
            1 => Some(Status::Timeout),
            2 => Some(Status::Error),
            _ => None,
        }
    }
}

/// The span type string: "llm", "tool", "retriever", "agent", "chain",
/// "eval", "system", or "custom:<name>" for a custom type.
pub fn span_type_name(span_type: &SpanType) -> std::borrow::Cow<'static, str> {
    match span_type {
        SpanType::Llm => "llm".into(),
        SpanType::Tool => "tool".into(),
        SpanType::Retriever => "retriever".into(),
        SpanType::Agent => "agent".into(),
        SpanType::Chain => "chain".into(),
        SpanType::Eval => "eval".into(),
        SpanType::System => "system".into(),
        SpanType::Custom(name) => format!("custom:{name}").into(),
    }
}

/// Converts a nanosecond duration to milliseconds.
pub fn duration_ms(duration_ns: i64) -> f64 {
    duration_ns as f64 / NANOS_PER_MILLI
}

const NANOS_PER_MILLI: f64 = 1_000_000.0;

/// One payload preview.
#[derive(Debug, Clone, PartialEq)]
pub struct Preview {
    /// At most [`MAX_PREVIEW_BYTES`] bytes of display text.
    pub text: String,
    /// Whether the text was cut.
    pub truncated: bool,
}

/// A span's input and output previews (`None` where the payload is null or
/// absent).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SpanPreviews {
    pub input: Option<Preview>,
    pub output: Option<Preview>,
}

impl SpanPreviews {
    /// Previews of a span's payloads; see [`make_preview`].
    pub fn of_span(span: &crate::span::Span) -> Self {
        Self {
            input: make_preview(span.input.as_ref()),
            output: make_preview(span.output.as_ref()),
        }
    }
}

/// One score name's statistics over a trace's spans.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScoreStat {
    /// Dictionary id of the score name.
    pub name: u32,
    pub min: f64,
    /// The trace's value for this score (filters and sort).
    pub max: f64,
    /// Number of span scores with this name.
    pub count: u32,
}

/// One span's search fields, owned. The table stores the same values as
/// columns; [`SummaryTable::span_row`] reads one back.
#[derive(Debug, Clone, PartialEq)]
pub struct SpanRow {
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    /// See [`span_type_name`].
    pub span_type: String,
    pub status: Status,
    pub start_ns: i64,
    pub end_ns: Option<i64>,
    pub model: Option<String>,
    pub tags: Vec<String>,
    pub cost_usd: Option<f64>,
    /// tokens.total.
    pub tokens: Option<u64>,
    /// (name, value) in span order.
    pub scores: Vec<(String, f64)>,
    /// The span's error text.
    pub error: Option<String>,
    /// Previews, kept for root candidates; `None` when not computed.
    pub previews: Option<SpanPreviews>,
}

impl SpanRow {
    /// The search fields of a span, with or without its previews.
    pub fn from_span(
        span: &crate::span::Span,
        with_previews: bool,
    ) -> Result<Self, TraceSummaryError> {
        let (start_ns, end_ns) = build::span_times(span)?;
        Ok(Self {
            span_id: span.span_id.clone(),
            parent_span_id: span.parent_span_id.clone(),
            name: span.name.clone(),
            span_type: span_type_name(&span.span_type).into_owned(),
            status: Status::from_span(&span.status),
            start_ns,
            end_ns,
            model: span.model.clone(),
            tags: span.tags.clone(),
            cost_usd: span.cost_usd,
            tokens: span.tokens.as_ref().map(|tokens| u64::from(tokens.total)),
            scores: span
                .scores
                .iter()
                .map(|score| (score.name.clone(), score.value))
                .collect(),
            error: span.error.clone(),
            previews: with_previews.then(|| SpanPreviews::of_span(span)),
        })
    }
}

/// The root span of a trace as the search response shows it.
#[derive(Debug, Clone, PartialEq)]
pub struct RootSpan {
    pub span_id: String,
    pub name: String,
    pub span_type: String,
    /// The root span's own status.
    pub status: Status,
    pub start_ns: i64,
    pub end_ns: Option<i64>,
    /// root.end − root.start, saturating at the i64 bounds; `None` if unfinished.
    pub duration_ns: Option<i64>,
    /// `None` only when the previews were not computed for this span.
    pub previews: Option<SpanPreviews>,
}

/// Score statistics with the name spelled out.
#[derive(Debug, Clone, PartialEq)]
pub struct ScoreSummary {
    pub name: String,
    pub min: f64,
    pub max: f64,
    pub count: u32,
}

/// The first error of a trace.
#[derive(Debug, Clone, PartialEq)]
pub struct FirstError {
    pub span_id: String,
    pub name: String,
    /// The error text, or `None` when the span has only an error status.
    pub message: Option<String>,
}

/// Every derived value of one trace, owned. See the module docs for the
/// definitions.
#[derive(Debug, Clone, PartialEq)]
pub struct TraceRow {
    pub trace_id: String,
    pub root: RootSpan,
    pub start_ns: i64,
    pub end_ns: Option<i64>,
    pub duration_ns: Option<i64>,
    pub status: Status,
    pub span_count: u32,
    pub error_count: u32,
    pub tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub models: Vec<String>,
    pub tags: Vec<String>,
    pub span_types: Vec<String>,
    /// Sorted by name.
    pub scores: Vec<ScoreSummary>,
    pub first_error: Option<FirstError>,
}

impl TraceRow {
    /// Derives a trace's values from owned span rows (duplicates by span_id:
    /// the later row wins). Returns `None` for an empty slice.
    pub fn from_span_rows(
        trace_id: &str,
        rows: &[SpanRow],
    ) -> Result<Option<Self>, TraceSummaryError> {
        let mut builder = SummaryBuilder::new();
        for row in rows {
            builder.push_row(trace_id, row)?;
        }
        let table = builder.finish()?;
        Ok((!table.traces.trace_id.is_empty()).then(|| table.trace_row(0)))
    }
}

/// Span columns, indexed by span ordinal.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SpanColumns {
    pub span_id: StrColumn,
    pub parent_span_id: OptStrColumn,
    /// Trace ordinal of every span.
    pub trace: Vec<u32>,
    /// Dictionary id of the span name.
    pub name: Vec<u32>,
    /// Dictionary id of the span type string.
    pub span_type: Vec<u32>,
    /// Dictionary id of the model, or [`NO_ID`].
    pub model: Vec<u32>,
    pub status: Vec<Status>,
    pub start_ns: Vec<i64>,
    pub end_ns: Vec<Option<i64>>,
    pub cost_usd: Vec<Option<f64>>,
    /// tokens.total.
    pub tokens: Vec<Option<u64>>,
    /// Dictionary ids of the tags, in span order.
    pub tags: ListColumn<u32>,
    /// (dictionary id of the score name, value), in span order.
    pub scores: ListColumn<(u32, f64)>,
    /// Error text.
    pub error: OptStrColumn,
    /// Parent is null, or the parent is not a span of the same trace in this
    /// table.
    pub root_candidate: Vec<bool>,
}

/// Trace columns, indexed by trace ordinal. See the module docs for the
/// definitions.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TraceColumns {
    pub trace_id: StrColumn,
    /// Span ordinals of the trace's live spans (after dropping duplicate
    /// span_ids), sorted by (start_ns, span_id).
    pub spans: ListColumn<u32>,
    /// Span ordinal of the root span.
    pub root: Vec<u32>,
    pub start_ns: Vec<i64>,
    pub end_ns: Vec<Option<i64>>,
    pub status: Vec<Status>,
    pub span_count: Vec<u32>,
    pub error_count: Vec<u32>,
    pub tokens: Vec<Option<u64>>,
    pub cost_usd: Vec<Option<f64>>,
    /// Dictionary ids, sorted by their strings.
    pub models: ListColumn<u32>,
    /// Dictionary ids, sorted by their strings.
    pub tags: ListColumn<u32>,
    /// Dictionary ids, sorted by their strings.
    pub span_types: ListColumn<u32>,
    /// Sorted by name string.
    pub scores: ListColumn<ScoreStat>,
    /// Span ordinal of the first error span.
    pub first_error: Vec<Option<u32>>,
}

/// One layer's spans and traces as columns; see the module docs.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SummaryTable {
    /// Interned names, models, tags, span types and score names.
    pub dict: Dict,
    pub spans: SpanColumns,
    pub traces: TraceColumns,
    /// Span ordinals that carry previews, ascending.
    preview_spans: Vec<u32>,
    /// Previews for `preview_spans`, same order.
    preview_values: Vec<SpanPreviews>,
    /// Trace ordinals sorted by trace_id, for lookups.
    by_trace_id: Vec<u32>,
}

/// One layer's copy of one trace: a table and the trace ordinal in it.
#[derive(Debug, Clone, Copy)]
pub struct TracePart<'a> {
    pub table: &'a SummaryTable,
    pub trace: u32,
}

impl SummaryTable {
    /// Builds a table from spans in segment order. Span ordinal `i` is
    /// `spans[i]`; traces are numbered in order of first appearance.
    /// Previews are computed for root candidates and for each trace's
    /// earliest span.
    pub fn from_spans(spans: &[crate::span::Span]) -> Result<Self, TraceSummaryError> {
        build::from_spans(spans)
    }

    /// Builds a table from whole traces; the span order is the traces' spans
    /// flattened in order, which is the segment order compaction writes.
    pub fn from_traces(traces: &[crate::span::Trace]) -> Result<Self, TraceSummaryError> {
        let spans: Vec<&crate::span::Span> =
            traces.iter().flat_map(|trace| trace.spans.iter()).collect();
        build::from_span_refs(&spans)
    }

    /// [`SummaryTable::from_spans`] over borrowed spans, for callers that
    /// hold spans behind pointers and should not clone payloads.
    pub fn from_span_refs(spans: &[&crate::span::Span]) -> Result<Self, TraceSummaryError> {
        build::from_span_refs(spans)
    }

    /// Merges copies of traces from several layers. `parts` are in
    /// precedence order, oldest first: for one span_id in one trace the last
    /// part wins. Parts of the same trace_id become one trace (in order of
    /// first appearance) and every derived value is recomputed from the
    /// merged spans, so nothing is counted twice. Deleted traces must be
    /// left out by the caller.
    pub fn merge(parts: &[TracePart<'_>]) -> Result<Self, TraceSummaryError> {
        build::merge(parts)
    }

    /// Number of traces.
    pub fn trace_count(&self) -> usize {
        self.traces.trace_id.len()
    }

    /// Number of span rows (including duplicates that lost to a later copy).
    pub fn span_count(&self) -> usize {
        self.spans.span_id.len()
    }

    /// Trace ordinal for a trace_id.
    pub fn find_trace(&self, trace_id: &str) -> Option<u32> {
        let found = self
            .by_trace_id
            .binary_search_by(|ordinal| self.traces.trace_id.get(*ordinal as usize).cmp(trace_id))
            .ok()?;
        self.by_trace_id.get(found).copied()
    }

    /// Span ordinals of a trace's live spans, sorted by (start_ns, span_id).
    pub fn trace_spans(&self, trace: u32) -> &[u32] {
        self.traces.spans.get(trace as usize)
    }

    /// Previews of a span, or `None` when they were not computed.
    pub fn previews(&self, span: u32) -> Option<&SpanPreviews> {
        let found = self.preview_spans.binary_search(&span).ok()?;
        self.preview_values.get(found)
    }

    /// Trace duration in nanoseconds (end − start), saturating at the i64
    /// bounds; `None` if unfinished.
    pub fn trace_duration_ns(&self, trace: u32) -> Option<i64> {
        let index = trace as usize;
        let end = (*self.traces.end_ns.get(index)?)?;
        Some(end.saturating_sub(*self.traces.start_ns.get(index)?))
    }

    /// Span duration in nanoseconds (end − start), saturating at the i64
    /// bounds; `None` if unfinished.
    pub fn span_duration_ns(&self, span: u32) -> Option<i64> {
        let index = span as usize;
        let end = (*self.spans.end_ns.get(index)?)?;
        Some(end.saturating_sub(*self.spans.start_ns.get(index)?))
    }

    /// A trace's value for score `name_id` (the max over its spans).
    pub fn trace_score(&self, trace: u32, name_id: u32) -> Option<f64> {
        self.traces
            .scores
            .get(trace as usize)
            .iter()
            .find(|stat| stat.name == name_id)
            .map(|stat| stat.max)
    }

    /// One span's fields as an owned row.
    pub fn span_row(&self, span: u32) -> SpanRow {
        build::span_row(self, span)
    }

    /// One trace's derived values as an owned row.
    pub fn trace_row(&self, trace: u32) -> TraceRow {
        build::trace_row(self, trace)
    }

    /// Approximate heap bytes held by the table.
    pub fn heap_bytes(&self) -> usize {
        build::heap_bytes(self)
    }

    /// Encodes the table: magic, version, a Zstd-compressed body, and a
    /// trailing CRC32 over every preceding byte.
    pub fn encode(&self) -> Result<Vec<u8>, TraceSummaryError> {
        codec::encode(self)
    }

    /// Decodes and validates a table written by [`SummaryTable::encode`].
    pub fn decode(bytes: &[u8]) -> Result<Self, TraceSummaryError> {
        codec::decode(bytes)
    }
}
