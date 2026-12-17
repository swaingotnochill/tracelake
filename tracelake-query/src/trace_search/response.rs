//! The JSON body `POST /v1/traces/search` answers with.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use tracelake_core::TraceRow;
use tracelake_core::trace_summary::{Preview, duration_ms};

/// Largest total a response states exactly; above it the total is capped
/// and `total_capped` is set ("10000+").
pub const TOTAL_CAP: usize = 10_000;

/// One page of search results.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SearchResponse {
    /// The page, in the requested order.
    pub traces: Vec<TraceResult>,
    /// Cursor for the next page; `None` when this page ends the results.
    pub next_cursor: Option<String>,
    /// Number of matching traces, at most [`TOTAL_CAP`].
    pub total: usize,
    /// Whether more than [`TOTAL_CAP`] traces match.
    pub total_capped: bool,
    /// Segments in the namespace's manifest.
    pub segments_total: usize,
    /// Segments the manifest statistics ruled out without reading them.
    pub segments_pruned: usize,
    /// Segments whose summaries were searched.
    pub segments_examined: usize,
    /// Traces with spans in the hot store.
    pub hot_traces: usize,
}

/// One matching trace.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TraceResult {
    pub trace_id: String,
    /// Earliest span start, RFC 3339.
    pub start_time: String,
    /// Latest span end, RFC 3339; `None` when no span has ended.
    pub end_time: Option<String>,
    /// `end_time - start_time` in milliseconds.
    pub duration_ms: Option<f64>,
    /// Worst span status.
    pub status: &'static str,
    pub span_count: u32,
    pub error_count: u32,
    /// Sum of span token totals.
    pub tokens: Option<u64>,
    /// Sum of span costs.
    pub cost_usd: Option<f64>,
    pub models: Vec<String>,
    pub tags: Vec<String>,
    pub span_types: Vec<String>,
    pub scores: Vec<ScoreResult>,
    pub first_error: Option<ErrorResult>,
    pub root: RootResult,
}

/// Statistics of one score name over a trace's spans.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ScoreResult {
    pub name: String,
    pub min: f64,
    pub max: f64,
    pub count: u32,
}

/// The earliest span with an error status or error text.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ErrorResult {
    pub span_id: String,
    pub name: String,
    pub message: Option<String>,
}

/// The root span with its payload previews.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RootResult {
    pub span_id: String,
    pub name: String,
    pub span_type: String,
    pub status: &'static str,
    pub start_time: String,
    pub end_time: Option<String>,
    pub duration_ms: Option<f64>,
    /// At most 512 bytes of the input as text.
    pub input_preview: Option<String>,
    pub input_truncated: bool,
    /// At most 512 bytes of the output as text.
    pub output_preview: Option<String>,
    pub output_truncated: bool,
}

/// Formats UNIX nanoseconds as RFC 3339 UTC with nanosecond precision when
/// needed.
pub fn format_time(nanos: i64) -> String {
    DateTime::<Utc>::from_timestamp_nanos(nanos).to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn preview_parts(preview: Option<&Preview>) -> (Option<String>, bool) {
    match preview {
        Some(preview) => (Some(preview.text.clone()), preview.truncated),
        None => (None, false),
    }
}

impl From<TraceRow> for TraceResult {
    fn from(row: TraceRow) -> Self {
        let previews = row.root.previews.unwrap_or_default();
        let (input_preview, input_truncated) = preview_parts(previews.input.as_ref());
        let (output_preview, output_truncated) = preview_parts(previews.output.as_ref());
        let root = RootResult {
            span_id: row.root.span_id,
            name: row.root.name,
            span_type: row.root.span_type,
            status: row.root.status.as_str(),
            start_time: format_time(row.root.start_ns),
            end_time: row.root.end_ns.map(format_time),
            duration_ms: row.root.duration_ns.map(duration_ms),
            input_preview,
            input_truncated,
            output_preview,
            output_truncated,
        };
        TraceResult {
            trace_id: row.trace_id,
            start_time: format_time(row.start_ns),
            end_time: row.end_ns.map(format_time),
            duration_ms: row.duration_ns.map(duration_ms),
            status: row.status.as_str(),
            span_count: row.span_count,
            error_count: row.error_count,
            tokens: row.tokens,
            cost_usd: row.cost_usd,
            models: row.models,
            tags: row.tags,
            span_types: row.span_types,
            scores: row
                .scores
                .into_iter()
                .map(|score| ScoreResult {
                    name: score.name,
                    min: score.min,
                    max: score.max,
                    count: score.count,
                })
                .collect(),
            first_error: row.first_error.map(|error| ErrorResult {
                span_id: error.span_id,
                name: error.name,
                message: error.message,
            }),
            root,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_rfc3339_utc() {
        assert_eq!(format_time(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_time(1_500_000), "1970-01-01T00:00:00.001500Z");
    }
}
