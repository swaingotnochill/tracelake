//! Measures trace summaries over a generated `spans.jsonl` (spans grouped by
//! trace, as tracelake-gen writes them): build, encode and decode time and
//! encoded size per compaction-sized segment; merge of every segment into one
//! table; and, in a fresh process, decode time and memory of that table.
//!
//! ```text
//! cargo run --release -p tracelake-core --example trace_summary_bench -- SPANS.jsonl [SEGMENT_SPANS]
//! cargo run --release -p tracelake-core --example trace_summary_bench -- SPANS.jsonl.summary
//! ```

use std::io::BufRead;
use std::time::{Duration, Instant};
use tracelake_core::{Span, SummaryTable, TracePart};

/// The server's default segment size (TRACELAKE_COMPACT_MAX_SPANS).
const DEFAULT_SEGMENT_SPANS: usize = 100_000;

const MIB: f64 = 1_048_576.0;

type BenchResult<T> = Result<T, Box<dyn std::error::Error>>;

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find(|line| line.starts_with("VmRSS:"))
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|value| value.parse().ok())
        })
        .unwrap_or(0)
}

/// Totals over every segment.
#[derive(Default)]
struct SegmentTotals {
    count: usize,
    spans: usize,
    build: Duration,
    encode: Duration,
    decode: Duration,
    bytes: usize,
}

impl SegmentTotals {
    fn add(&mut self, spans: &[Span]) -> BenchResult<SummaryTable> {
        let started = Instant::now();
        let table = SummaryTable::from_spans(spans)?;
        self.build += started.elapsed();
        let started = Instant::now();
        let encoded = table.encode()?;
        self.encode += started.elapsed();
        let started = Instant::now();
        SummaryTable::decode(&encoded)?;
        self.decode += started.elapsed();
        self.bytes += encoded.len();
        self.count += 1;
        self.spans += spans.len();
        Ok(table)
    }
}

/// Reads spans and cuts a segment at the first trace boundary at or past
/// `segment_spans`.
fn build_segments(
    path: &str,
    segment_spans: usize,
) -> BenchResult<(SegmentTotals, Vec<SummaryTable>)> {
    let file = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut totals = SegmentTotals::default();
    let mut tables = Vec::new();
    let mut pending: Vec<Span> = Vec::new();
    for line in file.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let span: Span = serde_json::from_str(&line)?;
        let boundary = pending
            .last()
            .is_some_and(|last| last.trace_id != span.trace_id);
        if boundary && pending.len() >= segment_spans {
            tables.push(totals.add(&pending)?);
            pending.clear();
        }
        pending.push(span);
    }
    if !pending.is_empty() {
        tables.push(totals.add(&pending)?);
    }
    Ok((totals, tables))
}

fn main() -> BenchResult<()> {
    let args: Vec<String> = std::env::args().collect();
    let path = args
        .get(1)
        .ok_or("usage: trace_summary_bench SPANS.jsonl [SEGMENT_SPANS] | FILE.summary")?;
    if path.ends_with(".summary") {
        return decode_file(path);
    }
    let segment_spans = match args.get(2) {
        Some(value) => value.parse()?,
        None => DEFAULT_SEGMENT_SPANS,
    };

    let started = Instant::now();
    let (totals, tables) = build_segments(path, segment_spans)?;
    println!(
        "{} segments, {} spans (read+parse+all below {:?}): build {:?}, encode {:?}, decode {:?}, {} bytes",
        totals.count,
        totals.spans,
        started.elapsed(),
        totals.build,
        totals.encode,
        totals.decode,
        totals.bytes
    );

    let parts: Vec<TracePart<'_>> = tables
        .iter()
        .flat_map(|table| {
            (0..table.trace_count() as u32).map(move |trace| TracePart { table, trace })
        })
        .collect();
    let started = Instant::now();
    let merged = SummaryTable::merge(&parts)?;
    let merge = started.elapsed();
    let started = Instant::now();
    let bytes = merged.encode()?;
    let encode = started.elapsed();
    println!(
        "one table of {} traces, {} spans: merge {merge:?}, encode {encode:?}, {} bytes ({:.1} B/trace)",
        merged.trace_count(),
        merged.span_count(),
        bytes.len(),
        bytes.len() as f64 / merged.trace_count() as f64
    );
    let out = format!("{path}.summary");
    std::fs::write(&out, &bytes)?;
    println!("wrote {out}; run again with it to measure decoding in a fresh process");
    Ok(())
}

/// Decodes one summary file in a fresh process and reports time and memory.
fn decode_file(path: &str) -> BenchResult<()> {
    let bytes = std::fs::read(path)?;
    let before = rss_kib();
    let started = Instant::now();
    let decoded = SummaryTable::decode(&bytes)?;
    let decode = started.elapsed();
    drop(bytes);
    let after = rss_kib();
    let (mut previews, mut preview_bytes) = (0usize, 0usize);
    for span in 0..decoded.span_count() as u32 {
        if let Some(found) = decoded.previews(span) {
            previews += 1;
            preview_bytes += found.input.as_ref().map_or(0, |p| p.text.len())
                + found.output.as_ref().map_or(0, |p| p.text.len());
        }
    }
    println!(
        "previews: {previews} spans, {:.1} MiB of text; dictionary: {} strings",
        preview_bytes as f64 / MIB,
        decoded.dict.len()
    );
    println!(
        "decode {} traces, {} spans: {decode:?}; heap estimate {:.1} MiB; RSS {:.1} -> {:.1} MiB",
        decoded.trace_count(),
        decoded.span_count(),
        decoded.heap_bytes() as f64 / MIB,
        before as f64 / 1024.0,
        after as f64 / 1024.0,
    );
    Ok(())
}
