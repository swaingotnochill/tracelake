//! Writes generated spans as `POST /v1/spans` batch files plus a manifest.

use crate::config::{GenConfig, OutputConfig, SERVER_MAX_REQUEST_BYTES};
use crate::error::GenError;
use crate::generate::{GeneratedTrace, Generator, TwinInfo, TwinRole};
use crate::rng::Rng;
use serde::Serialize;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use tracelake_core::{Span, SpanStatus};

/// Name of the manifest written next to the batches.
pub const MANIFEST_FILE: &str = "manifest.json";
const BATCH_PREFIX: &str = "batch-";
const BATCH_SUFFIX: &str = ".json";
const BATCH_OPEN: &[u8] = b"{\"spans\":[";
const BATCH_CLOSE: &[u8] = b"]}\n";
const STREAM_SHUFFLE: u64 = 4;
const STREAM_LATE: u64 = 6;
const LATE_PREFIX: &str = "late-";
/// Name of the JSONL export.
pub const JSONL_FILE: &str = "spans.jsonl";
const COST_ROUNDING: f64 = 1_000_000.0;

/// One written batch file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BatchInfo {
    pub file: String,
    pub spans: usize,
    pub bytes: usize,
}

/// Totals over everything written.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Counts {
    pub traces: usize,
    pub spans: usize,
    pub traces_by_shape: BTreeMap<String, usize>,
    pub spans_by_status: BTreeMap<String, usize>,
    /// Traces that stopped at a failed step (their root span has status error).
    pub failed_traces: usize,
    pub slow_tool_spans: usize,
    /// Step attempts that timed out and were retried.
    pub retried_steps: usize,
    pub spans_with_scores: usize,
    /// Spans in the late batches.
    pub late_spans: usize,
    pub total_tokens: u64,
    pub total_cost_usd: f64,
}

impl Counts {
    /// Adds one trace.
    pub fn add(&mut self, generated: &GeneratedTrace) {
        self.traces += 1;
        self.spans += generated.trace.spans.len();
        *self
            .traces_by_shape
            .entry(generated.shape.name().to_string())
            .or_default() += 1;
        self.failed_traces += usize::from(generated.failure.is_some());
        self.slow_tool_spans += generated.slow_tool_spans;
        self.retried_steps += generated.retries;
        for span in &generated.trace.spans {
            *self
                .spans_by_status
                .entry(status_name(&span.status).to_string())
                .or_default() += 1;
            self.spans_with_scores += usize::from(!span.scores.is_empty());
            self.total_tokens += span
                .tokens
                .as_ref()
                .map_or(0, |tokens| u64::from(tokens.total));
            self.total_cost_usd += span.cost_usd.unwrap_or(0.0);
        }
    }

    fn round_cost(&mut self) {
        self.total_cost_usd = (self.total_cost_usd * COST_ROUNDING).round() / COST_ROUNDING;
    }
}

/// The output settings that change the bytes (the directory does not).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OutputSettings {
    pub out_of_order: bool,
    pub shuffle_window: usize,
    pub batch_spans: usize,
    pub batch_bytes: usize,
    pub jsonl: bool,
    pub late_rate: f64,
}

/// The JSONL export: one span per line, in generation order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JsonlInfo {
    pub file: String,
    pub spans: usize,
    pub bytes: usize,
}

/// Everything needed to reproduce and check a run. Written as `manifest.json`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Manifest {
    pub generator: String,
    pub config: GenConfig,
    pub output: OutputSettings,
    pub counts: Counts,
    pub twins: Vec<TwinInfo>,
    /// Post these first.
    pub batches: Vec<BatchInfo>,
    /// Post these after `POST /v1/compact`; empty unless `--late-rate` is set.
    pub late_batches: Vec<BatchInfo>,
    /// The JSONL export, unless `--no-jsonl`.
    pub jsonl: Option<JsonlInfo>,
}

/// Generates every trace and writes the batches, the JSONL export, and the manifest.
pub fn write_output(config: &GenConfig, output: &OutputConfig) -> Result<Manifest, GenError> {
    config.validate()?;
    output.validate()?;
    prepare_dir(&output.out_dir, output.force)?;
    let mut sinks = Sinks::new(config.seed, output)?;
    let mut counts = Counts::default();
    let mut twins = Vec::new();
    for generated in Generator::new(config) {
        counts.add(&generated);
        if let Some((TwinRole::Baseline, info)) = &generated.twin {
            twins.push(info.clone());
        }
        for span in generated.trace.spans {
            sinks.push(span)?;
        }
    }
    let Written {
        batches,
        late_batches,
        jsonl,
    } = sinks.finish()?;
    counts.late_spans = late_batches.iter().map(|batch| batch.spans).sum();
    counts.round_cost();
    let manifest = Manifest {
        generator: concat!("tracelake-gen ", env!("CARGO_PKG_VERSION")).to_string(),
        config: config.clone(),
        output: OutputSettings {
            out_of_order: output.out_of_order,
            shuffle_window: output.shuffle_window,
            batch_spans: output.batch_spans,
            batch_bytes: output.batch_bytes,
            jsonl: output.jsonl,
            late_rate: output.late_rate,
        },
        counts,
        twins,
        batches,
        late_batches,
        jsonl,
    };
    write_manifest(&output.out_dir, &manifest)?;
    Ok(manifest)
}

fn write_manifest(dir: &Path, manifest: &Manifest) -> Result<(), GenError> {
    let mut bytes = serde_json::to_vec_pretty(manifest).map_err(|source| GenError::Json {
        context: MANIFEST_FILE.to_string(),
        source,
    })?;
    bytes.push(b'\n');
    let path = dir.join(MANIFEST_FILE);
    std::fs::write(&path, bytes).map_err(|source| GenError::io(path, source))
}

/// What the sinks wrote: on-time batches, late batches, and the JSONL export.
struct Written {
    batches: Vec<BatchInfo>,
    late_batches: Vec<BatchInfo>,
    jsonl: Option<JsonlInfo>,
}

/// Where spans go: the JSONL export in generation order, then (after the optional
/// shuffle) the on-time batches or the late batches.
struct Sinks {
    seed: u64,
    late_rate: f64,
    jsonl: Option<JsonlWriter>,
    shuffler: Option<Shuffler>,
    batches: BatchWriter,
    late: BatchWriter,
}

impl Sinks {
    fn new(seed: u64, output: &OutputConfig) -> Result<Self, GenError> {
        let jsonl = match output.jsonl {
            true => Some(JsonlWriter::create(&output.out_dir.join(JSONL_FILE))?),
            false => None,
        };
        Ok(Self {
            seed,
            late_rate: output.late_rate,
            jsonl,
            shuffler: output
                .out_of_order
                .then(|| Shuffler::new(seed, output.shuffle_window)),
            batches: BatchWriter::new(output, BATCH_PREFIX),
            late: BatchWriter::new(output, LATE_PREFIX),
        })
    }

    fn push(&mut self, span: Span) -> Result<(), GenError> {
        if let Some(jsonl) = self.jsonl.as_mut() {
            jsonl.write(&span)?;
        }
        let ready = match self.shuffler.as_mut() {
            Some(shuffler) => shuffler.push(span),
            None => vec![span],
        };
        ready.into_iter().try_for_each(|span| self.route(&span))
    }

    fn route(&mut self, span: &Span) -> Result<(), GenError> {
        if is_late(self.seed, self.late_rate, span) {
            self.late.push(span)
        } else {
            self.batches.push(span)
        }
    }

    fn finish(mut self) -> Result<Written, GenError> {
        for span in self
            .shuffler
            .take()
            .map(Shuffler::drain)
            .unwrap_or_default()
        {
            self.route(&span)?;
        }
        let jsonl = self.jsonl.map(JsonlWriter::finish).transpose()?;
        Ok(Written {
            batches: self.batches.finish()?,
            late_batches: self.late.finish()?,
            jsonl,
        })
    }
}

/// Whether a span is held back for after compaction. Decided by the span's own
/// ids, so the same spans are late with or without `--out-of-order`.
pub fn is_late(seed: u64, late_rate: f64, span: &Span) -> bool {
    if late_rate <= 0.0 {
        return false;
    }
    let key = format!("{}/{}", span.trace_id, span.span_id);
    Rng::keyed(seed, STREAM_LATE, &key).chance(late_rate)
}

/// Writes `spans.jsonl`.
struct JsonlWriter {
    path: PathBuf,
    file: std::io::BufWriter<std::fs::File>,
    spans: usize,
    bytes: usize,
}

impl JsonlWriter {
    fn create(path: &Path) -> Result<Self, GenError> {
        let file = std::fs::File::create(path).map_err(|source| GenError::io(path, source))?;
        Ok(Self {
            path: path.to_path_buf(),
            file: std::io::BufWriter::new(file),
            spans: 0,
            bytes: 0,
        })
    }

    fn write(&mut self, span: &Span) -> Result<(), GenError> {
        let mut line = encode(span)?;
        line.push(b'\n');
        self.file
            .write_all(&line)
            .map_err(|source| GenError::io(&self.path, source))?;
        self.spans += 1;
        self.bytes += line.len();
        Ok(())
    }

    fn finish(mut self) -> Result<JsonlInfo, GenError> {
        self.file
            .flush()
            .map_err(|source| GenError::io(&self.path, source))?;
        Ok(JsonlInfo {
            file: JSONL_FILE.to_string(),
            spans: self.spans,
            bytes: self.bytes,
        })
    }
}

fn encode(span: &Span) -> Result<Vec<u8>, GenError> {
    serde_json::to_vec(span).map_err(|source| GenError::Json {
        context: format!("span {}/{}", span.trace_id, span.span_id),
        source,
    })
}

/// Creates the directory, or clears earlier generator output from it when `force` is set.
/// Files the generator did not write are left alone.
fn prepare_dir(dir: &Path, force: bool) -> Result<(), GenError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return std::fs::create_dir_all(dir).map_err(|source| GenError::io(dir, source));
        }
        Err(source) => return Err(GenError::io(dir, source)),
    };
    let mut earlier: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| GenError::io(dir, source))?;
        if is_generator_file(&entry.file_name().to_string_lossy()) {
            earlier.push(entry.path());
        }
    }
    if !earlier.is_empty() && !force {
        return Err(GenError::OutputNotEmpty {
            path: dir.to_path_buf(),
        });
    }
    for path in earlier {
        std::fs::remove_file(&path).map_err(|source| GenError::io(path, source))?;
    }
    Ok(())
}

fn is_generator_file(name: &str) -> bool {
    let batch = [BATCH_PREFIX, LATE_PREFIX]
        .iter()
        .any(|prefix| name.starts_with(prefix))
        && name.ends_with(BATCH_SUFFIX);
    name == MANIFEST_FILE || name == JSONL_FILE || batch
}

fn status_name(status: &SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Error => "error",
        SpanStatus::Timeout => "timeout",
    }
}

/// Cuts the span stream into `{"spans": [...]}` files within the span and byte limits.
struct BatchWriter {
    dir: PathBuf,
    prefix: &'static str,
    batch_spans: usize,
    batch_bytes: usize,
    buffer: Vec<u8>,
    count: usize,
    batches: Vec<BatchInfo>,
}

impl BatchWriter {
    fn new(output: &OutputConfig, prefix: &'static str) -> Self {
        Self {
            dir: output.out_dir.clone(),
            prefix,
            batch_spans: output.batch_spans,
            batch_bytes: output.batch_bytes,
            buffer: Vec::new(),
            count: 0,
            batches: Vec::new(),
        }
    }

    fn push(&mut self, span: &Span) -> Result<(), GenError> {
        let encoded = encode(span)?;
        let alone = BATCH_OPEN.len() + encoded.len() + BATCH_CLOSE.len();
        if alone > SERVER_MAX_REQUEST_BYTES {
            return Err(GenError::invalid_setting(
                "span size",
                format!(
                    "span {}/{} needs {alone} bytes, over the server's request limit",
                    span.trace_id, span.span_id
                ),
            ));
        }
        // A span larger than the budget gets a batch of its own.
        let size_after = self.buffer.len() + 1 + encoded.len() + BATCH_CLOSE.len();
        if self.count > 0 && (self.count == self.batch_spans || size_after > self.batch_bytes) {
            self.flush()?;
        }
        if self.count == 0 {
            self.buffer.extend_from_slice(BATCH_OPEN);
        } else {
            self.buffer.push(b',');
        }
        self.buffer.extend_from_slice(&encoded);
        self.count += 1;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), GenError> {
        self.buffer.extend_from_slice(BATCH_CLOSE);
        let file = format!("{}{:06}{BATCH_SUFFIX}", self.prefix, self.batches.len() + 1);
        let path = self.dir.join(&file);
        std::fs::write(&path, &self.buffer).map_err(|source| GenError::io(path, source))?;
        self.batches.push(BatchInfo {
            file,
            spans: self.count,
            bytes: self.buffer.len(),
        });
        self.buffer.clear();
        self.count = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<BatchInfo>, GenError> {
        if self.count > 0 {
            self.flush()?;
        }
        Ok(self.batches)
    }
}

/// Seeded shuffle with bounded displacement: each span gets the sort key
/// `position + random(0..window)`, so no span moves `window` places or more
/// from its in-order position. Spans of one trace spread across batches,
/// interleave with other traces, and children can arrive before their parents.
#[derive(Debug)]
pub struct Shuffler {
    rng: Rng,
    window: u64,
    position: u64,
    pending: BTreeMap<(u64, u64), Span>,
}

impl Shuffler {
    /// A shuffler with the given window (at least 1; 1 keeps the order).
    pub fn new(seed: u64, window: usize) -> Self {
        Self {
            rng: Rng::derive(seed, STREAM_SHUFFLE, 0),
            window: (window as u64).max(1),
            position: 0,
            pending: BTreeMap::new(),
        }
    }

    /// Takes the next span in order; returns the spans that can be emitted now.
    pub fn push(&mut self, span: Span) -> Vec<Span> {
        let key = self.position + self.rng.below(self.window);
        self.pending.insert((key, self.position), span);
        self.position += 1;
        // Spans still to come get keys of at least `self.position`.
        let mut ready = Vec::new();
        while let Some(entry) = self.pending.first_entry() {
            if entry.key().0 >= self.position {
                break;
            }
            ready.push(entry.remove());
        }
        ready
    }

    /// Emits the spans still held back, in key order.
    pub fn drain(self) -> Vec<Span> {
        self.pending.into_values().collect()
    }
}
