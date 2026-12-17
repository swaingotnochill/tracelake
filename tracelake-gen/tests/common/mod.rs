//! Helpers shared by the integration tests.
#![allow(dead_code)]

use std::collections::HashMap;
use std::path::Path;
use tracelake_core::Span;
use tracelake_gen::{GenConfig, Manifest, OutputConfig, write_output};

/// Writes a run into a fresh temporary directory.
pub fn write(
    config: &GenConfig,
    tweak: impl FnOnce(&mut OutputConfig),
) -> (tempfile::TempDir, Manifest) {
    let dir = tempfile::tempdir().expect("temp dir");
    let mut output = OutputConfig::new(dir.path().join("out"));
    tweak(&mut output);
    let manifest = write_output(config, &output).expect("generator writes");
    (dir, manifest)
}

/// Every file in `dir`, sorted by name, with its bytes.
pub fn files(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .expect("read dir")
        .map(|entry| {
            let entry = entry.expect("dir entry");
            let name = entry.file_name().to_string_lossy().to_string();
            (name, std::fs::read(entry.path()).expect("read file"))
        })
        .collect();
    files.sort();
    files
}

/// All spans of all on-time batch files, in file order.
pub fn batch_spans(dir: &Path) -> Vec<Span> {
    prefixed_spans(dir, "batch-")
}

/// All spans of the batch files whose names start with `prefix`, in file order.
pub fn prefixed_spans(dir: &Path, prefix: &str) -> Vec<Span> {
    #[derive(serde::Deserialize)]
    struct Body {
        spans: Vec<Span>,
    }
    files(dir)
        .into_iter()
        .filter(|(name, _)| name.starts_with(prefix))
        .flat_map(|(_, bytes)| {
            serde_json::from_slice::<Body>(&bytes)
                .expect("batch is a spans body")
                .spans
        })
        .collect()
}

/// Spans grouped by trace id, each group in file order.
pub fn by_trace(spans: &[Span]) -> HashMap<String, Vec<Span>> {
    let mut traces: HashMap<String, Vec<Span>> = HashMap::new();
    for span in spans {
        traces
            .entry(span.trace_id.clone())
            .or_default()
            .push(span.clone());
    }
    traces
}

/// 64-bit FNV-1a, enough to pin output bytes in a test.
pub fn fnv1a(bytes: &[u8], mut hash: u64) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
    hash
}
