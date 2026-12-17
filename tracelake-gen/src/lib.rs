//! Deterministic synthetic traces for TraceLake tests, benchmarks, and demos.
//!
//! Three agent shapes (support, coding, RAG) with knobs for tree depth and
//! fan-out, payload size, error, timeout, and slow-tool rates, a priced model
//! mix, tags, scores, and custom attributes. Twin pairs share one seed and
//! differ from the step where one twin fails. Output is a directory of
//! `POST /v1/spans` bodies; equal seeds and settings give identical bytes.
//!
//! ```no_run
//! use tracelake_gen::{GenConfig, OutputConfig, write_output};
//!
//! let config = GenConfig { traces: 10, ..GenConfig::default() };
//! let manifest = write_output(&config, &OutputConfig::new("out".into())).expect("written");
//! println!("{} spans", manifest.counts.spans);
//! ```

mod builder;
pub mod cli;
mod config;
mod error;
mod generate;
mod output;
mod pricing;
mod rng;
mod shapes;
mod text;

pub use builder::{FailureInfo, RETRY_SPAN_SUFFIX, RetryInfo};
pub use config::{
    DEFAULT_BATCH_BYTES, DEFAULT_BATCH_SPANS, DEFAULT_BRANCHING, DEFAULT_ERROR_RATE,
    DEFAULT_EVAL_RATE, DEFAULT_MAX_DEPTH, DEFAULT_MAX_RETRIES, DEFAULT_NAMESPACE,
    DEFAULT_PAYLOAD_BYTES, DEFAULT_SEED, DEFAULT_SHUFFLE_WINDOW, DEFAULT_SLOW_TOOL_RATE,
    DEFAULT_START_UNIX_SECONDS, DEFAULT_TENANT, DEFAULT_TIMEOUT_RATE, DEFAULT_TRACES,
    DEFAULT_USERS, DEFAULT_WINDOW_MINUTES, GENERATED_ATTRIBUTE_KEYS, GenConfig,
    MAX_BRANCHING_LIMIT, MAX_DEPTH_LIMIT, MAX_PAYLOAD_BYTES, MAX_RETRIES_LIMIT, MAX_WINDOW_MINUTES,
    MIN_DEPTH, OutputConfig, SERVER_MAX_REQUEST_BYTES, Shape,
};
pub use error::GenError;
pub use generate::{
    GeneratedTrace, Generator, TwinInfo, TwinRole, generate_all, regular_trace, twin_group,
};
pub use output::{
    BatchInfo, Counts, JSONL_FILE, JsonlInfo, MANIFEST_FILE, Manifest, OutputSettings, Shuffler,
    is_late, write_output,
};
pub use pricing::{
    DEFAULT_MODEL_WEIGHTS, EMBEDDING_MODEL, ModelMix, ModelPrice, ModelWeight, PricingTable,
    RERANK_MODEL,
};
pub use rng::Rng;
