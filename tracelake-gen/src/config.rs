//! Generator settings, their defaults, and validation.

use crate::error::GenError;
use crate::pricing::{EMBEDDING_MODEL, ModelMix, PricingTable, RERANK_MODEL};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Seed used when `--seed` is not given.
pub const DEFAULT_SEED: u64 = 42;
/// Number of traces when `--traces` is not given.
pub const DEFAULT_TRACES: usize = 100;
/// Default tenant of every span.
pub const DEFAULT_TENANT: &str = "acme";
/// Default namespace of every span.
pub const DEFAULT_NAMESPACE: &str = "synthetic";
/// Default start of the time window: 2026-11-01T00:00:00Z.
pub const DEFAULT_START_UNIX_SECONDS: i64 = 1_793_491_200;
/// Default length of the time window: one day.
pub const DEFAULT_WINDOW_MINUTES: u64 = 24 * 60;
/// Default deepest tree, root = 1.
pub const DEFAULT_MAX_DEPTH: u32 = 4;
/// Default largest fan-out.
pub const DEFAULT_BRANCHING: u32 = 3;
/// Default size of prompt context and completion texts.
pub const DEFAULT_PAYLOAD_BYTES: usize = 512;
/// Default chance that a step fails with an error.
pub const DEFAULT_ERROR_RATE: f64 = 0.01;
/// Default chance that a step times out.
pub const DEFAULT_TIMEOUT_RATE: f64 = 0.01;
/// Default chance that a tool call runs slow.
pub const DEFAULT_SLOW_TOOL_RATE: f64 = 0.05;
/// Default retries after a timeout, and extra coding attempts.
pub const DEFAULT_MAX_RETRIES: u32 = 2;
/// Default share of traces with an eval span.
pub const DEFAULT_EVAL_RATE: f64 = 0.5;
/// Default size of the user pool.
pub const DEFAULT_USERS: u32 = 50;
/// Shallowest allowed tree: a root and its steps.
pub const MIN_DEPTH: u32 = 2;
/// Deepest allowed tree, counting the root as depth 1.
pub const MAX_DEPTH_LIMIT: u32 = 12;
/// Largest allowed fan-out.
pub const MAX_BRANCHING_LIMIT: u32 = 16;
/// Largest allowed `--max-retries`.
pub const MAX_RETRIES_LIMIT: u32 = 10;
/// Longest allowed time window (ten years).
pub const MAX_WINDOW_MINUTES: u64 = 10 * 366 * 24 * 60;
/// Room left after the window for the traces that start at its end.
const TRACE_DURATION_MARGIN_DAYS: i64 = 30;
/// Largest allowed payload text per field.
pub const MAX_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;
/// Request body limit of `POST /v1/spans` (`tracelake_server::MAX_REQUEST_BYTES`).
pub const SERVER_MAX_REQUEST_BYTES: usize = 32 * 1024 * 1024;
/// Default number of spans per batch file.
pub const DEFAULT_BATCH_SPANS: usize = 1_000;
/// Default byte budget per batch file.
pub const DEFAULT_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// Default out-of-order shuffle window, in spans.
pub const DEFAULT_SHUFFLE_WINDOW: usize = 1_000;
/// Attribute keys the generator writes itself; `--attr` may not use them.
pub const GENERATED_ATTRIBUTE_KEYS: &[&str] = &[
    "app_version",
    "attempt",
    "branch",
    "channel",
    "corpus",
    "customer",
    "experiment",
    "index_version",
    "language",
    "operation",
    "region",
    "repo",
    "session_id",
    "twin",
    "user_id",
];

/// The kind of agent a trace imitates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    /// Router, knowledge-base retrieval, LLM calls, and tool calls.
    Support,
    /// Plan, then edit and test in a loop with retries.
    Coding,
    /// Embed, search, rerank, answer.
    Rag,
    /// Each trace picks one of the three shapes above.
    Mixed,
}

impl Shape {
    /// The three concrete shapes, in the order `mixed` picks from.
    pub const CONCRETE: [Shape; 3] = [Shape::Support, Shape::Coding, Shape::Rag];

    /// Parses a command-line shape name.
    pub fn parse(value: &str) -> Result<Self, GenError> {
        match value {
            "support" => Ok(Self::Support),
            "coding" => Ok(Self::Coding),
            "rag" => Ok(Self::Rag),
            "mixed" => Ok(Self::Mixed),
            _ => Err(GenError::invalid_value(
                "--shape",
                value,
                "use support, coding, rag, or mixed",
            )),
        }
    }

    /// The name used in flags, tags, and the manifest.
    pub fn name(self) -> &'static str {
        match self {
            Self::Support => "support",
            Self::Coding => "coding",
            Self::Rag => "rag",
            Self::Mixed => "mixed",
        }
    }
}

/// Everything that decides the generated spans. Equal settings give
/// byte-identical output.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GenConfig {
    pub seed: u64,
    pub traces: usize,
    pub shape: Shape,
    pub tenant_id: String,
    pub namespace: String,
    /// Start of the time window the traces are spread over.
    pub start: DateTime<Utc>,
    pub window_minutes: u64,
    /// Deepest tree, counting the root as depth 1.
    pub max_depth: u32,
    /// Largest fan-out at each fan-out point.
    pub branching: u32,
    /// Target size of each prompt and completion text.
    pub payload_bytes: usize,
    pub error_rate: f64,
    pub timeout_rate: f64,
    pub slow_tool_rate: f64,
    /// Retries after a timeout; also the extra attempts of the coding loop.
    pub max_retries: u32,
    /// Share of traces that end with an eval span carrying scores.
    pub eval_rate: f64,
    /// Size of the user pool the `user_id` attribute draws from.
    pub users: u32,
    pub models: ModelMix,
    pub pricing: PricingTable,
    /// Extra tags added to every span.
    pub tags: Vec<String>,
    /// Extra attributes added to every span.
    pub attributes: BTreeMap<String, Value>,
    /// Number of twin pairs.
    pub twins: usize,
    /// Span name the failing twin fails at; random step when unset.
    pub twin_fail_step: Option<String>,
    /// Span name of the tool call the retry twin calls one extra time; random when unset.
    pub twin_retry_step: Option<String>,
}

impl Default for GenConfig {
    fn default() -> Self {
        Self {
            seed: DEFAULT_SEED,
            traces: DEFAULT_TRACES,
            shape: Shape::Mixed,
            tenant_id: DEFAULT_TENANT.to_string(),
            namespace: DEFAULT_NAMESPACE.to_string(),
            start: DateTime::UNIX_EPOCH + TimeDelta::seconds(DEFAULT_START_UNIX_SECONDS),
            window_minutes: DEFAULT_WINDOW_MINUTES,
            max_depth: DEFAULT_MAX_DEPTH,
            branching: DEFAULT_BRANCHING,
            payload_bytes: DEFAULT_PAYLOAD_BYTES,
            error_rate: DEFAULT_ERROR_RATE,
            timeout_rate: DEFAULT_TIMEOUT_RATE,
            slow_tool_rate: DEFAULT_SLOW_TOOL_RATE,
            max_retries: DEFAULT_MAX_RETRIES,
            eval_rate: DEFAULT_EVAL_RATE,
            users: DEFAULT_USERS,
            models: ModelMix::default_mix(),
            pricing: PricingTable::builtin(),
            tags: Vec::new(),
            attributes: BTreeMap::new(),
            twins: 0,
            twin_fail_step: None,
            twin_retry_step: None,
        }
    }
}

impl GenConfig {
    /// Checks ranges and cross-field rules.
    pub fn validate(&self) -> Result<(), GenError> {
        if self.traces == 0 && self.twins == 0 {
            return Err(GenError::invalid_setting(
                "--traces",
                "generate at least one trace or twin pair",
            ));
        }
        self.validate_sizes()?;
        self.validate_rates()?;
        self.validate_time()?;
        self.validate_labels()?;
        self.validate_models()
    }

    fn validate_sizes(&self) -> Result<(), GenError> {
        check_range("--max-depth", self.max_depth, MIN_DEPTH, MAX_DEPTH_LIMIT)?;
        check_range("--branching", self.branching, 1, MAX_BRANCHING_LIMIT)?;
        check_range("--max-retries", self.max_retries, 0, MAX_RETRIES_LIMIT)?;
        if self.payload_bytes > MAX_PAYLOAD_BYTES {
            return Err(GenError::invalid_setting(
                "--payload-bytes",
                format!("at most {MAX_PAYLOAD_BYTES}"),
            ));
        }
        if self.users == 0 {
            return Err(GenError::invalid_setting("--users", "at least 1"));
        }
        Ok(())
    }

    fn validate_rates(&self) -> Result<(), GenError> {
        let rates = [
            ("--error-rate", self.error_rate),
            ("--timeout-rate", self.timeout_rate),
            ("--slow-tool-rate", self.slow_tool_rate),
            ("--eval-rate", self.eval_rate),
        ];
        for (flag, rate) in rates {
            if !(0.0..=1.0).contains(&rate) {
                return Err(GenError::invalid_setting(flag, "must be between 0 and 1"));
            }
        }
        if self.error_rate + self.timeout_rate > 1.0 {
            return Err(GenError::invalid_setting(
                "--error-rate",
                "--error-rate plus --timeout-rate must not exceed 1 (the timeout rate defaults to 0.01)",
            ));
        }
        Ok(())
    }

    /// The server stores times as nanoseconds since 1970, which ends in 2262.
    fn validate_time(&self) -> Result<(), GenError> {
        if self.window_minutes > MAX_WINDOW_MINUTES {
            return Err(GenError::invalid_setting(
                "--window-minutes",
                format!("at most {MAX_WINDOW_MINUTES}"),
            ));
        }
        let margin = TimeDelta::days(TRACE_DURATION_MARGIN_DAYS);
        let last = i64::try_from(self.window_minutes)
            .ok()
            .and_then(TimeDelta::try_minutes)
            .and_then(|window| self.start.checked_add_signed(window + margin));
        let latest = DateTime::from_timestamp_nanos(i64::MAX);
        match last {
            Some(last) if self.start >= DateTime::UNIX_EPOCH && last <= latest => Ok(()),
            _ => Err(GenError::invalid_setting(
                "--start",
                format!(
                    "the window must lie between 1970 and {}, the range the server can store",
                    latest.date_naive()
                ),
            )),
        }
    }

    fn validate_labels(&self) -> Result<(), GenError> {
        for (field, value) in [
            ("tenant_id", &self.tenant_id),
            ("namespace", &self.namespace),
        ] {
            tracelake_core::validate_path_segment(field, value)
                .map_err(|error| GenError::invalid_setting(field, error.to_string()))?;
        }
        if self.tags.iter().any(String::is_empty) {
            return Err(GenError::invalid_setting("--tag", "tags cannot be empty"));
        }
        if let Some(key) = self
            .attributes
            .keys()
            .find(|key| GENERATED_ATTRIBUTE_KEYS.contains(&key.as_str()))
        {
            return Err(GenError::invalid_setting(
                "--attr",
                format!(
                    "{key:?} is written by the generator; reserved keys: {}",
                    GENERATED_ATTRIBUTE_KEYS.join(", ")
                ),
            ));
        }
        if self.twin_fail_step.as_deref() == Some("") {
            return Err(GenError::invalid_setting("--twin-fail-step", "name a step"));
        }
        if self.twin_retry_step.as_deref() == Some("") {
            return Err(GenError::invalid_setting(
                "--twin-retry-step",
                "name a step",
            ));
        }
        Ok(())
    }

    fn validate_models(&self) -> Result<(), GenError> {
        self.pricing.validate()?;
        self.models.validate(&self.pricing)?;
        for fixed in [EMBEDDING_MODEL, RERANK_MODEL] {
            if self.pricing.get(fixed).is_none() {
                return Err(GenError::UnknownModel {
                    model: fixed.to_string(),
                });
            }
        }
        Ok(())
    }
}

fn check_range(flag: &str, value: u32, low: u32, high: u32) -> Result<(), GenError> {
    if (low..=high).contains(&value) {
        Ok(())
    } else {
        Err(GenError::invalid_setting(
            flag,
            format!("must be between {low} and {high}"),
        ))
    }
}

/// How the generated spans are written out. Only the fields that change
/// the bytes are recorded in the manifest.
#[derive(Debug, Clone, PartialEq)]
pub struct OutputConfig {
    pub out_dir: PathBuf,
    /// Replace earlier generator output in `out_dir`.
    pub force: bool,
    /// Shuffle spans across traces and batches.
    pub out_of_order: bool,
    /// No span moves this many places or more from its in-order position.
    pub shuffle_window: usize,
    pub batch_spans: usize,
    pub batch_bytes: usize,
    /// Also write every span, in order, to `spans.jsonl`.
    pub jsonl: bool,
    /// Share of spans held back into `late-*.json` files, to post after compaction.
    pub late_rate: f64,
}

impl OutputConfig {
    /// Default output settings for `out_dir`.
    pub fn new(out_dir: PathBuf) -> Self {
        Self {
            out_dir,
            force: false,
            out_of_order: false,
            shuffle_window: DEFAULT_SHUFFLE_WINDOW,
            batch_spans: DEFAULT_BATCH_SPANS,
            batch_bytes: DEFAULT_BATCH_BYTES,
            jsonl: true,
            late_rate: 0.0,
        }
    }

    /// Checks the directory name and the batch limits.
    pub fn validate(&self) -> Result<(), GenError> {
        if self.out_dir.as_os_str().is_empty() {
            return Err(GenError::MissingOutput);
        }
        if self.batch_spans == 0 {
            return Err(GenError::invalid_setting("--batch-spans", "at least 1"));
        }
        if self.shuffle_window == 0 {
            return Err(GenError::invalid_setting("--shuffle-window", "at least 1"));
        }
        if !(0.0..=1.0).contains(&self.late_rate) {
            return Err(GenError::invalid_setting(
                "--late-rate",
                "must be between 0 and 1",
            ));
        }
        if self.batch_bytes == 0 || self.batch_bytes > SERVER_MAX_REQUEST_BYTES {
            return Err(GenError::invalid_setting(
                "--batch-bytes",
                format!(
                    "must be between 1 and {SERVER_MAX_REQUEST_BYTES} (the server's request limit)"
                ),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        GenConfig::default().validate().expect("defaults validate");
        OutputConfig::new(PathBuf::from("out"))
            .validate()
            .expect("defaults validate");
    }

    #[test]
    fn shape_names_round_trip() {
        for shape in [Shape::Support, Shape::Coding, Shape::Rag, Shape::Mixed] {
            assert_eq!(Shape::parse(shape.name()).expect("name parses"), shape);
        }
        assert!(Shape::parse("chatbot").is_err());
    }

    #[test]
    fn out_of_range_settings_are_rejected() {
        let cases: Vec<fn(&mut GenConfig)> = vec![
            |c| c.max_depth = 1,
            |c| c.branching = 0,
            |c| c.error_rate = 1.5,
            |c| {
                c.error_rate = 0.6;
                c.timeout_rate = 0.6;
            },
            |c| c.users = 0,
            |c| c.tenant_id = "a/b".to_string(),
            |c| c.tags = vec![String::new()],
            |c| {
                c.traces = 0;
                c.twins = 0;
            },
            |c| c.payload_bytes = MAX_PAYLOAD_BYTES + 1,
            |c| c.max_retries = MAX_RETRIES_LIMIT + 1,
            |c| c.window_minutes = MAX_WINDOW_MINUTES + 1,
            |c| c.start = DateTime::UNIX_EPOCH - TimeDelta::seconds(1),
            |c| c.start = DateTime::from_timestamp_nanos(i64::MAX) - TimeDelta::days(1),
            |c| {
                c.attributes.insert("twin".to_string(), Value::Bool(true));
            },
            |c| c.twin_fail_step = Some(String::new()),
            |c| c.twin_retry_step = Some(String::new()),
        ];
        for change in cases {
            let mut config = GenConfig::default();
            change(&mut config);
            assert!(config.validate().is_err(), "accepted {config:?}");
        }
    }

    #[test]
    fn the_default_start_is_the_first_of_november_2026() {
        assert_eq!(
            GenConfig::default().start.to_rfc3339(),
            "2026-11-01T00:00:00+00:00"
        );
    }

    #[test]
    fn the_latest_allowed_window_is_accepted() {
        let config = GenConfig {
            start: DateTime::from_timestamp_nanos(i64::MAX)
                - TimeDelta::days(TRACE_DURATION_MARGIN_DAYS + 2),
            window_minutes: 24 * 60,
            ..GenConfig::default()
        };
        config.validate().expect("window fits");
    }

    #[test]
    fn batch_bytes_cannot_exceed_the_server_limit() {
        let mut output = OutputConfig::new(PathBuf::from("out"));
        output.batch_bytes = SERVER_MAX_REQUEST_BYTES + 1;
        assert!(output.validate().is_err());
        output.batch_bytes = SERVER_MAX_REQUEST_BYTES;
        assert!(output.validate().is_ok());
    }
}
