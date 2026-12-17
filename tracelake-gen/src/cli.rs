//! Command-line parsing. Kept in the library so it can be tested.

use crate::builder::{SLOW_FACTOR_MAX, SLOW_FACTOR_MIN};
use crate::config::{
    DEFAULT_BATCH_BYTES, DEFAULT_BATCH_SPANS, DEFAULT_SHUFFLE_WINDOW, GenConfig,
    MAX_BRANCHING_LIMIT, MAX_DEPTH_LIMIT, MAX_PAYLOAD_BYTES, MAX_RETRIES_LIMIT, MIN_DEPTH,
    OutputConfig, SERVER_MAX_REQUEST_BYTES, Shape,
};
use crate::error::GenError;
use crate::pricing::{ModelMix, ModelPrice, PricingTable};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value;
use std::path::PathBuf;
use std::str::FromStr;

/// Flags that take a value.
const VALUE_FLAGS: &[&str] = &[
    "--seed",
    "--traces",
    "--shape",
    "--tenant",
    "--namespace",
    "--start",
    "--window-minutes",
    "--users",
    "--twins",
    "--twin-fail-step",
    "--tag",
    "--attr",
    "--max-depth",
    "--branching",
    "--payload-bytes",
    "--error-rate",
    "--timeout-rate",
    "--slow-tool-rate",
    "--max-retries",
    "--eval-rate",
    "--models",
    "--pricing",
    "--out",
    "--shuffle-window",
    "--batch-spans",
    "--batch-bytes",
    "--late-rate",
    "--twin-retry-step",
];
/// Flags that take no value.
const SWITCH_FLAGS: &[&str] = &["--force", "--out-of-order", "--no-jsonl", "--help", "-h"];

const USAGE_TEMPLATE: &str = "\
tracelake-gen: deterministic synthetic traces for TraceLake

Usage: tracelake-gen --out DIR [options]

Writes DIR/batch-NNNNNN.json files, each a body for POST /v1/spans,
DIR/spans.jsonl with every span on its own line (the expected answer), and
DIR/manifest.json with the settings, totals, and twin details. With --late-rate,
DIR/late-NNNNNN.json holds spans to post after POST /v1/compact.
The same seed and flags always give the same bytes.

Traces
  --seed N               random seed (default {seed})
  --traces N             number of regular traces (default {traces})
  --shape NAME           support, coding, rag, or mixed (default mixed)
  --tenant ID            tenant_id of every span (default {tenant})
  --namespace NAME       namespace of every span (default {namespace})
  --start TIME           RFC 3339 start of the time window (default {start})
  --window-minutes N     traces are spread over this window (default {window})
  --users N              size of the user_id pool (default {users})

Tree and payload
  --max-depth N          deepest tree, root = 1 ({min_depth}..{max_depth_limit}, default {max_depth})
  --branching N          largest fan-out: tool calls, files, searches (1..{max_branching}, default {branching})
  --payload-bytes N      base size of prompt context and completion texts; some steps use
                         a fixed fraction or multiple of it (at most {max_payload}, default {payload})

Failures and timing (probabilities per step, 0..1; error + timeout at most 1)
  --error-rate P         step fails with an error; the trace stops (default {error})
  --timeout-rate P       step times out; retried up to --max-retries (default {timeout})
  --slow-tool-rate P     tool call takes {slow_min}-{slow_max}x longer (default {slow})
  --max-retries N        retries after a timeout, and extra coding attempts (0..{max_retries_limit}, default {retries})

Models, scores, labels
  --models LIST          chat-model mix, name=weight,...; default:
                         {models}
  --pricing FILE         JSON array of {model, provider, input_usd_per_mtok,
                         output_usd_per_mtok, usd_per_call}; adds to or replaces built-in prices
  --eval-rate P          share of traces with an eval span and scores (default {eval})
  --tag TAG              extra tag on every span (repeatable)
  --attr KEY=VALUE       extra attribute on every span; VALUE is JSON or text (repeatable);
                         keys the generator writes itself are refused

Twins
  --twins N              add N groups of three: a clean baseline (-ok), a copy that fails at
                         one step (-fail), and a copy with one extra failed tool call (-retry)
                         (default 0)
  --twin-fail-step NAME  fail at the first step with this span name (default: a seeded random step)
  --twin-retry-step NAME call the first tool step with this name twice (default: a seeded random one)

Output
  --out DIR              output directory (required)
  --force                replace earlier generator output in DIR
  --out-of-order         shuffle spans across traces and batches
  --shuffle-window N     no span moves N places or more from its in-order position (default {window_spans})
  --batch-spans N        spans per batch file (default {batch_spans})
  --late-rate P          share of spans held back into late-NNNNNN.json files (default 0)
  --no-jsonl             do not write spans.jsonl
  --batch-bytes N        byte budget per batch file; a larger span gets a file of its own
                         (default {batch_bytes}, at most {server_max})
  -h, --help             show this help
";

/// Help text printed by `--help`, with the current defaults filled in.
pub fn usage() -> String {
    let defaults = GenConfig::default();
    let values = [
        ("{seed}", defaults.seed.to_string()),
        ("{traces}", defaults.traces.to_string()),
        ("{tenant}", defaults.tenant_id.clone()),
        ("{namespace}", defaults.namespace.clone()),
        (
            "{start}",
            defaults.start.to_rfc3339_opts(SecondsFormat::Secs, true),
        ),
        ("{window}", defaults.window_minutes.to_string()),
        ("{users}", defaults.users.to_string()),
        ("{min_depth}", MIN_DEPTH.to_string()),
        ("{max_depth_limit}", MAX_DEPTH_LIMIT.to_string()),
        ("{max_depth}", defaults.max_depth.to_string()),
        ("{max_branching}", MAX_BRANCHING_LIMIT.to_string()),
        ("{branching}", defaults.branching.to_string()),
        ("{max_payload}", MAX_PAYLOAD_BYTES.to_string()),
        ("{payload}", defaults.payload_bytes.to_string()),
        ("{error}", defaults.error_rate.to_string()),
        ("{timeout}", defaults.timeout_rate.to_string()),
        ("{slow}", defaults.slow_tool_rate.to_string()),
        ("{slow_min}", SLOW_FACTOR_MIN.to_string()),
        ("{slow_max}", SLOW_FACTOR_MAX.to_string()),
        ("{max_retries_limit}", MAX_RETRIES_LIMIT.to_string()),
        ("{retries}", defaults.max_retries.to_string()),
        ("{models}", defaults.models.spec()),
        ("{eval}", defaults.eval_rate.to_string()),
        ("{window_spans}", DEFAULT_SHUFFLE_WINDOW.to_string()),
        ("{batch_spans}", DEFAULT_BATCH_SPANS.to_string()),
        ("{batch_bytes}", DEFAULT_BATCH_BYTES.to_string()),
        ("{server_max}", SERVER_MAX_REQUEST_BYTES.to_string()),
    ];
    values
        .iter()
        .fold(USAGE_TEMPLATE.to_string(), |text, (key, value)| {
            text.replace(key, value)
        })
}

/// What the command line asks for.
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    /// Print the help text.
    Help,
    /// Generate with these settings.
    Run(Box<GenConfig>, OutputConfig),
}

struct ParseState {
    config: GenConfig,
    output: OutputConfig,
    out_dir: Option<PathBuf>,
    pricing: Vec<ModelPrice>,
}

/// Parses the arguments after the program name and validates the result.
pub fn parse_args(args: &[String]) -> Result<Command, GenError> {
    let mut state = ParseState {
        config: GenConfig::default(),
        output: OutputConfig::new(PathBuf::new()),
        out_dir: None,
        pricing: Vec::new(),
    };
    let mut index = 0;
    while index < args.len() {
        let (flag, inline) = match args[index].split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_string())),
            _ => (args[index].as_str(), None),
        };
        index += 1;
        if SWITCH_FLAGS.contains(&flag) {
            if let Some(value) = inline {
                return Err(GenError::invalid_value(
                    flag,
                    &value,
                    "this flag takes no value",
                ));
            }
            match flag {
                "--force" => state.output.force = true,
                "--out-of-order" => state.output.out_of_order = true,
                "--no-jsonl" => state.output.jsonl = false,
                _ => return Ok(Command::Help),
            }
            continue;
        }
        if !VALUE_FLAGS.contains(&flag) {
            return Err(GenError::UnknownFlag {
                flag: flag.to_string(),
            });
        }
        let value = match inline {
            Some(value) => value,
            None => next_value(args, &mut index, flag)?,
        };
        apply_value(&mut state, flag, &value)?;
    }
    finish(state)
}

fn next_value(args: &[String], index: &mut usize, flag: &str) -> Result<String, GenError> {
    let value = args.get(*index).ok_or_else(|| GenError::MissingValue {
        flag: flag.to_string(),
    })?;
    *index += 1;
    Ok(value.clone())
}

fn finish(mut state: ParseState) -> Result<Command, GenError> {
    state.output.out_dir = state.out_dir.ok_or(GenError::MissingOutput)?;
    state.config.pricing.merge(state.pricing);
    state.config.validate()?;
    state.output.validate()?;
    Ok(Command::Run(Box::new(state.config), state.output))
}

fn apply_value(state: &mut ParseState, flag: &str, value: &str) -> Result<(), GenError> {
    if apply_trace_flag(&mut state.config, flag, value)?
        || apply_knob_flag(&mut state.config, flag, value)?
    {
        return Ok(());
    }
    match flag {
        "--out" => state.out_dir = Some(PathBuf::from(value)),
        "--pricing" => state
            .pricing
            .extend(PricingTable::read_overrides(&PathBuf::from(value))?),
        "--shuffle-window" => state.output.shuffle_window = number(flag, value)?,
        "--batch-spans" => state.output.batch_spans = number(flag, value)?,
        "--batch-bytes" => state.output.batch_bytes = number(flag, value)?,
        "--late-rate" => state.output.late_rate = number(flag, value)?,
        _ => {
            return Err(GenError::UnknownFlag {
                flag: flag.to_string(),
            });
        }
    }
    Ok(())
}

/// Flags that choose which traces exist. Returns false for other flags.
fn apply_trace_flag(config: &mut GenConfig, flag: &str, value: &str) -> Result<bool, GenError> {
    match flag {
        "--seed" => config.seed = number(flag, value)?,
        "--traces" => config.traces = number(flag, value)?,
        "--shape" => config.shape = Shape::parse(value)?,
        "--tenant" => config.tenant_id = value.to_string(),
        "--namespace" => config.namespace = value.to_string(),
        "--start" => config.start = timestamp(flag, value)?,
        "--window-minutes" => config.window_minutes = number(flag, value)?,
        "--users" => config.users = number(flag, value)?,
        "--twins" => config.twins = number(flag, value)?,
        "--twin-fail-step" => config.twin_fail_step = Some(value.to_string()),
        "--twin-retry-step" => config.twin_retry_step = Some(value.to_string()),
        "--tag" => config.tags.push(value.to_string()),
        "--attr" => {
            let (key, raw) = attribute(flag, value)?;
            config.attributes.insert(key, raw);
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// Flags that tune the content of each trace. Returns false for other flags.
fn apply_knob_flag(config: &mut GenConfig, flag: &str, value: &str) -> Result<bool, GenError> {
    match flag {
        "--max-depth" => config.max_depth = number(flag, value)?,
        "--branching" => config.branching = number(flag, value)?,
        "--payload-bytes" => config.payload_bytes = number(flag, value)?,
        "--error-rate" => config.error_rate = number(flag, value)?,
        "--timeout-rate" => config.timeout_rate = number(flag, value)?,
        "--slow-tool-rate" => config.slow_tool_rate = number(flag, value)?,
        "--max-retries" => config.max_retries = number(flag, value)?,
        "--eval-rate" => config.eval_rate = number(flag, value)?,
        "--models" => config.models = ModelMix::parse(value)?,
        _ => return Ok(false),
    }
    Ok(true)
}

fn number<T: FromStr>(flag: &str, value: &str) -> Result<T, GenError> {
    value
        .trim()
        .parse()
        .map_err(|_| GenError::invalid_value(flag, value, "not a number, or out of range"))
}

fn timestamp(flag: &str, value: &str) -> Result<DateTime<Utc>, GenError> {
    DateTime::parse_from_rfc3339(value)
        .map(|time| time.with_timezone(&Utc))
        .map_err(|error| GenError::invalid_value(flag, value, error.to_string()))
}

/// Parses KEY=VALUE; VALUE is read as JSON when it parses, otherwise as text.
fn attribute(flag: &str, value: &str) -> Result<(String, Value), GenError> {
    let (key, raw) = value
        .split_once('=')
        .ok_or_else(|| GenError::invalid_value(flag, value, "use KEY=VALUE"))?;
    if key.is_empty() {
        return Err(GenError::invalid_value(
            flag,
            value,
            "the key cannot be empty",
        ));
    }
    let parsed = serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_string()));
    Ok((key.to_string(), parsed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_string).collect()
    }

    fn run(line: &str) -> (GenConfig, OutputConfig) {
        match parse_args(&args(line)).expect("arguments parse") {
            Command::Run(config, output) => (*config, output),
            Command::Help => panic!("expected a run"),
        }
    }

    #[test]
    fn defaults_need_only_an_output_directory() {
        let (config, output) = run("--out data");
        assert_eq!(config, GenConfig::default());
        assert_eq!(output.out_dir, PathBuf::from("data"));
        assert!(!output.out_of_order);
    }

    #[test]
    fn every_flag_is_applied() {
        let (config, output) = run(
            "--seed 7 --traces 3 --shape coding --tenant t1 --namespace ns --start 2026-01-02T03:04:05Z \
             --window-minutes 60 --users 5 --twins 2 --twin-fail-step run-tests --tag demo --tag ui \
             --attr env=staging --attr build=12 --max-depth 3 --branching 2 --payload-bytes 64 \
             --error-rate 0.1 --timeout-rate 0.2 --slow-tool-rate 0.3 --max-retries 1 --eval-rate 1 \
             --models gpt-4o=2,gpt-4o-mini --out o --force --out-of-order --shuffle-window 10 \
             --batch-spans 50 --batch-bytes 4096 --late-rate 0.25 --no-jsonl --twin-retry-step lookup-order",
        );
        assert_eq!(
            (config.seed, config.traces, config.shape),
            (7, 3, Shape::Coding)
        );
        assert_eq!(
            (config.tenant_id.as_str(), config.namespace.as_str()),
            ("t1", "ns")
        );
        assert_eq!(config.start.to_rfc3339(), "2026-01-02T03:04:05+00:00");
        assert_eq!(
            (config.window_minutes, config.users, config.twins),
            (60, 5, 2)
        );
        assert_eq!(config.twin_fail_step.as_deref(), Some("run-tests"));
        assert_eq!(config.tags, vec!["demo", "ui"]);
        assert_eq!(config.attributes.get("env"), Some(&json!("staging")));
        assert_eq!(config.attributes.get("build"), Some(&json!(12)));
        assert_eq!(
            (config.max_depth, config.branching, config.payload_bytes),
            (3, 2, 64)
        );
        assert_eq!(
            (
                config.error_rate,
                config.timeout_rate,
                config.slow_tool_rate
            ),
            (0.1, 0.2, 0.3)
        );
        assert_eq!((config.max_retries, config.eval_rate), (1, 1.0));
        assert_eq!(config.models.weights.len(), 2);
        assert!(output.force && output.out_of_order && !output.jsonl);
        assert_eq!(output.late_rate, 0.25);
        assert_eq!(config.twin_retry_step.as_deref(), Some("lookup-order"));
        assert_eq!(
            (
                output.shuffle_window,
                output.batch_spans,
                output.batch_bytes
            ),
            (10, 50, 4096)
        );
    }

    #[test]
    fn inline_values_are_accepted() {
        let (config, _) = run("--out=o --seed=9 --attr=env=eu");
        assert_eq!(config.seed, 9);
        assert_eq!(config.attributes.get("env"), Some(&json!("eu")));
    }

    #[test]
    fn a_trailing_unknown_flag_is_called_unknown() {
        let error = parse_args(&args("--out o --version")).expect_err("unknown flag");
        assert!(matches!(error, GenError::UnknownFlag { .. }), "{error}");
        let error = parse_args(&args("--out o --traces")).expect_err("missing value");
        assert!(matches!(error, GenError::MissingValue { .. }), "{error}");
    }

    #[test]
    fn every_value_flag_is_handled() {
        for flag in VALUE_FLAGS {
            let error = parse_args(&args(&format!("{flag} x"))).err();
            assert!(
                !matches!(error, Some(GenError::UnknownFlag { .. })),
                "{flag} is not handled"
            );
        }
    }

    #[test]
    fn usage_fills_in_every_default() {
        let text = usage();
        assert!(
            !text.contains('{') || text.contains("{model, provider"),
            "unfilled placeholder"
        );
        assert!(text.contains("default 42") && text.contains("gpt-4o=4,claude-sonnet-4-5=3"));
    }

    #[test]
    fn help_wins() {
        assert_eq!(
            parse_args(&args("--traces 5 --help")).expect("parses"),
            Command::Help
        );
    }

    #[test]
    fn mistakes_are_reported() {
        for line in [
            "",
            "--out o --bogus 1",
            "--out o --traces",
            "--out o --traces many",
            "--out o --shape chatbot",
            "--out o --start yesterday",
            "--out o --attr novalue",
            "--out o --models unknown-model",
            "--out o --error-rate 2",
            "--out o stray",
            "--out o --batch-bytes 999999999",
            "--out o --force=false",
            "--out o --out-of-order=no",
            "--out o --max-retries 4294967295",
            "--out o --attr twin=1",
            "--out o --start 1960-01-01T00:00:00Z",
            "--out o --start 2300-01-01T00:00:00Z",
            "--out o --twin-fail-step=",
            "--out o --twin-retry-step=",
            "--out o --late-rate 1.5",
            "--out o --no-jsonl=yes",
            "--out o --shuffle-window 0",
            "--out o -x",
            "--out=",
        ] {
            assert!(parse_args(&args(line)).is_err(), "accepted {line:?}");
        }
    }

    #[test]
    fn pricing_file_adds_models_for_the_mix() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("prices.json");
        let prices = json!([{ "model": "house-model", "provider": "self", "input_usd_per_mtok": 0.1, "output_usd_per_mtok": 0.2 }]);
        std::fs::write(&path, prices.to_string()).expect("write prices");
        let line = format!("--out o --pricing {} --models house-model", path.display());
        let (config, _) = run(&line);
        assert!(config.pricing.get("house-model").is_some());
        assert!(config.pricing.get("gpt-4o").is_some());
    }
}
