//! The three trace shapes and what they share.

mod coding;
mod rag;
mod support;

use crate::builder::{Aborted, TraceBuilder};
use crate::config::Shape;
use serde_json::{Map, Value, json};

const REGIONS: &[&str] = &["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"];
const APP_VERSIONS: &[&str] = &["1.8.2", "1.9.0", "2.0.0-beta"];
const VARIANTS: &[&str] = &["control", "treatment"];
const SESSION_ID_MASK: u64 = 0xFFFF_FFFF_FFFF;

/// Builds the spans of one trace of the builder's shape.
pub fn run(builder: &mut TraceBuilder<'_>) -> Result<(), Aborted> {
    match builder.shape() {
        Shape::Support => support::run(builder),
        Shape::Coding => coding::run(builder),
        Shape::Rag | Shape::Mixed => rag::run(builder),
    }
}

/// Attributes every root span carries: who, where, and which experiment arm.
fn common_root_attributes(builder: &mut TraceBuilder<'_>) -> Map<String, Value> {
    let users = u64::from(builder.config().users);
    let rng = &mut builder.rng;
    let mut attributes = Map::new();
    attributes.insert(
        "user_id".to_string(),
        json!(format!("user-{:04}", rng.below(users))),
    );
    attributes.insert(
        "session_id".to_string(),
        json!(format!("sess-{:012x}", rng.next_u64() & SESSION_ID_MASK)),
    );
    attributes.insert("region".to_string(), json!(rng.pick(REGIONS)));
    attributes.insert("app_version".to_string(), json!(rng.pick(APP_VERSIONS)));
    attributes.insert(
        "experiment".to_string(),
        json!({ "variant": rng.pick(VARIANTS) }),
    );
    attributes
}

/// Adds an eval span for `target` with probability `eval_rate`.
fn maybe_eval(
    builder: &mut TraceBuilder<'_>,
    parent: usize,
    target: usize,
    name: &str,
    scores: &[&str],
) {
    let rate = builder.config().eval_rate;
    if builder.rng.chance(rate) {
        builder.eval(parent, name, target, scores);
    }
}
