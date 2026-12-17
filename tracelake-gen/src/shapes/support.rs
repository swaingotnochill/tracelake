//! Support agent: router, knowledge-base retrieval, LLM calls, and tool
//! calls, with specialist sub-agents when the depth limit allows.

use super::{common_root_attributes, maybe_eval};
use crate::builder::{Aborted, Completion, LlmCall, TraceBuilder};
use crate::text::{phrase, sentences, vocabulary};
use serde_json::{Map, Value, json};
use tracelake_core::SpanType;

const INTENTS: &[&str] = &[
    "order_status",
    "refund",
    "account_access",
    "billing",
    "technical_issue",
];
const TIERS: &[&str] = &["free", "pro", "enterprise"];
const CHANNELS: &[&str] = &["web", "email", "mobile", "chat"];
const SPECIALISTS: &[&str] = &[
    "billing-specialist",
    "shipping-specialist",
    "escalation-agent",
];
const ROUTER_PROMPT: &str = "Classify the customer's message into one intent. Answer with JSON.";
const SELECT_PROMPT: &str = "Choose the next tool call and its arguments.";
const PLAN_PROMPT: &str = "You are a specialist agent. Plan the sub-task you were handed.";
const REPLY_PROMPT: &str = "You are a helpful support agent. Write the reply to the customer.";
/// Chance that a tool call is handed to a specialist sub-agent instead; it halves
/// at every level of nesting, so deep trees stay a manageable size.
const SUBAGENT_RATE: f64 = 0.25;
const SUBAGENT_RATE_DECAY: f64 = 0.5;
/// No new sub-agents once a trace has this many spans.
const SUBAGENT_SPAN_BUDGET: usize = 2_000;
const KB_TOP_K: (u64, u64) = (3, 8);
const KB_MS: (u64, u64) = (30, 250);
const TOOL_MS: (u64, u64) = (40, 900);
const QUESTION_BYTES: usize = 120;
const TOPIC_WORDS: usize = 2;
const CONFIDENCE: (u64, u64) = (60, 99);
const RECORD_ID: (u64, u64) = (10_000, 99_999);
const SMALL_PAYLOAD_DIVISOR: usize = 4;

/// Builds one support-agent trace.
pub fn run(builder: &mut TraceBuilder<'_>) -> Result<(), Aborted> {
    let mut attributes = common_root_attributes(builder);
    attributes.insert(
        "customer".to_string(),
        json!({ "tier": builder.rng.pick(TIERS) }),
    );
    attributes.insert("channel".to_string(), json!(builder.rng.pick(CHANNELS)));
    let root = builder.open_root(SpanType::Agent, "support-agent", attributes);
    let intent = *builder.rng.pick(INTENTS);
    let question = question(builder, intent);
    let input = Some(json!({ "message": question }));
    builder.set_io(root, input.clone(), None);

    route(builder, root, intent, &question)?;
    kb_search(builder, root, &question)?;
    let handle = builder.group(root, SpanType::Chain, "handle-request");
    for _ in 0..builder.fanout() {
        tool_call(builder, handle, intent, 0)?;
    }
    builder.end_group(handle, root);

    let payload = builder.config().payload_bytes;
    let reply = LlmCall::new(
        "draft-reply",
        REPLY_PROMPT,
        question,
        payload,
        Completion::Text(payload),
    );
    let reply = builder.llm(root, reply)?;
    maybe_eval(
        builder,
        root,
        reply,
        "quality-eval",
        &["helpfulness", "correctness"],
    );
    let output = json!({ "intent": intent, "resolved": true });
    builder.set_io(root, input, Some(output));
    Ok(())
}

fn route(
    builder: &mut TraceBuilder<'_>,
    root: usize,
    intent: &str,
    question: &str,
) -> Result<usize, Aborted> {
    let confidence = builder.rng.percent(CONFIDENCE.0, CONFIDENCE.1);
    let routing = Completion::Json(json!({ "intent": intent, "confidence": confidence }));
    builder.llm(
        root,
        LlmCall::new(
            "route-intent",
            ROUTER_PROMPT,
            question.to_string(),
            0,
            routing,
        ),
    )
}

fn question(builder: &mut TraceBuilder<'_>, intent: &str) -> String {
    let words = vocabulary(builder.shape());
    let topic = phrase(&mut builder.rng, words, TOPIC_WORDS);
    let details = sentences(&mut builder.rng, words, QUESTION_BYTES);
    format!(
        "Hi, I need help with {} ({topic}). {details}",
        intent.replace('_', " ")
    )
}

fn kb_search(
    builder: &mut TraceBuilder<'_>,
    parent: usize,
    question: &str,
) -> Result<usize, Aborted> {
    let top_k = builder.rng.range(KB_TOP_K.0, KB_TOP_K.1);
    let snippet_bytes = builder.config().payload_bytes / SMALL_PAYLOAD_DIVISOR;
    let words = vocabulary(builder.shape());
    let articles: Vec<Value> = (0..top_k)
        .map(|_| {
            let id = format!("kb-{}", builder.rng.range(RECORD_ID.0, RECORD_ID.1));
            let snippet = sentences(&mut builder.rng, words, snippet_bytes);
            json!({ "id": id, "snippet": snippet })
        })
        .collect();
    let input = json!({ "query": question, "index": "help-center", "top_k": top_k });
    builder.retrieve(
        parent,
        "kb-search",
        input,
        json!({ "articles": articles }),
        KB_MS,
    )
}

fn tool_call(
    builder: &mut TraceBuilder<'_>,
    parent: usize,
    intent: &str,
    nesting: u32,
) -> Result<(), Aborted> {
    let room = builder.can_nest(parent) && builder.span_count() < SUBAGENT_SPAN_BUDGET;
    if room && builder.rng.chance(subagent_rate(nesting)) {
        return specialist(builder, parent, intent, nesting + 1);
    }
    let tool = *builder.rng.pick(tools_for(intent));
    let context = builder.config().payload_bytes / SMALL_PAYLOAD_DIVISOR;
    let choice = Completion::Json(json!({ "tool": tool }));
    let user = format!("Intent: {intent}. Pick the next tool.");
    builder.llm(
        parent,
        LlmCall::new("select-tool", SELECT_PROMPT, user, context, choice),
    )?;
    let record = format!(
        "{}-{}",
        record_prefix(tool),
        builder.rng.range(RECORD_ID.0, RECORD_ID.1)
    );
    let words = vocabulary(builder.shape());
    let result = sentences(&mut builder.rng, words, context);
    let output = json!({ "status": "ok", "result": result });
    builder.tool(parent, tool, json!({ "id": record }), output, TOOL_MS)?;
    Ok(())
}

fn subagent_rate(nesting: u32) -> f64 {
    (0..nesting).fold(SUBAGENT_RATE, |rate, _| rate * SUBAGENT_RATE_DECAY)
}

fn specialist(
    builder: &mut TraceBuilder<'_>,
    parent: usize,
    intent: &str,
    nesting: u32,
) -> Result<(), Aborted> {
    let name = *builder.rng.pick(SPECIALISTS);
    let agent = builder.open(Some(parent), SpanType::Agent, name, Map::new());
    let context = builder.config().payload_bytes / SMALL_PAYLOAD_DIVISOR;
    let user = format!("Handle the {intent} part of this conversation.");
    builder.llm(
        agent,
        LlmCall::new(
            "plan-subtask",
            PLAN_PROMPT,
            user,
            context,
            Completion::Text(context),
        ),
    )?;
    for _ in 0..builder.fanout() {
        tool_call(builder, agent, intent, nesting)?;
    }
    builder.close(agent);
    Ok(())
}

fn tools_for(intent: &str) -> &'static [&'static str] {
    match intent {
        "order_status" => &["lookup-order", "track-shipment"],
        "refund" => &["lookup-order", "check-refund-eligibility", "issue-refund"],
        "account_access" => &[
            "lookup-account",
            "reset-password",
            "send-verification-email",
        ],
        "billing" => &["get-invoice", "lookup-account", "apply-credit"],
        _ => &["search-known-issues", "create-ticket"],
    }
}

fn record_prefix(tool: &str) -> &'static str {
    if tool.contains("order") || tool.contains("shipment") || tool.contains("refund") {
        "ORD"
    } else if tool.contains("invoice") || tool.contains("credit") {
        "INV"
    } else if tool.contains("ticket") || tool.contains("issues") {
        "TCK"
    } else {
        "ACC"
    }
}
