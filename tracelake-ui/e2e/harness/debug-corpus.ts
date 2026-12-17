// Traces the debugging specs write themselves (POST /v1/spans) into namespaces
// of their own, so the generated corpora and their counts stay as they are:
// one small trace with every case the trace page's debugging tools show, and
// wide traces of any size. Fixed times; the trace id is the caller's.
import type { Span, SpanStatus, SpanType } from "./span";

const T0 = Date.parse("2026-11-03T08:00:00.000Z");
const iso = (offsetMs: number) => new Date(T0 + offsetMs).toISOString();

interface Extras extends Partial<Span> {
  /** Tokens as [prompt, completion]. */
  usage?: [number, number];
}

function span(tenant: string, namespace: string, traceId: string, id: string, parent: string | null, type: SpanType, startMs: number, durationMs: number | null, { usage, ...extras }: Extras = {}): Span {
  return {
    tenant_id: tenant,
    namespace,
    trace_id: traceId,
    span_id: id,
    parent_span_id: parent,
    span_type: type,
    name: id,
    start_time: iso(startMs),
    end_time: durationMs === null ? null : iso(startMs + durationMs),
    status: "ok",
    input: null,
    output: null,
    tokens: usage ? { prompt: usage[0], completion: usage[1], total: usage[0] + usage[1] } : null,
    cost_usd: null,
    model: null,
    provider: null,
    error: null,
    ...extras,
  };
}

export const DEBUG_LONG_TEXT_CHARS = 5000;
export const DEBUG_LIST_ITEMS = 250;
/** The JSON of big-output's output: over the 1 MB above which only the beginning is shown. */
export const DEBUG_BIG_OUTPUT_CHARS = 1_200_000;
/** The entries of the many-entries trace's input: about 900 KB of JSON, under the 1 MB limit, so it is drawn as a tree. */
export const DEBUG_MANY_ENTRIES = 150_000;

/** One span whose input is a list of 150,000 small numbers: the payload that must not stall the page when all of it is asked for. */
export function manyEntriesTrace(tenant: string, namespace: string, traceId: string): Span[] {
  return [
    span(tenant, namespace, traceId, "many-entries", null, "tool", 0, 100, { input: Array.from({ length: DEBUG_MANY_ENTRIES }, (_, index) => index % 10), output: { ok: true } }),
    span(tenant, namespace, traceId, "no-attributes", "many-entries", "tool", 10, 50, { attributes: {} }),
  ];
}

/**
 * One trace for the debugging tools:
 *   debug-agent (error)
 *     plan, search-1 (error), search-2 (same error), summarise (another error)   gpt-4o
 *     tools: slow-tool (20 s, the longest span without children), failing-tool (error), deep-payload
 *     review, review-retry (timeout, no error text)                              claude-sonnet-4-5
 *     verdict (the most costly span)                                             gemini-2.5-flash
 *     big-output (1.2 MB of output)
 *   and, with parents that were never sent: late-1 (which starts before the root), late-2 (error) with late-2-child.
 */
export function debugTrace(tenant: string, namespace: string, traceId: string): Span[] {
  const s = (id: string, parent: string | null, type: SpanType, startMs: number, durationMs: number | null, extras: Extras = {}) => span(tenant, namespace, traceId, id, parent, type, startMs, durationMs, extras);
  const chat = (prompt: string) => ({ messages: [{ role: "system", content: "You are a careful assistant." }, { role: "user", content: prompt }] });
  const gpt = { model: "gpt-4o", provider: "openai" };
  const claude = { model: "claude-sonnet-4-5", provider: "anthropic" };
  const failed = (error: string | null, status: SpanStatus = "error") => ({ status, error });
  return [
    s("debug-agent", null, "agent", 0, 60_000, {
      ...failed("2 steps failed"),
      tags: ["debug", "e2e"],
      scores: [{ name: "helpfulness", value: 0.25 }],
      attributes: { customer: { tier: "enterprise", seats: 40, trial: false }, region: "eu-west-1", "space key": "kept as it is", flags: ["beta", "dark-mode"], notes: {}, quote: 'say "hi"\nthen leave' },
      input: { question: "Why did the nightly export fail?" },
      output: { answer: null },
    }),
    s("plan", "debug-agent", "llm", 100, 900, { ...gpt, usage: [300, 50], cost_usd: 0.00125, input: chat("Plan the investigation."), output: { role: "assistant", content: "1. search 2. summarise 3. review" } }),
    s("search-1", "debug-agent", "llm", 1_200, 400, { ...gpt, ...failed("rate limit exceeded (429)"), input: chat("Search the logs.") }),
    s("search-2", "debug-agent", "llm", 1_800, 400, { ...gpt, ...failed("rate limit exceeded (429)"), input: chat("Search the logs.") }),
    s("summarise", "debug-agent", "llm", 2_400, 1_500, { ...gpt, ...failed("context length exceeded: 140,212 tokens"), usage: [900, 0], cost_usd: 0.00225, input: chat("Summarise what was found.") }),
    s("tools", "debug-agent", "chain", 4_000, 30_000),
    s("slow-tool", "tools", "tool", 4_100, 20_000, { input: { query: "select * from exports" }, output: { rows: 12 } }),
    s("failing-tool", "tools", "tool", 24_200, 300, { ...failed("exit status 1"), input: { command: "export --nightly" } }),
    s("deep-payload", "tools", "tool", 24_600, 200, {
      input: { a: { b: { c: { d: { e: "deep down" } } } }, long: "long text ".repeat(DEBUG_LONG_TEXT_CHARS / 10), list: Array.from({ length: DEBUG_LIST_ITEMS }, (_, index) => index) },
      output: "plain text, not JSON",
    }),
    s("review", "debug-agent", "llm", 35_000, 2_000, { ...claude, usage: [1_000, 200], cost_usd: 0.006, input: chat("Review the findings."), output: { role: "assistant", content: "Looks incomplete." } }),
    s("review-retry", "debug-agent", "llm", 37_500, 10_000, { ...claude, ...failed(null, "timeout"), input: chat("Review the findings again.") }),
    s("verdict", "debug-agent", "llm", 48_000, 3_000, { model: "gemini-2.5-flash", provider: "google", usage: [40_000, 2_000], cost_usd: 0.25, input: chat("Give a verdict."), output: { role: "assistant", content: "The export failed." } }),
    s("big-output", "debug-agent", "tool", 52_000, 500, { input: { file: "export.csv" }, output: { text: "0123456789".repeat(DEBUG_BIG_OUTPUT_CHARS / 10) } }),
    // It started before the root did: the heading's spans still come after the real root.
    s("late-1", "never-sent-1", "tool", -500, 100),
    s("late-2", "never-sent-2", "llm", 6_000, 200, { ...gpt, ...failed("arrived without its parent") }),
    s("late-2-child", "late-2", "tool", 6_050, 50),
  ];
}

/**
 * A trace whose spans partly run side by side, for the critical path:
 *   agent 0–10 s
 *     plan 0–1 s
 *     fan-out 1–7 s: search-a 1.1–3 s, search-b 1.1–6.5 s (with fetch 1.5–6 s inside), search-c 1.2–2 s
 *     write 7–9.5 s, and notify 8–8.5 s beside it
 *     cleanup 9.6–9.8 s
 * The run waited for plan, fan-out, search-b, fetch, write and cleanup; search-a, search-c and
 * notify ended while something else was still running. The parents' own time between their
 * children on the path: agent 0.3 s, fan-out 0.6 s, search-b 0.9 s.
 */
export function parallelTrace(tenant: string, namespace: string, traceId: string): Span[] {
  const s = (id: string, parent: string | null, type: SpanType, startMs: number, durationMs: number | null) => span(tenant, namespace, traceId, id, parent, type, startMs, durationMs);
  return [
    s("agent", null, "agent", 0, 10_000),
    s("plan", "agent", "llm", 0, 1_000),
    s("fan-out", "agent", "chain", 1_000, 6_000),
    s("search-a", "fan-out", "retriever", 1_100, 1_900),
    s("search-b", "fan-out", "retriever", 1_100, 5_400),
    s("fetch", "search-b", "tool", 1_500, 4_500),
    s("search-c", "fan-out", "retriever", 1_200, 800),
    s("write", "agent", "llm", 7_000, 2_500),
    s("notify", "agent", "tool", 8_000, 500),
    s("cleanup", "agent", "tool", 9_600, 200),
  ];
}
/** The spans of parallelTrace on its critical path, and the ones that are not. */
export const PARALLEL_ON_PATH = ["agent", "plan", "fan-out", "search-b", "fetch", "write", "cleanup"];
export const PARALLEL_OFF_PATH = ["search-a", "search-c", "notify"];

/** A trace of exactly `count` spans: a root, groups of 50 under it, model calls with chat payloads in the groups. */
export function wideTrace(tenant: string, namespace: string, traceId: string, count: number): Span[] {
  const spans = [span(tenant, namespace, traceId, "root", null, "agent", 0, count * 20, { input: { task: `${count} spans` } })];
  let group = "";
  for (let index = 1; index < count; index++) {
    const id = `s-${String(index).padStart(5, "0")}`;
    if ((index - 1) % 50 === 0) {
      group = id;
      spans.push(span(tenant, namespace, traceId, id, "root", "chain", index * 20, 980));
      continue;
    }
    const llm = index % 3 !== 0;
    spans.push(
      span(tenant, namespace, traceId, id, group, llm ? "llm" : "tool", index * 20, 15, {
        status: index % 97 === 0 ? "error" : "ok",
        error: index % 97 === 0 ? `step ${index} failed` : null,
        ...(llm ? { model: index % 2 === 0 ? "gpt-4o" : "claude-sonnet-4-5", provider: index % 2 === 0 ? "openai" : "anthropic", usage: [200 + (index % 300), 40 + (index % 90)] as [number, number], cost_usd: 0.0001 * (1 + (index % 17)) } : {}),
        input: { messages: [{ role: "user", content: `Question ${index}: what do the traces say about step ${index}, and which spans should be looked at first?` }] },
        output: { role: "assistant", content: `Answer ${index}: the spans of step ${index} ran in order; nothing stands out apart from the slow ones.` },
      }),
    );
  }
  return spans;
}

/** The spans in the order the viewer's unfolded tree lists them: real roots first, then the spans whose parent is missing; children by start time, then id. */
export function displayOrder(spans: Span[]): Span[] {
  const ids = new Set(spans.map((one) => one.span_id));
  const byStart = (left: Span, right: Span) => Date.parse(left.start_time) - Date.parse(right.start_time) || left.span_id.localeCompare(right.span_id);
  const childrenOf = new Map<string, Span[]>();
  const top: Span[] = [];
  for (const one of spans) {
    if (one.parent_span_id !== null && ids.has(one.parent_span_id)) childrenOf.set(one.parent_span_id, [...(childrenOf.get(one.parent_span_id) ?? []), one]);
    else top.push(one);
  }
  const ordered: Span[] = [];
  const visit = (one: Span) => {
    ordered.push(one);
    for (const child of [...(childrenOf.get(one.span_id) ?? [])].sort(byStart)) visit(child);
  };
  for (const one of top.filter((item) => item.parent_span_id === null).sort(byStart)) visit(one);
  for (const one of top.filter((item) => item.parent_span_id !== null).sort(byStart)) visit(one);
  return ordered;
}
