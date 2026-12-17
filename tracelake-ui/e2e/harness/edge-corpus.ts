// Hand-built traces for the cases the generator does not produce: a very large
// trace, broken trees, a huge payload, awkward ids and names. Everything here
// is fixed: no randomness and no clock, so every run posts the same bytes.
import type { Span, SpanStatus, SpanType } from "./span";

export const EDGE_TENANT = "acme";
export const EDGE_NAMESPACE = "edge";

export const EDGE_TRACE_IDS = {
  big: "big-5000",
  orphans: "orphans",
  twoRoots: "two-roots",
  hugePayload: "huge-payload",
  unicode: "trace ünï cödé 1",
  html: "html-names",
  unfinished: "unfinished",
} as const;

export const BIG_TRACE_SPANS = 5000;
export const HUGE_OUTPUT_CHARS = 300 * 1024;
/** A span name that must show up as text, never as markup. */
export const HTML_SPAN_NAME = "<b>bold</b> & co";
/** Set on `window` only if a payload from the html-names trace was run as script. */
export const XSS_GLOBAL = "__tracelake_xss";

export interface EdgeFacts {
  tenant: string;
  namespace: string;
  traces: number;
  spans: number;
  traceIds: typeof EDGE_TRACE_IDS;
  big: {
    traceId: string;
    spans: number;
    depth: number;
    rootSpanId: string;
    /** The last span of the deepest level, far down the list. */
    deepSpanId: string;
    /** The first tool call that failed, and the first that timed out. */
    errorToolSpanId: string;
    timeoutToolSpanId: string;
    spansByType: Record<string, number>;
    spansByStatus: Record<string, number>;
    startTime: string;
    endTime: string;
  };
  orphans: {
    traceId: string;
    spans: number;
    rootSpanId: string;
    /** Spans whose parent_span_id names a span that does not exist. */
    orphanSpanIds: string[];
    missingParentIds: string[];
    /** A real child of one of the orphans. */
    childOfOrphanSpanId: string;
  };
  twoRoots: { traceId: string; spans: number; rootSpanIds: string[] };
  hugePayload: { traceId: string; spans: number; spanId: string; outputChars: number };
  unicode: { traceId: string; spans: number; spanNames: string[] };
  html: { traceId: string; spans: number; spanName: string; spanId: string; scriptSpanId: string; xssGlobal: string };
  unfinished: { traceId: string; spans: number; openSpanIds: string[]; customTypeSpanId: string; zeroDurationSpanId: string };
}

export interface EdgeCorpus {
  spans: Span[];
  facts: EdgeFacts;
}

type Extras = Partial<
  Pick<
    Span,
    "status" | "attributes" | "input" | "output" | "tokens" | "cost_usd" | "model" | "provider" | "error" | "tags" | "scores"
  >
>;

/** Lays spans out along a clock, so children always sit inside their parent. */
class TraceBuilder {
  readonly spans: Span[] = [];
  /** Milliseconds since the epoch. */
  clock: number;

  constructor(
    private readonly traceId: string,
    startIso: string,
  ) {
    this.clock = Date.parse(startIso);
  }

  /** Starts a span now; `close` ends it. */
  open(parent: Span | string | null, type: SpanType, name: string, extras: Extras = {}): Span {
    const span: Span = {
      tenant_id: EDGE_TENANT,
      namespace: EDGE_NAMESPACE,
      trace_id: this.traceId,
      span_id: `s-${String(this.spans.length + 1).padStart(5, "0")}`,
      parent_span_id: typeof parent === "string" ? parent : (parent?.span_id ?? null),
      span_type: type,
      name,
      start_time: iso(this.clock),
      end_time: null,
      status: "ok",
      input: null,
      output: null,
      tokens: null,
      cost_usd: null,
      model: null,
      provider: null,
      error: null,
      ...extras,
    };
    this.spans.push(span);
    return span;
  }

  close(span: Span, extras: Extras = {}): Span {
    Object.assign(span, extras);
    span.end_time = iso(this.clock);
    return span;
  }

  /** A span with no children that takes `durationMs`. */
  leaf(parent: Span | string | null, type: SpanType, name: string, durationMs: number, extras: Extras = {}): Span {
    const span = this.open(parent, type, name, extras);
    this.clock += durationMs;
    return this.close(span);
  }
}

function iso(ms: number): string {
  return new Date(ms).toISOString();
}

const MODELS = [
  { model: "gpt-4o", provider: "openai", inputUsdPerMtok: 2.5, outputUsdPerMtok: 10 },
  { model: "claude-sonnet-4-5", provider: "anthropic", inputUsdPerMtok: 3, outputUsdPerMtok: 15 },
  { model: "gemini-2.5-flash", provider: "google", inputUsdPerMtok: 0.3, outputUsdPerMtok: 2.5 },
] as const;

const TOOLS = ["web-search", "read-page", "run-query", "fetch-document", "calculator"] as const;

function pick<T>(items: readonly T[], n: number): T {
  return items[n % items.length] as T;
}

/** Model, tokens, cost and a chat-shaped payload for the n-th model call. */
function llmCall(n: number, prompt: string, answer: string): Extras {
  const priced = pick(MODELS, n);
  const promptTokens = 200 + ((n * 37) % 900);
  const completionTokens = 40 + ((n * 53) % 300);
  const cost = (promptTokens * priced.inputUsdPerMtok + completionTokens * priced.outputUsdPerMtok) / 1_000_000;
  return {
    model: priced.model,
    provider: priced.provider,
    tokens: { prompt: promptTokens, completion: completionTokens, total: promptTokens + completionTokens },
    cost_usd: Math.round(cost * 1_000_000) / 1_000_000,
    input: {
      messages: [
        { role: "system", content: "You are a careful research assistant." },
        { role: "user", content: prompt },
      ],
    },
    output: { role: "assistant", content: answer, finish_reason: "stop" },
  };
}

/** 20 to 399 ms, spread so neighbouring spans differ. */
function duration(n: number): number {
  return 20 + ((n * 7919) % 380);
}

/**
 * One trace of exactly 5,000 spans, six levels deep:
 * research-agent > phase > task > iteration > tool > model call.
 */
function bigTrace(): Span[] {
  const b = new TraceBuilder(EDGE_TRACE_IDS.big, "2026-11-02T09:00:00.000Z");
  const phases = 10;
  const tasksPerPhase = 10;
  const iterationsPerTask = 4;
  const toolsPerIteration = 3;
  // 1 + 10 + 100 + 100 * 4 * 12 = 4,911 spans; the first 89 tasks get one more.
  const tasksWithFinalStep = 89;
  let call = 0;
  let toolCall = 0;

  const root = b.open(null, "agent", "research-agent", {
    attributes: {
      user_id: "user-0042",
      session_id: "sess-edge-big",
      region: "eu-west-1",
      app_version: "2.4.0",
      experiment: { variant: "treatment" },
    },
    tags: ["edge", "big"],
    input: { task: "Survey the published results on trace storage and summarise the trade-offs." },
  });

  for (let phase = 0; phase < phases; phase++) {
    const phaseSpan = b.open(root, "chain", `phase-${String(phase + 1).padStart(2, "0")}`);
    for (let task = 0; task < tasksPerPhase; task++) {
      const taskNumber = phase * tasksPerPhase + task;
      const taskSpan = b.open(phaseSpan, "agent", `task-${String(taskNumber + 1).padStart(3, "0")}`, {
        attributes: { task_index: taskNumber, phase: phase + 1 },
      });
      let lastIterationFailed = false;

      for (let iteration = 0; iteration < iterationsPerTask; iteration++) {
        const iterationSpan = b.open(taskSpan, "chain", `iteration-${iteration + 1}`);
        let failedChild: Span | undefined;

        call++;
        const rateLimited = call % 173 === 0;
        b.leaf(iterationSpan, "llm", "plan-step", duration(call), {
          ...llmCall(call, `Plan step ${iteration + 1} of task ${taskNumber + 1}.`, "Search, read, then answer."),
          ...(rateLimited
            ? { status: "error", error: "plan-step: provider returned HTTP 429 (rate limited)", output: null, tokens: null, cost_usd: null }
            : {}),
        });

        call++;
        b.leaf(iterationSpan, "retriever", "search-notes", duration(call), {
          input: { query: `notes for task ${taskNumber + 1}`, top_k: 3 },
          output: {
            documents: [
              { id: `note-${call}-a`, score: 0.91, text: "Columnar segments keep scans cheap." },
              { id: `note-${call}-b`, score: 0.78, text: "Hot stores absorb late spans." },
            ],
          },
        });

        call++;
        b.leaf(iterationSpan, "retriever", "rerank", duration(call), {
          model: "rerank-v3.5",
          provider: "cohere",
          cost_usd: 0.002,
          input: { candidates: 2 },
          output: { order: [`note-${call - 1}-b`, `note-${call - 1}-a`] },
        });

        // The tools start 5 ms apart and run side by side.
        const forkAt = b.clock;
        let joinAt = forkAt;
        for (let tool = 0; tool < toolsPerIteration; tool++) {
          toolCall++;
          call++;
          const toolName = pick(TOOLS, toolCall);
          const status: SpanStatus = toolCall % 97 === 11 ? "timeout" : toolCall % 41 === 7 ? "error" : "ok";
          b.clock = forkAt + tool * 5;
          const toolSpan = b.open(iterationSpan, "tool", toolName, {
            input: { query: `task ${taskNumber + 1} lookup ${tool + 1}`, attempt: 1 },
            attributes: { cache_hit: toolCall % 4 === 0, tool: { attempt: 1 } },
          });
          b.clock += status === "timeout" ? 30_000 : duration(call);
          call++;
          if (status === "ok") {
            const summary = llmCall(call, `Summarise the ${toolName} result.`, "Three relevant findings.");
            b.leaf(toolSpan, "llm", "summarize-result", duration(call), summary);
            b.close(toolSpan, { output: { results: 3, bytes: 1024 + (toolCall % 7) * 512 } });
          } else {
            const error =
              status === "timeout" ? `${toolName}: timed out after 30 s` : `${toolName}: upstream returned HTTP 502`;
            const explanation = llmCall(call, `Explain why ${toolName} failed.`, "The upstream service did not answer.");
            b.leaf(toolSpan, "llm", "explain-failure", duration(call), explanation);
            b.close(toolSpan, {
              status,
              error,
              attributes: { cache_hit: false, tool: { attempt: 1 }, http: { status: status === "timeout" ? 504 : 502 } },
            });
            failedChild ??= toolSpan;
          }
          joinAt = Math.max(joinAt, b.clock);
        }
        b.clock = joinAt;

        call++;
        const draft = llmCall(call, `Draft the answer for task ${taskNumber + 1}.`, "Draft answer with two citations.");
        b.leaf(iterationSpan, "llm", "draft-answer", duration(call), draft);

        call++;
        b.leaf(iterationSpan, "eval", "check-answer", duration(call), {
          scores: [
            { name: "groundedness", value: (call % 11) / 10 },
            { name: "relevance", value: ((call * 3) % 11) / 10 },
          ],
        });

        b.close(
          iterationSpan,
          failedChild ? { status: "error", error: `child span ${failedChild.span_id} failed` } : {},
        );
        lastIterationFailed = failedChild !== undefined;
      }

      if (taskNumber < tasksWithFinalStep) {
        call++;
        b.leaf(taskSpan, "llm", "finalize", duration(call), llmCall(call, `Write the final answer for task ${taskNumber + 1}.`, "Final answer."));
      }
      b.close(taskSpan, lastIterationFailed ? { status: "error", error: "last iteration failed" } : {});
    }
    b.close(phaseSpan);
  }

  b.close(root, {
    output: { status: "done", tasks: phases * tasksPerPhase },
    scores: [{ name: "user_feedback", value: 1 }],
  });
  return b.spans;
}

/** Three spans point at parents that were never recorded. */
function orphansTrace(): { spans: Span[]; orphanSpanIds: string[]; missingParentIds: string[]; childOfOrphanSpanId: string } {
  const b = new TraceBuilder(EDGE_TRACE_IDS.orphans, "2026-11-02T10:00:00.000Z");
  const root = b.open(null, "agent", "support-agent", { tags: ["edge", "orphans"], input: { message: "Where is my order?" } });
  b.leaf(root, "llm", "route-intent", 180, llmCall(1, "Classify: where is my order?", "order_status"));
  b.leaf(root, "tool", "lookup-order", 240, { input: { order_id: "A-1001" }, output: { status: "shipped" } });
  b.leaf(root, "llm", "draft-reply", 420, llmCall(2, "Reply to the customer.", "Your order shipped yesterday."));
  b.close(root, { output: { reply: "Your order shipped yesterday." } });

  const first = b.leaf("missing-parent-a", "tool", "late-tool-call", 150, { input: { order_id: "A-1001" }, output: { carrier: "DHL" } });
  const second = b.leaf("missing-parent-a", "llm", "late-summary", 300, llmCall(3, "Summarise the carrier lookup.", "Carrier is DHL."));
  const third = b.open("missing-parent-b", "retriever", "late-search", { input: { query: "shipping policy" } });
  const child = b.leaf(third, "tool", "late-search-fetch", 90, { input: { doc: "policy-7" }, output: { bytes: 2048 } });
  b.clock += 30;
  b.close(third, { output: { documents: [{ id: "policy-7", score: 0.88 }] } });

  return {
    spans: b.spans,
    orphanSpanIds: [first.span_id, second.span_id, third.span_id],
    missingParentIds: ["missing-parent-a", "missing-parent-b"],
    childOfOrphanSpanId: child.span_id,
  };
}

/** Two spans without a parent, overlapping in time. */
function twoRootsTrace(): { spans: Span[]; rootSpanIds: string[] } {
  const b = new TraceBuilder(EDGE_TRACE_IDS.twoRoots, "2026-11-02T10:05:00.000Z");
  const planner = b.open(null, "agent", "planner", { tags: ["edge", "two-roots"], input: { goal: "Refactor the billing module." } });
  b.leaf(planner, "llm", "plan", 600, llmCall(4, "Plan the refactor.", "1. extract 2. test 3. rename"));
  b.leaf(planner, "tool", "read-files", 250, { input: { paths: ["billing/mod.rs"] }, output: { files: 1 } });
  const plannerEnd = b.clock + 2_000;

  b.clock = Date.parse(planner.start_time) + 400;
  const executor = b.open(null, "agent", "executor", { tags: ["edge", "two-roots"], input: { plan: "extract, test, rename" } });
  b.leaf(executor, "llm", "edit", 900, llmCall(5, "Apply step 1.", "diff --git a/billing/mod.rs b/billing/mod.rs"));
  b.leaf(executor, "tool", "apply-patch", 120, { input: { files: 1 }, output: { applied: true } });
  b.leaf(executor, "tool", "run-tests", 1_800, { input: { suite: "billing" }, output: { passed: 42, failed: 0 } });
  b.close(executor, { output: { status: "tests_passed" } });

  b.clock = plannerEnd;
  b.close(planner, { output: { steps: 3 } });
  return { spans: b.spans, rootSpanIds: [planner.span_id, executor.span_id] };
}

/** About 300 KB of numbered lines, so a viewer can be checked at both ends. */
function hugeText(): string {
  const lines: string[] = [];
  let length = 0;
  for (let line = 1; length < HUGE_OUTPUT_CHARS; line++) {
    const text = `Line ${String(line).padStart(5, "0")}: the summary keeps going, and going, well past what fits on one screen.`;
    lines.push(text);
    length += text.length + 1;
  }
  return lines.join("\n").slice(0, HUGE_OUTPUT_CHARS);
}

function hugePayloadTrace(): { spans: Span[]; spanId: string } {
  const b = new TraceBuilder(EDGE_TRACE_IDS.hugePayload, "2026-11-02T10:10:00.000Z");
  const root = b.open(null, "chain", "summarize-document", { tags: ["edge", "huge-payload"], input: { document: "annual-report.pdf" } });
  const big = b.leaf(root, "llm", "summarize", 8_400, {
    ...llmCall(6, "Summarise the annual report in full detail.", ""),
    output: { text: hugeText() },
  });
  b.leaf(root, "eval", "length-check", 15, { scores: [{ name: "too_long", value: 1 }] });
  b.close(root, { output: { status: "done" } });
  return { spans: b.spans, spanId: big.span_id };
}

/** A trace id with spaces and accents; names and payloads in several scripts. */
function unicodeTrace(): { spans: Span[]; spanNames: string[] } {
  const b = new TraceBuilder(EDGE_TRACE_IDS.unicode, "2026-11-02T10:15:00.000Z");
  const root = b.open(null, "agent", "übersetzer-agent", {
    tags: ["edge", "ünï cödé", "日本語"],
    attributes: { "ключ": "значение", customer: "Zoë Müller" },
    input: { text: "Schöne Grüße aus Köln" },
  });
  b.leaf(root, "llm", "翻译 → translate", 700, llmCall(7, "Translate: Schöne Grüße aus Köln", "你好，来自科隆的问候 · مرحبا · 🚀"));
  b.leaf(root, "tool", "emoji-🔧-tool", 130, { input: { emoji: "🔧" }, output: { ok: "✓" } });
  b.close(root, { output: { text: "你好，来自科隆的问候" } });
  return { spans: b.spans, spanNames: b.spans.map((span) => span.name) };
}

/** Names, tags, attributes and payloads that are dangerous if used as markup. */
function htmlTrace(): { spans: Span[]; spanId: string; scriptSpanId: string } {
  const b = new TraceBuilder(EDGE_TRACE_IDS.html, "2026-11-02T10:20:00.000Z");
  const root = b.open(null, "chain", HTML_SPAN_NAME, {
    tags: ["edge", "<i>tag</i>", "a&b"],
    attributes: { "<key>": '<value attr="1">', note: "5 < 6 && 7 > 6" },
    input: { html: `<img src=x onerror="window.${XSS_GLOBAL}=1">` },
  });
  const script = b.leaf(root, "llm", `<script>window.${XSS_GLOBAL}=2</script>`, 350, {
    ...llmCall(8, `<img src=x onerror="window.${XSS_GLOBAL}=3">`, `</pre><script>window.${XSS_GLOBAL}=4</script>`),
    status: "error",
    error: `<i>boom</i> & "quotes" <script>window.${XSS_GLOBAL}=5</script>`,
  });
  b.leaf(root, "tool", "plain & simple", 80, { input: { q: "a&b=c" }, output: { text: "&lt;already escaped&gt; &amp; more" } });
  b.close(root, { status: "error", error: `child span ${script.span_id} failed` });
  return { spans: b.spans, spanId: root.span_id, scriptSpanId: script.span_id };
}

/** Spans that never ended, a custom span type, and a span that took no time. */
function unfinishedTrace(): { spans: Span[]; openSpanIds: string[]; customTypeSpanId: string; zeroDurationSpanId: string } {
  const b = new TraceBuilder(EDGE_TRACE_IDS.unfinished, "2026-11-02T10:25:00.000Z");
  const root = b.open(null, "agent", "long-running-agent", { tags: ["edge", "unfinished"], input: { job: "nightly-reindex" } });
  b.leaf(root, "system", "system-prompt", 1, { input: { text: "You run maintenance jobs." } });
  const zero = b.leaf(root, "tool", "noop", 0, { input: {}, output: {} });
  b.leaf(root, "llm", "plan", 520, llmCall(9, "Plan the reindex.", "Snapshot, rebuild, swap."));
  const custom = b.leaf(root, { custom: "workflow_step" }, "checkpoint", 40, { attributes: { step: 1 } });
  const running = b.open(root, "tool", "rebuild-index", { input: { shards: 12 } });
  // Neither the tool nor the root is closed: both keep end_time null.
  return { spans: b.spans, openSpanIds: [root.span_id, running.span_id], customTypeSpanId: custom.span_id, zeroDurationSpanId: zero.span_id };
}

function countBy(spans: Span[], key: (span: Span) => string): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const span of spans) counts[key(span)] = (counts[key(span)] ?? 0) + 1;
  return counts;
}

function depthOf(spans: Span[]): { depth: number; deepest: Span } {
  const byId = new Map(spans.map((span) => [span.span_id, span]));
  let depth = 0;
  let deepest = spans[0] as Span;
  for (const span of spans) {
    let level = 1;
    for (let at = span; at.parent_span_id !== null; level++) {
      const parent = byId.get(at.parent_span_id);
      if (!parent) break;
      at = parent;
    }
    if (level >= depth) {
      depth = level;
      deepest = span;
    }
  }
  return { depth, deepest };
}

function need<T>(value: T | undefined, what: string): T {
  if (value === undefined) throw new Error(`edge corpus: ${what} is missing`);
  return value;
}

export function buildEdgeCorpus(): EdgeCorpus {
  const big = bigTrace();
  if (big.length !== BIG_TRACE_SPANS) {
    throw new Error(`edge corpus: ${EDGE_TRACE_IDS.big} has ${big.length} spans, expected ${BIG_TRACE_SPANS}`);
  }
  const bigRoot = need(big[0], "big root");
  const { depth, deepest } = depthOf(big);
  const orphans = orphansTrace();
  const twoRoots = twoRootsTrace();
  const huge = hugePayloadTrace();
  const unicode = unicodeTrace();
  const html = htmlTrace();
  const unfinished = unfinishedTrace();

  const spans = [big, orphans.spans, twoRoots.spans, huge.spans, unicode.spans, html.spans, unfinished.spans].flat();
  const facts: EdgeFacts = {
    tenant: EDGE_TENANT,
    namespace: EDGE_NAMESPACE,
    traces: Object.keys(EDGE_TRACE_IDS).length,
    spans: spans.length,
    traceIds: EDGE_TRACE_IDS,
    big: {
      traceId: EDGE_TRACE_IDS.big,
      spans: big.length,
      depth,
      rootSpanId: bigRoot.span_id,
      deepSpanId: deepest.span_id,
      errorToolSpanId: need(big.find((span) => span.span_type === "tool" && span.status === "error"), "a failed tool").span_id,
      timeoutToolSpanId: need(big.find((span) => span.span_type === "tool" && span.status === "timeout"), "a timed-out tool").span_id,
      spansByType: countBy(big, (span) => (typeof span.span_type === "string" ? span.span_type : span.span_type.custom)),
      spansByStatus: countBy(big, (span) => span.status),
      startTime: bigRoot.start_time,
      endTime: need(bigRoot.end_time ?? undefined, "big root end time"),
    },
    orphans: {
      traceId: EDGE_TRACE_IDS.orphans,
      spans: orphans.spans.length,
      rootSpanId: need(orphans.spans[0], "orphans root").span_id,
      orphanSpanIds: orphans.orphanSpanIds,
      missingParentIds: orphans.missingParentIds,
      childOfOrphanSpanId: orphans.childOfOrphanSpanId,
    },
    twoRoots: { traceId: EDGE_TRACE_IDS.twoRoots, spans: twoRoots.spans.length, rootSpanIds: twoRoots.rootSpanIds },
    hugePayload: { traceId: EDGE_TRACE_IDS.hugePayload, spans: huge.spans.length, spanId: huge.spanId, outputChars: HUGE_OUTPUT_CHARS },
    unicode: { traceId: EDGE_TRACE_IDS.unicode, spans: unicode.spans.length, spanNames: unicode.spanNames },
    html: {
      traceId: EDGE_TRACE_IDS.html,
      spans: html.spans.length,
      spanName: HTML_SPAN_NAME,
      spanId: html.spanId,
      scriptSpanId: html.scriptSpanId,
      xssGlobal: XSS_GLOBAL,
    },
    unfinished: {
      traceId: EDGE_TRACE_IDS.unfinished,
      spans: unfinished.spans.length,
      openSpanIds: unfinished.openSpanIds,
      customTypeSpanId: unfinished.customTypeSpanId,
      zeroDurationSpanId: unfinished.zeroDurationSpanId,
    },
  };
  return { spans, facts };
}
