import { describe, expect, it } from "vitest";
import type { Span } from "../api/types";
import { costliestSpan, failedPlace, inOrder, longestSpan, modelBreakdown, stepFailed } from "./summary";
import { buildTree, visibleRows } from "./tree";

function span(id: string, parent: string | null, startSecond: number, seconds: number | null, extra: Partial<Span> = {}): Span {
  const at = (second: number) => new Date(Date.UTC(2026, 10, 1, 0, 0, 0, second * 1000)).toISOString();
  return {
    tenant_id: "t",
    namespace: "n",
    trace_id: "trace",
    span_id: id,
    parent_span_id: parent,
    span_type: "tool",
    name: `name-${id}`,
    start_time: at(startSecond),
    end_time: seconds === null ? null : at(startSecond + seconds),
    status: "ok",
    input: null,
    output: null,
    tokens: null,
    cost_usd: null,
    model: null,
    provider: null,
    error: null,
    ...extra,
  };
}

const ids = (nodes: { span: Span }[]) => nodes.map((node) => node.span.span_id);

// root ─ a (error) ─ a1
//      ├ b ─ b1 (timeout)
//      │   └ b2 (error)
//      └ c
// and one span whose parent never arrived: lost (error)
const spans = [
  span("root", null, 0, 20),
  span("a", "root", 1, 3, { status: "error", error: "boom" }),
  span("a1", "a", 1, 2),
  span("b", "root", 5, 10),
  span("b1", "b", 5, 4, { status: "timeout" }),
  span("b2", "b", 9, 6, { status: "error", error: "boom" }),
  span("c", "root", 16, 1),
  span("lost", "gone", 2, 1, { status: "error", error: "late" }),
];
const order = inOrder(buildTree(spans));

describe("inOrder", () => {
  it("lists every span as the unfolded tree does, the spans without a received parent last", () => {
    expect(ids(order)).toEqual(["root", "a", "a1", "b", "b1", "b2", "c", "lost"]);
    const tree = buildTree(spans);
    expect(ids(order)).toEqual(ids(visibleRows(tree, () => false, "").map((row) => row.node)));
  });
});

describe("stepFailed", () => {
  const next = (from: string | undefined) => stepFailed(order, from, 1)?.node.span.span_id;
  const previous = (from: string | undefined) => stepFailed(order, from, -1)?.node.span.span_id;

  it("goes through errors and timeouts in list order", () => {
    expect(next(undefined)).toBe("a");
    expect(next("a")).toBe("b1");
    expect(next("b1")).toBe("b2");
    expect(next("b2")).toBe("lost");
  });

  it("starts from a span that did not fail, too", () => {
    expect(next("a1")).toBe("b1");
    expect(next("root")).toBe("a");
    expect(previous("c")).toBe("b2");
  });

  it("goes round at both ends", () => {
    expect(next("lost")).toBe("a");
    expect(previous("a")).toBe("lost");
    expect(previous("root")).toBe("lost");
    expect(previous(undefined)).toBe("lost");
  });

  it("says where the span stands among the failed ones", () => {
    expect(stepFailed(order, "a", 1)).toMatchObject({ position: 2, of: 4 });
    expect(failedPlace(order, "b2")).toEqual({ position: 3, of: 4 });
    expect(failedPlace(order, "c")).toEqual({ position: 0, of: 4 });
    expect(failedPlace(order, undefined)).toEqual({ position: 0, of: 4 });
  });

  it("has nowhere to go in a trace without failures, or for a selection that is not in the trace", () => {
    const fine = inOrder(buildTree([span("r", null, 0, 1), span("s", "r", 0, 1)]));
    expect(stepFailed(fine, "r", 1)).toBeUndefined();
    expect(stepFailed(fine, undefined, -1)).toBeUndefined();
    expect(next("no-such-span")).toBe("a");
  });
});

describe("longestSpan", () => {
  it("is the longest span without children, not the root", () => {
    expect(longestSpan(order)?.span.span_id).toBe("b2");
  });

  it("leaves unfinished spans out, and gives the first of equals", () => {
    const tree = buildTree([span("r", null, 0, 9), span("open", "r", 0, null), span("x", "r", 1, 2), span("y", "r", 4, 2)]);
    expect(longestSpan(inOrder(tree))?.span.span_id).toBe("x");
  });

  it("is the only span of a one-span trace, and nothing when no span has finished", () => {
    expect(longestSpan(inOrder(buildTree([span("r", null, 0, 1)])))?.span.span_id).toBe("r");
    expect(longestSpan(inOrder(buildTree([span("r", null, 0, null)])))).toBeUndefined();
    expect(longestSpan([])).toBeUndefined();
  });
});

describe("costliestSpan", () => {
  it("is the span with the largest cost of its own", () => {
    const tree = buildTree([span("r", null, 0, 9, { cost_usd: 0.001 }), span("x", "r", 1, 2, { cost_usd: 0.02 }), span("y", "r", 4, 2, { cost_usd: 0.02 }), span("z", "r", 7, 1)]);
    expect(costliestSpan(inOrder(tree))?.span.span_id).toBe("x");
  });

  it("is nothing when no span has a cost", () => {
    expect(costliestSpan(order)).toBeUndefined();
    expect(costliestSpan(inOrder(buildTree([span("r", null, 0, 1, { cost_usd: 0 })])))).toBeUndefined();
  });
});

describe("modelBreakdown", () => {
  const llm = (id: string, start: number, model: string, extra: Partial<Span> = {}) => span(id, "root", start, 1, { span_type: "llm", model, tokens: { prompt: 10, completion: 5, total: 15 }, cost_usd: 0.01, ...extra });
  const breakdown = modelBreakdown(
    inOrder(
      buildTree([
        span("root", null, 0, 30, { span_type: "agent" }),
        llm("m1", 1, "gpt-4o"),
        llm("m2", 2, "gpt-4o", { status: "error", error: "rate limit exceeded" }),
        llm("m3", 3, "claude-sonnet", { status: "timeout" }),
        llm("m4", 4, "gpt-4o", { status: "error", error: "context too long" }),
        llm("m5", 5, "gpt-4o", { status: "error", error: "rate limit exceeded" }),
        llm("m6", 6, "gpt-4o", { status: "timeout", error: "rate limit exceeded" }),
        span("tool", "root", 7, 1, { status: "error", error: "exit 1" }),
      ]),
    ),
  );

  it("counts calls, errors, timeouts, tokens and cost per model, the spans without a model last", () => {
    expect(breakdown.map((entry) => [entry.model, entry.calls, entry.errors, entry.timeouts, entry.tokens])).toEqual([
      ["claude-sonnet", 1, 0, 1, 15],
      ["gpt-4o", 5, 3, 1, 75],
      [null, 2, 1, 0, 0],
    ]);
    expect(breakdown[1]?.costUsd).toBeCloseTo(0.05, 10);
  });

  it("groups a model's failed calls by error text, most frequent first, with the first span of each", () => {
    expect(breakdown[1]?.messages).toEqual([
      { message: "rate limit exceeded", count: 3, timeouts: 1, firstSpanId: "m2" },
      { message: "context too long", count: 1, timeouts: 0, firstSpanId: "m4" },
    ]);
    expect(breakdown[0]?.messages).toEqual([{ message: null, count: 1, timeouts: 1, firstSpanId: "m3" }]);
    expect(breakdown[2]?.messages).toEqual([{ message: "exit 1", count: 1, timeouts: 0, firstSpanId: "tool" }]);
  });

  it("does not list the error text of a span that did not fail", () => {
    const fine = modelBreakdown(inOrder(buildTree([span("r", null, 0, 1, { model: "m", error: "a warning, status ok" })])));
    expect(fine).toEqual([{ model: "m", calls: 1, errors: 0, timeouts: 0, tokens: 0, costUsd: 0, messages: [] }]);
  });

  it("is quick for thousands of spans", () => {
    const many = [span("root", null, 0, 1)];
    for (let index = 0; index < 5000; index += 1) many.push(span(`s${index}`, "root", index, 1, { model: `m${index % 7}`, status: index % 5 === 0 ? "error" : "ok", error: index % 5 === 0 ? `e${index % 3}` : null }));
    const started = performance.now();
    const nodes = inOrder(buildTree(many));
    expect(modelBreakdown(nodes)).toHaveLength(8);
    expect(stepFailed(nodes, "s4990", 1)?.node.span.span_id).toBe("s4995");
    expect(performance.now() - started).toBeLessThan(500);
  });
});
