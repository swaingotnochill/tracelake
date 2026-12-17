import { describe, expect, it } from "vitest";
import type { Span } from "../api/types";
import { type Comparison, alignSiblings, canonical, compareTraces, diffLines, differenceRows, differingFields, findRow, payloadText, routeKey, routeText, routesOf, rowId, rowRoute, rowRouteText } from "./compare";
import { buildTree } from "./tree";

const T0 = Date.UTC(2026, 10, 1);

/** A span that starts and ends so many ms after the trace's start. */
function span(id: string, parent: string | null, name: string, start: number, end: number | null, extra: Partial<Span> = {}): Span {
  return {
    tenant_id: "t",
    namespace: "n",
    trace_id: "trace",
    span_id: id,
    parent_span_id: parent,
    span_type: "tool",
    name,
    start_time: new Date(T0 + start).toISOString(),
    end_time: end === null ? null : new Date(T0 + end).toISOString(),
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

const failed = (error: string): Partial<Span> => ({ status: "error", error });
const summary = (result: Comparison) => result.rows.map((row) => [row.a?.span.span_id ?? null, row.b?.span.span_id ?? null, row.kind]);
const first = (result: Comparison) => (result.first < 0 ? null : [result.rows[result.first]?.a?.span.span_id ?? null, result.rows[result.first]?.b?.span.span_id ?? null]);

describe("routes", () => {
  it("names each span by its root's name and its place among siblings of the same name", () => {
    const tree = buildTree([
      span("r", null, "agent", 0, 100),
      span("c2", "r", "call", 20, 30),
      span("c1", "r", "call", 10, 20),
      span("p", "r", "plan", 0, 10),
      span("g", "c2", "call", 21, 22),
    ]);
    const routes = routesOf(tree);
    expect(routes.get("r")).toEqual({ orphan: false, steps: [{ name: "agent", index: 0 }] });
    expect(routes.get("c1")?.steps).toEqual([{ name: "agent", index: 0 }, { name: "call", index: 0 }]);
    expect(routes.get("c2")?.steps).toEqual([{ name: "agent", index: 0 }, { name: "call", index: 1 }]);
    expect(routes.get("p")?.steps.at(-1)).toEqual({ name: "plan", index: 0 });
    expect(routes.get("g")?.steps).toEqual([{ name: "agent", index: 0 }, { name: "call", index: 1 }, { name: "call", index: 0 }]);
    expect(routeText(routes.get("g") ?? { orphan: false, steps: [] })).toBe("agent › call #2 › call");
  });

  it("orders siblings that start together by span id, and numbers roots of the same name", () => {
    const routes = routesOf(buildTree([span("b", null, "job", 0, 5), span("a", null, "job", 0, 5), span("z", null, "other", 1, 2)]));
    expect(routes.get("a")?.steps).toEqual([{ name: "job", index: 0 }]);
    expect(routes.get("b")?.steps).toEqual([{ name: "job", index: 1 }]);
    expect(routes.get("z")?.steps).toEqual([{ name: "other", index: 0 }]);
  });

  it("marks the routes of spans whose parent was not received, so they never equal a real root's", () => {
    const routes = routesOf(buildTree([span("r", null, "agent", 0, 100), span("o", "gone", "agent", 5, 6), span("oc", "o", "call", 5, 6)]));
    expect(routes.get("o")).toEqual({ orphan: true, steps: [{ name: "agent", index: 0 }] });
    expect(routes.get("oc")?.orphan).toBe(true);
    expect(routeKey(routes.get("o") ?? { orphan: false, steps: [] })).not.toBe(routeKey(routes.get("r") ?? { orphan: false, steps: [] }));
    expect(routeText(routes.get("oc") ?? { orphan: false, steps: [] })).toBe("(parent not received) › agent › call");
  });

  it("gives different keys to a name with odd characters and to a longer route", () => {
    const one = routeKey({ orphan: false, steps: [{ name: 'a","b', index: 0 }] });
    const two = routeKey({ orphan: false, steps: [{ name: "a", index: 0 }, { name: "b", index: 0 }] });
    expect(one).not.toBe(two);
    // A span that is itself called like the orphan mark is still not an orphan.
    expect(routeKey({ orphan: false, steps: [{ name: "parent not received", index: 0 }] })).not.toBe(routeKey({ orphan: true, steps: [] }));
  });
});

describe("pairing", () => {
  const a = [span("a1", null, "agent", 0, 100), span("a2", "a1", "plan", 0, 10), span("a3", "a1", "call", 10, 20), span("a4", "a1", "call", 20, 30), span("a5", "a1", "answer", 30, 100)];

  it("pairs spans with equal routes whatever their ids, and lists the rest as only in A or only in B", () => {
    const b = [span("b1", null, "agent", 0, 50), span("b2", "b1", "plan", 0, 10), span("b3", "b1", "call", 10, 20), span("b9", "b1", "extra", 20, 25), span("b5", "b1", "answer", 25, 50)];
    const result = compareTraces(a, b);
    expect(summary(result)).toEqual([
      ["a1", "b1", "same"],
      ["a2", "b2", "same"],
      ["a3", "b3", "same"],
      ["a4", null, "onlyA"],
      [null, "b9", "onlyB"],
      ["a5", "b5", "same"],
    ]);
    expect(result.counts).toEqual({ same: 4, different: 0, onlyA: 1, onlyB: 1 });
    expect(result.rows.map((row) => row.depth)).toEqual([0, 1, 1, 1, 1, 1]);
    expect(result.rows.map((row) => row.parent)).toEqual([-1, 0, 0, 0, 0, 0]);
    expect(result.rows[0]?.hasChildren).toBe(true);
    expect(result.rows[3]).toMatchObject({ name: "call", indexA: 1, indexB: null });
    expect(rowRoute(result.rows, 3)).toEqual({ orphan: false, steps: [{ name: "agent", index: 0 }, { name: "call", index: 1 }] });
    // The rows' routes are the routes of their spans in either trace.
    expect(routeKey(rowRoute(result.rows, 5))).toBe(routeKey(routesOf(result.b).get("b5") ?? { orphan: true, steps: [] }));
  });

  it("a trace compared with itself is all the same, and has no first difference", () => {
    const result = compareTraces(a, a);
    expect(result.counts).toEqual({ same: 5, different: 0, onlyA: 0, onlyB: 0 });
    expect(result.first).toBe(-1);
  });

  it("keeps a whole subtree on one side when its top has no partner", () => {
    const b = [span("b1", null, "agent", 0, 50), span("x", "b1", "sub-agent", 10, 40), span("y", "x", "call", 11, 12)];
    const result = compareTraces([span("a1", null, "agent", 0, 50)], b);
    expect(summary(result)).toEqual([
      ["a1", "b1", "same"],
      [null, "x", "onlyB"],
      [null, "y", "onlyB"],
    ]);
    expect(result.rows[2]?.depth).toBe(2);
  });

  it("pairs spans whose parent was not received only with each other, after the real roots", () => {
    const left = [span("r", null, "agent", 0, 10), span("o", "gone", "agent", 2, 3)];
    const right = [span("r", null, "agent", 0, 10), span("q", "lost", "agent", 2, 3), span("q2", "lost", "tool", 1, 2)];
    const result = compareTraces(left, right);
    expect(summary(result)).toEqual([
      ["r", "r", "same"],
      [null, "q2", "onlyB"],
      ["o", "q", "same"],
    ]);
    expect(result.rows.map((row) => row.orphan)).toEqual([false, true, true]);
    expect(rowRoute(result.rows, 2)).toEqual({ orphan: true, steps: [{ name: "agent", index: 0 }] });
    // An orphan called like the root is not paired with the root of a trace that has no orphans.
    expect(summary(compareTraces([span("o", "gone", "agent", 0, 1)], [span("r", null, "agent", 0, 1)]))).toEqual([
      [null, "r", "onlyB"],
      ["o", null, "onlyA"],
    ]);
  });

  it("treats spans cut out of a loop of parent links as parent not received, on both sides alike", () => {
    const looped = [span("r", null, "agent", 0, 10), span("x", "y", "ping", 1, 2), span("y", "x", "pong", 2, 3)];
    const result = compareTraces(looped, looped);
    expect(result.a.loops).toBe(1);
    expect(summary(result)).toEqual([
      ["r", "r", "same"],
      ["x", "x", "same"],
      ["y", "y", "same"],
    ]);
    expect(result.rows.map((row) => row.orphan)).toEqual([false, true, true]);
    // Against a trace without the loop, they pair with nothing that has a real root above it.
    expect(summary(compareTraces(looped, [span("r", null, "agent", 0, 10), span("x", "r", "ping", 1, 2)]))).toEqual([
      ["r", "r", "same"],
      [null, "x", "onlyB"],
      ["x", null, "onlyA"],
      ["y", null, "onlyA"],
    ]);
  });

  it("pairs like-named siblings by position when both traces have as many", () => {
    const left = [span("r", null, "agent", 0, 100), span("a1", "r", "fetch", 10, 20, { input: "alpha" }), span("a2", "r", "fetch", 20, 30, { input: "beta" })];
    const right = [span("r", null, "agent", 0, 100), span("b1", "r", "fetch", 10, 20, { input: "beta" }), span("b2", "r", "fetch", 20, 30, { input: "alpha" })];
    // The same calls in another order: first with first, second with second.
    expect(summary(compareTraces(left, right))).toEqual([
      ["r", "r", "same"],
      ["a1", "b1", "different"],
      ["a2", "b2", "different"],
    ]);
  });

  it("when one trace has an extra like-named sibling, lines up the ones that did the same and leaves the extra one alone", () => {
    const step = (id: string, at: number, question: string) => span(id, "r", "step", at, at + 5, { input: question, output: `answer to ${question}` });
    const left = [span("r", null, "agent", 0, 100), step("c1", 10, "q1"), step("c2", 20, "q2"), step("c3", 30, "q3")];
    const right = [span("r", null, "agent", 0, 100), step("c1", 10, "q1"), step("cX", 20, "new"), step("c2", 30, "q2"), step("c3", 40, "q3")];
    const result = compareTraces(left, right);
    expect(summary(result)).toEqual([
      ["r", "r", "same"],
      ["c1", "c1", "same"],
      [null, "cX", "onlyB"],
      ["c2", "c2", "same"],
      ["c3", "c3", "same"],
    ]);
    expect(result.rows.map((row) => [row.indexA, row.indexB])).toEqual([[0, 0], [0, 0], [null, 1], [1, 2], [2, 3]]);
    expect(first(result)).toEqual([null, "cX"]);
    // And a call one trace left out.
    expect(summary(compareTraces(right, left)).filter(([, , kind]) => kind !== "same")).toEqual([["cX", null, "onlyA"]]);
  });

  it("between the spans that did the same, pairs the rest by position", () => {
    const node = (id: string, at: number, input: string) => buildTree([span(id, null, "step", at, at + 1, { input })]).roots[0] as ReturnType<typeof buildTree>["roots"][number];
    const one = [node("a", 0, "same-1"), node("x", 1, "changed"), node("c", 2, "same-2")];
    const two = [node("a", 0, "same-1"), node("y", 1, "other"), node("z", 2, "extra"), node("c", 3, "same-2")];
    expect(alignSiblings(one, two)).toEqual([[0, 0], [1, 1], [null, 2], [2, 3]]);
    expect(alignSiblings(two, one)).toEqual([[0, 0], [1, 1], [2, null], [3, 2]]);
    // Nothing alike: by position, the surplus at the end.
    expect(alignSiblings([node("p", 0, "1")], [node("q", 0, "2"), node("r", 1, "3")])).toEqual([[0, 0], [null, 1]]);
    expect(alignSiblings([], [node("q", 0, "2")])).toEqual([[null, 0]]);
    // As many on both sides: by position, whatever they did.
    expect(alignSiblings([node("p", 0, "1"), node("q", 1, "2")], [node("q", 0, "2"), node("p", 1, "1")])).toEqual([[0, 0], [1, 1]]);
  });

  it("copes with empty traces", () => {
    expect(compareTraces([], []).rows).toEqual([]);
    expect(summary(compareTraces([], [span("r", null, "agent", 0, 1)]))).toEqual([[null, "r", "onlyB"]]);
  });

  it("does not overflow the stack on a chain thousands of spans deep", () => {
    const chain = Array.from({ length: 6000 }, (_, index) => span(`s${index}`, index === 0 ? null : `s${index - 1}`, "step", index, index + 1));
    const result = compareTraces(chain, chain);
    expect(result.rows).toHaveLength(6000);
    expect(result.rows.at(-1)?.depth).toBe(5999);
  });
});

describe("what differs in a pair", () => {
  const base = span("s", null, "call", 0, 10, { input: { q: "x", n: [1, 2] }, output: "fine", model: "m1", tokens: { prompt: 1, completion: 2, total: 3 }, cost_usd: 0.5, attributes: { k: 1 }, tags: ["b", "a"] });

  it("finds each field, and ignores the order of keys and tags", () => {
    expect(differingFields(base, { ...base, input: { n: [1, 2], q: "x" }, tags: ["a", "b"] })).toEqual([]);
    expect(differingFields(base, { ...base, input: { q: "x", n: [2, 1] } })).toEqual(["input"]);
    expect(differingFields(base, { ...base, status: "error", error: "boom", output: null })).toEqual(["status", "error", "output"]);
    expect(differingFields(base, { ...base, model: "m2", provider: "p", span_type: { custom: "x" } })).toEqual(["model", "type", "provider"]);
    expect(differingFields(base, { ...base, tokens: { prompt: 1, completion: 3, total: 4 }, cost_usd: 0.6, attributes: { k: 2 }, scores: [{ name: "s", value: 1 }] })).toEqual(["tokens", "cost", "scores", "attributes"]);
  });

  it("does not count the ids or the times", () => {
    expect(differingFields(base, { ...base, span_id: "other", trace_id: "t2", parent_span_id: "p", start_time: "2026-11-02T00:00:00Z", end_time: "2026-11-02T00:00:09Z" })).toEqual([]);
  });

  it("counts a span that has finished against one that has not", () => {
    expect(differingFields(base, { ...base, end_time: null })).toEqual(["finished"]);
    expect(differingFields({ ...base, end_time: null }, { ...base, end_time: null })).toEqual([]);
    const result = compareTraces([span("r", null, "agent", 0, 5000)], [span("r", null, "agent", 0, null)]);
    // Decisive, and timed when the one that finished did.
    expect(result.rows[0]).toMatchObject({ kind: "different", fields: ["finished"], decisive: true, time: 5000 });
  });

  it("takes no tokens and no cost for zero of them", () => {
    const none = { ...base, tokens: null, cost_usd: null };
    expect(differingFields(none, { ...base, tokens: { prompt: 0, completion: 0, total: 0 }, cost_usd: 0 })).toEqual([]);
    expect(differingFields(none, { ...base, tokens: { prompt: 0, completion: 1, total: 1 }, cost_usd: 0 })).toEqual(["tokens"]);
    expect(differingFields(none, { ...base, tokens: null, cost_usd: 0.001 })).toEqual(["cost"]);
  });

  it("marks a pair that differs only in attributes, tokens or cost as different but not decisive", () => {
    const result = compareTraces([base], [{ ...base, attributes: { k: 2 }, cost_usd: 1 }]);
    expect(result.rows[0]).toMatchObject({ kind: "different", fields: ["cost", "attributes"], decisive: false, time: null });
    expect(result.first).toBe(-1);
  });

  it("treats a different run time alone as the same", () => {
    const result = compareTraces([base], [{ ...base, end_time: new Date(T0 + 5000).toISOString() }]);
    expect(result.rows[0]?.kind).toBe("same");
  });
});

describe("first difference", () => {
  // Like a generator twin: B fails at "patch" and stops; A goes on.
  const a = [
    span("1", null, "agent", 0, 1000),
    span("2", "1", "plan", 0, 100),
    span("3", "1", "attempt", 100, 900),
    span("4", "3", "edit", 100, 300),
    span("5", "3", "patch", 300, 400),
    span("6", "3", "tests", 400, 900),
    span("7", "1", "summary", 900, 1000),
  ];

  it("is the failing step, not its parents that failed with it nor the steps the other run went on to do", () => {
    const b = [span("1", null, "agent", 0, 330, failed("patch failed")), span("2", "1", "plan", 0, 100), span("3", "1", "attempt", 100, 325, failed("child failed")), span("4", "3", "edit", 100, 300), span("5", "3", "patch", 300, 320, failed("HTTP 503"))];
    const result = compareTraces(a, b);
    expect(first(result)).toEqual(["5", "5"]);
    expect(result.rows[result.first]?.time).toBe(320);
    // Both ways round.
    expect(first(compareTraces(b, a))).toEqual(["5", "5"]);
  });

  it("still is the failing step when the failure took longer than the good call did", () => {
    const b = [span("1", null, "agent", 0, 700, failed("patch failed")), span("2", "1", "plan", 0, 100), span("3", "1", "attempt", 100, 700, failed("child failed")), span("4", "3", "edit", 100, 300), span("5", "3", "patch", 300, 700, failed("timeout"))];
    const result = compareTraces(a, b);
    expect(first(result)).toEqual(["5", "5"]);
    // The earlier of the two ends: from 400 ms on, A had a result B did not have.
    expect(result.rows[result.first]?.time).toBe(400);
  });

  it("is the failing step when the other run's next step is a deeper span that starts at that very moment", () => {
    // A's "plan" ends at 100 and its first attempt, with a child, starts at 100; B's "plan" fails at 100.
    const b = [span("1", null, "agent", 0, 100, failed("plan failed")), span("2", "1", "plan", 0, 100, failed("HTTP 503"))];
    expect(first(compareTraces(a, b))).toEqual(["2", "2"]);
  });

  it("is the failed call among calls that started together, not a sibling the other run never made", () => {
    const left = [span("1", null, "rag", 0, 500), span("2", "1", "retrieve", 0, 200), span("3", "2", "search", 0, 100), span("4", "2", "search", 0, 140), span("5", "2", "search", 0, 180), span("6", "1", "answer", 200, 500)];
    const right = [span("1", null, "rag", 0, 60, failed("search failed")), span("2", "1", "retrieve", 0, 55, failed("child failed")), span("3", "2", "search", 0, 100), span("4", "2", "search", 0, 50, failed("HTTP 503"))];
    expect(first(compareTraces(left, right))).toEqual(["4", "4"]);
  });

  it("is the extra failed call of a retry, which has no partner; the call it repeats keeps its own", () => {
    // B calls "patch" twice: a failed call, a pause, then the call A made. Everything after is later in B.
    const b = [
      span("1", null, "agent", 0, 1600),
      span("2", "1", "plan", 0, 100),
      span("3", "1", "attempt", 100, 1500),
      span("4", "3", "edit", 100, 300),
      span("5-retry", "3", "patch", 300, 400, failed("HTTP 503, retrying")),
      span("5", "3", "patch", 900, 1000),
      span("6", "3", "tests", 1000, 1500),
      span("7", "1", "summary", 1500, 1600),
    ];
    const result = compareTraces(a, b);
    expect(first(result)).toEqual([null, "5-retry"]);
    expect(result.rows[result.first]?.time).toBe(300);
    expect(summary(result).filter(([, , kind]) => kind !== "same")).toEqual([[null, "5-retry", "onlyB"]]);
    // The repeated call is the first "patch" in A and the second in B, and the row says so.
    const repeated = result.rows.findIndex((row) => row.a?.span.span_id === "5");
    expect(result.rows[repeated]).toMatchObject({ kind: "same", indexA: 0, indexB: 1 });
    expect(rowRouteText(result.rows, repeated)).toBe("agent › attempt › patch in A · agent › attempt › patch #2 in B");
    expect(rowRouteText(result.rows, result.first)).toBe("agent › attempt › patch");
    expect(rowRoute(result.rows, repeated, "b").steps.at(-1)).toEqual({ name: "patch", index: 1 });
  });

  it("takes a pair's start when its input or model differ, and its end when its result differs", () => {
    const one = [span("1", null, "agent", 0, 1000), span("2", "1", "early", 100, 800, { output: "x" }), span("3", "1", "late", 500, 600, { input: "x" })];
    const two = [span("1", null, "agent", 0, 1000), span("2", "1", "early", 100, 800, { output: "y" }), span("3", "1", "late", 500, 600, { input: "y" })];
    const result = compareTraces(one, two);
    // "late" started (500) before "early" ended (800).
    expect(first(result)).toEqual(["3", "3"]);
    expect(result.rows.map((row) => row.time)).toEqual([null, 800, 500]);
    const models = compareTraces([span("0", null, "agent", 0, 900), span("1", "0", "llm", 100, 900, { model: "m1" })], [span("0", null, "agent", 0, 900), span("1", "0", "llm", 100, 900, { model: "m2" })]);
    expect(models.rows[1]?.time).toBe(100);
  });

  it("uses each trace's own clock: offsets from its own start", () => {
    const later = (spans: Span[]) => spans.map((item) => ({ ...item, start_time: new Date(Date.parse(item.start_time) + 86_400_000).toISOString(), end_time: item.end_time === null ? null : new Date(Date.parse(item.end_time) + 86_400_000).toISOString() }));
    const b = later([span("1", null, "agent", 0, 1000), span("2", "1", "plan", 0, 100, { output: "other" })]);
    const result = compareTraces(a, b);
    expect(first(result)).toEqual(["2", "2"]);
    expect(result.rows[result.first]?.time).toBe(100);
  });

  it("counts a pair of which one side has not finished from the other side's end, and from its start when neither has", () => {
    const result = compareTraces([span("1", null, "agent", 0, 1000), span("2", "1", "call", 200, 300)], [span("1", null, "agent", 0, 1000), span("2", "1", "call", 200, null, { status: "timeout" })]);
    expect(result.rows[1]).toMatchObject({ fields: ["status", "finished"], time: 300 });
    const open = compareTraces([span("1", null, "agent", 0, 1000), span("2", "1", "call", 200, null)], [span("1", null, "agent", 0, 1000), span("2", "1", "call", 250, null, { status: "timeout" })]);
    expect(open.rows[1]).toMatchObject({ fields: ["status"], time: 200 });
  });

  it("counts a span only one trace has from its own start", () => {
    const one = [span("1", null, "agent", 0, 1000), span("2", "1", "extra", 100, 200), span("3", "1", "sub", 300, 900), span("4", "3", "deep", 950, 960)];
    const two = [span("1", null, "agent", 0, 500), span("3", "1", "sub", 300, 400)];
    const result = compareTraces(one, two);
    expect(result.rows.map((row) => [row.a?.span.span_id, row.time])).toEqual([["1", null], ["2", 100], ["3", null], ["4", 950]]);
    expect(first(result)).toEqual(["2", null]);
    // A one-sided subtree: its spans do not come before its top.
    const sub = compareTraces([span("1", null, "agent", 0, 100)], [span("1", null, "agent", 0, 400), span("x", "1", "sub", 10, 300), span("y", "x", "call", 5, 30)]);
    expect(sub.rows.map((row) => row.time)).toEqual([null, 10, 10]);
    expect(first(sub)).toEqual([null, "x"]);
  });

  it("an extra call made early is the first difference, not the later step whose input it changed", () => {
    // A: plan, then generate. B: plan, a web search at 1.0 s, then generate with another input.
    const one = [span("1", null, "agent", 0, 10_000), span("2", "1", "plan", 0, 900), span("3", "1", "generate", 2000, 5000, { input: "plan" })];
    const two = [span("1", null, "agent", 0, 10_000), span("2", "1", "plan", 0, 900), span("w", "1", "web-search", 1000, 1900), span("3", "1", "generate", 2000, 5000, { input: "plan and search results" })];
    const result = compareTraces(one, two);
    expect(first(result)).toEqual([null, "w"]);
    expect(result.rows[result.first]?.time).toBe(1000);
    // The same when only the root's output differs, ten seconds in; and the other way round, a call B skipped.
    const late = compareTraces([...one.slice(1), { ...(one[0] as Span), output: "a" }], [...two.slice(1, 3), { ...(two[3] as Span), input: "plan" }, { ...(two[0] as Span), output: "b" }]);
    expect(first(late)).toEqual([null, "w"]);
    expect(first(compareTraces(two, one))).toEqual(["w", null]);
  });

  it("where a parent failed in one trace only, what the other went on to do under it does not come before that failure", () => {
    // B's "sub" fails at 400 because of "call"; A's "sub" goes on to "more" at 350, before B's call had failed.
    const one = [span("1", null, "agent", 0, 1000), span("2", "1", "sub", 100, 900), span("3", "2", "call", 100, 390), span("4", "2", "more", 350, 800)];
    const two = [span("1", null, "agent", 0, 410, failed("sub failed")), span("2", "1", "sub", 100, 400, failed("call failed")), span("3", "2", "call", 100, 395, failed("HTTP 503"))];
    const result = compareTraces(one, two);
    // "more": not before 400, when B's "sub" ended; the failed call (390, the earlier end) comes first.
    expect(result.rows.map((row) => [row.a?.span.span_id, row.time])).toEqual([["1", 410], ["2", 400], ["3", 390], ["4", 400]]);
    expect(first(result)).toEqual(["3", "3"]);
  });

  it("at the same moment prefers a pair that differs to a one-sided span, and a child to its parent", () => {
    const one = [span("1", null, "agent", 0, 300, { output: "a" }), span("2", "1", "step", 100, 300, { output: "a" })];
    const two = [span("1", null, "agent", 0, 300, { output: "b" }), span("2", "1", "step", 100, 300, { output: "b" })];
    expect(first(compareTraces(one, two))).toEqual(["2", "2"]);
    const extra = [...two, span("3", "1", "more", 300, 300)];
    expect(first(compareTraces(one, extra))).toEqual(["2", "2"]);
  });

  it("leaves out differences in attributes, tokens, cost and run time", () => {
    const b = a.map((item) => ({ ...item, attributes: { role: "b" }, cost_usd: 1, end_time: new Date(Date.parse(item.end_time ?? item.start_time) + 7).toISOString() }));
    expect(compareTraces(a, b).first).toBe(-1);
  });
});

describe("rows in the address and the differences filter", () => {
  const a = [span("1", null, "agent", 0, 100), span("2", "1", "plan", 0, 10), span("3", "1", "sub", 10, 90), span("4", "3", "call", 10, 20), span("5", "1", "end", 90, 100)];
  const b = [span("1", null, "agent", 0, 100), span("2", "1", "plan", 0, 10), span("3", "1", "sub", 10, 90), span("4", "3", "call", 10, 20, { output: "x" }), span("9", "1", "new", 95, 96), span("5", "1", "end", 90, 100)];
  const result = compareTraces(a, b);

  it("names a row by its span in A, or in B when only B has it", () => {
    expect(result.rows.map(rowId)).toEqual(["a:1", "a:2", "a:3", "a:4", "a:5", "b:9"]);
    expect(findRow(result.rows, "a:4")).toBe(3);
    expect(findRow(result.rows, "b:9")).toBe(5);
    expect(findRow(result.rows, "b:4")).toBe(3);
    expect(findRow(result.rows, "a:9")).toBe(-1);
    expect(findRow(result.rows, "4")).toBe(-1);
    expect(findRow(result.rows, undefined)).toBe(-1);
  });

  it("keeps the differing rows and the rows above them", () => {
    expect(differenceRows(result.rows)).toEqual([0, 2, 3, 5]);
    expect(differenceRows(compareTraces(a, a).rows)).toEqual([]);
  });
});

describe("text difference", () => {
  const ops = (left: string, right: string) => diffLines(left, right).map((line) => `${line.op === "same" ? " " : line.op === "add" ? "+" : "-"}${line.text}`);

  it("marks removed and added lines and keeps the rest", () => {
    expect(ops("a\nb\nc\nd", "a\nx\nc\nd\ne")).toEqual([" a", "-b", "+x", " c", " d", "+e"]);
    expect(ops("same", "same")).toEqual([" same"]);
    expect(ops("", "a\nb")).toEqual(["+a", "+b"]);
    expect(ops("a\nb", "")).toEqual(["-a", "-b"]);
    expect(ops("", "")).toEqual([]);
  });

  it("numbers the lines of each side", () => {
    expect(diffLines("a\nb\nc", "a\nc\nd")).toEqual([
      { op: "same", text: "a", a: 1, b: 1 },
      { op: "remove", text: "b", a: 2, b: null },
      { op: "same", text: "c", a: 3, b: 2 },
      { op: "add", text: "d", a: null, b: 3 },
    ]);
  });

  it("always gives back both texts, line for line, with as few changes as possible", () => {
    // A small fixed random generator, so a failure can be repeated.
    let seed = 12345;
    const random = (below: number) => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return seed % below;
    };
    for (let round = 0; round < 300; round += 1) {
      const left = Array.from({ length: random(12) }, () => "abcd"[random(4)]).join("\n");
      const right = Array.from({ length: random(12) }, () => "abcd"[random(4)]).join("\n");
      const lines = diffLines(left, right);
      expect(lines.filter((line) => line.op !== "add").map((line) => line.text).join("\n")).toBe(left);
      expect(lines.filter((line) => line.op !== "remove").map((line) => line.text).join("\n")).toBe(right);
      // The shortest script: as many kept lines as the longest common subsequence has.
      expect(lines.filter((line) => line.op === "same").length).toBe(lcs(left === "" ? [] : left.split("\n"), right === "" ? [] : right.split("\n")));
    }
  });

  it("gives up lining up texts that are too different, and still shows both", () => {
    const left = Array.from({ length: 2000 }, (_, index) => `left ${index}`).join("\n");
    const right = Array.from({ length: 2000 }, (_, index) => `right ${index}`).join("\n");
    const lines = diffLines(`top\n${left}\nbottom`, `top\n${right}\nbottom`);
    expect(lines).toHaveLength(4002);
    expect(lines[0]).toMatchObject({ op: "same", text: "top" });
    expect(lines[1]).toMatchObject({ op: "remove", text: "left 0", a: 2 });
    expect(lines[2001]).toMatchObject({ op: "add", text: "right 0", b: 2 });
    expect(lines.at(-1)).toMatchObject({ op: "same", text: "bottom", a: 2002, b: 2002 });
  });

  it("is quick on a long text with one changed line", () => {
    const left = Array.from({ length: 50_000 }, (_, index) => `line ${index}`);
    const right = [...left];
    right[25_000] = "changed";
    const started = performance.now();
    const lines = diffLines(left.join("\n"), right.join("\n"));
    expect(lines.filter((line) => line.op !== "same").map((line) => line.text)).toEqual(["line 25000", "changed"]);
    expect(performance.now() - started).toBeLessThan(1000);
  });
});

function lcs(a: string[], b: string[]): number {
  const table = Array.from({ length: a.length + 1 }, () => new Array<number>(b.length + 1).fill(0));
  for (let i = 1; i <= a.length; i += 1) for (let j = 1; j <= b.length; j += 1) (table[i] as number[])[j] = a[i - 1] === b[j - 1] ? ((table[i - 1] as number[])[j - 1] as number) + 1 : Math.max((table[i - 1] as number[])[j] as number, (table[i] as number[])[j - 1] as number);
  return (table[a.length] as number[])[b.length] as number;
}

describe("payload text", () => {
  it("shows text as it is and JSON indented with sorted keys", () => {
    expect(payloadText("plain\ntext")).toBe("plain\ntext");
    expect(payloadText({ b: 1, a: [true, null] })).toBe('{\n  "a": [\n    true,\n    null\n  ],\n  "b": 1\n}');
    expect(payloadText(null)).toBe("");
    expect(payloadText(0)).toBe("0");
    expect(canonical({ b: 1, a: 2 })).toBe(canonical({ a: 2, b: 1 }));
    expect(canonical([1, 2])).not.toBe(canonical([2, 1]));
  });
});
