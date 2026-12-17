import { describe, expect, it } from "vitest";
import type { Span } from "../api/types";
import { ancestorIds, buildTree, isCollapsed, toggleException, visibleRows } from "./tree";

function span(id: string, parent: string | null, startSecond: number, extra: Partial<Span> = {}): Span {
  const at = (second: number) => new Date(Date.UTC(2026, 10, 1, 0, 0, second)).toISOString();
  return {
    tenant_id: "t",
    namespace: "n",
    trace_id: "trace",
    span_id: id,
    parent_span_id: parent,
    span_type: "tool",
    name: `name-${id}`,
    start_time: at(startSecond),
    end_time: at(startSecond + 1),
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

const ids = (rows: { node: { span: Span } }[]) => rows.map((row) => row.node.span.span_id);
const nothingCollapsed = () => false;

describe("buildTree", () => {
  it("nests children under parents in start order, whatever the input order", () => {
    const tree = buildTree([span("c", "a", 3), span("b", "a", 2), span("a", null, 1), span("d", "b", 4)]);
    expect(ids(visibleRows(tree, nothingCollapsed, ""))).toEqual(["a", "b", "d", "c"]);
    expect(tree.byId.get("d")?.depth).toBe(2);
  });

  it("keeps spans with a missing parent as orphan roots", () => {
    const tree = buildTree([span("a", null, 1), span("x", "gone", 2)]);
    expect(tree.roots.map((root) => root.span.span_id)).toEqual(["a", "x"]);
    expect(tree.byId.get("x")?.orphan).toBe(true);
    expect(tree.byId.get("a")?.orphan).toBe(false);
    expect(tree.orphans).toBe(1);
  });

  it("lists the spans whose parent was not received after every real root, whatever their start times", () => {
    const tree = buildTree([span("late-root", null, 9), span("early-orphan", "gone", 1), span("root", null, 5), span("orphan", "gone-too", 7), span("child", "early-orphan", 2)]);
    expect(tree.roots.map((root) => root.span.span_id)).toEqual(["root", "late-root", "early-orphan", "orphan"]);
    expect(tree.orphans).toBe(2);
    // One span sits under the two: the heading says "2 spans, with 1 more under them".
    expect(tree.orphanDescendants).toBe(1);
    expect(buildTree([span("a", null, 1), span("b", "a", 2)]).orphanDescendants).toBe(0);
    expect(ids(visibleRows(tree, nothingCollapsed, ""))).toEqual(["root", "late-root", "early-orphan", "child", "orphan"]);
    // The child of an orphan has its parent: only the top of the lost branch is in the group.
    expect(tree.byId.get("child")?.orphan).toBe(false);
    expect(tree.byId.get("child")?.depth).toBe(1);
    expect(buildTree([span("a", null, 1)]).orphans).toBe(0);
  });

  it("marks where a parent loop was cut, apart from a parent that is simply missing", () => {
    const tree = buildTree([span("r", null, 0), span("a", "b", 1), span("b", "a", 2), span("x", "gone", 3)]);
    expect(tree.orphans).toBe(2);
    const cut = tree.roots.filter((root) => root.loop);
    expect(cut).toHaveLength(1);
    expect(cut[0]?.orphan).toBe(true);
    expect(tree.byId.get("x")).toMatchObject({ orphan: true, loop: false });
    expect(tree.loops).toBe(1);
    // A span that is its own parent is a loop of one.
    const self = buildTree([span("s", "s", 1)]);
    expect(self.byId.get("s")).toMatchObject({ orphan: true, loop: true });
    expect(self).toMatchObject({ orphans: 1, loops: 1 });
  });

  it("survives parent cycles and self-parents", () => {
    const tree = buildTree([span("a", "b", 1), span("b", "a", 2), span("s", "s", 3)]);
    expect(ids(visibleRows(tree, nothingCollapsed, "")).sort()).toEqual(["a", "b", "s"]);
  });

  it("handles an empty trace and several roots", () => {
    expect(visibleRows(buildTree([]), nothingCollapsed, "")).toEqual([]);
    const tree = buildTree([span("r2", null, 5), span("r1", null, 1)]);
    expect(tree.roots.map((root) => root.span.span_id)).toEqual(["r1", "r2"]);
  });

  it("computes bounds and totals", () => {
    const tree = buildTree([
      span("a", null, 1, { status: "error", tokens: { prompt: 1, completion: 2, total: 3 }, cost_usd: 0.5, model: "m1" }),
      span("b", "a", 2, { status: "timeout", end_time: null, cost_usd: 0.25, model: "m1" }),
    ]);
    expect(tree.endMs - tree.startMs).toBe(1000);
    expect(tree.stats).toEqual({ spans: 2, errors: 1, timeouts: 1, totalTokens: 3, totalCostUsd: 0.75, models: ["m1"] });
  });
});

describe("visibleRows", () => {
  const tree = buildTree([span("a", null, 1), span("b", "a", 2), span("c", "b", 3), span("d", "a", 4, { error: "boom" })]);

  it("hides the children of collapsed spans", () => {
    const rows = visibleRows(tree, (id) => id === "b", "");
    expect(ids(rows)).toEqual(["a", "b", "d"]);
    expect(rows[1]?.collapsed).toBe(true);
  });

  it("shows matches with their ancestors even when collapsed", () => {
    const rows = visibleRows(tree, () => true, "name-c");
    expect(ids(rows)).toEqual(["a", "b", "c"]);
    expect(rows.map((row) => row.match)).toEqual([false, false, true]);
  });

  it("matches on error text, case-insensitively", () => {
    expect(ids(visibleRows(tree, nothingCollapsed, "BOOM"))).toEqual(["a", "d"]);
  });

  it("handles five thousand spans quickly", () => {
    const spans = [span("root", null, 0)];
    for (let index = 0; index < 5000; index += 1) spans.push(span(`s${index}`, index % 7 === 0 ? "root" : `s${index - 1}`, index));
    const started = performance.now();
    const big = buildTree(spans);
    const rows = visibleRows(big, nothingCollapsed, "");
    visibleRows(big, nothingCollapsed, "s49");
    expect(rows.length).toBe(5001);
    expect(performance.now() - started).toBeLessThan(500);
  });
});

describe("fold state", () => {
  it("treats exceptions as the opposite of the default", () => {
    const exceptions = new Set(["a"]);
    expect(isCollapsed("none", exceptions, "a")).toBe(true);
    expect(isCollapsed("none", exceptions, "b")).toBe(false);
    expect(isCollapsed("all", exceptions, "a")).toBe(false);
    expect(isCollapsed("all", exceptions, "b")).toBe(true);
  });

  it("toggles an id in and out of the exceptions", () => {
    expect(toggleException([], "a")).toEqual(["a"]);
    expect(toggleException(["a", "b"], "a")).toEqual(["b"]);
  });
});

describe("ancestorIds", () => {
  it("lists parents nearest first and stops at orphans", () => {
    const tree = buildTree([span("a", null, 1), span("b", "a", 2), span("c", "b", 3), span("x", "gone", 4)]);
    expect(ancestorIds(tree, "c")).toEqual(["b", "a"]);
    expect(ancestorIds(tree, "x")).toEqual([]);
    expect(ancestorIds(tree, "nope")).toEqual([]);
  });
});
