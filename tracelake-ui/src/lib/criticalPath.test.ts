import { describe, expect, it } from "vitest";
import type { Span } from "../api/types";
import { criticalPath, hidesPath, markedStretches } from "./criticalPath";
import { buildTree } from "./tree";

const T0 = Date.UTC(2026, 10, 1);
/** A span from `start` to `end`, in seconds after T0; `end` null for one that has not finished. */
function span(id: string, parent: string | null, start: number, end: number | null): Span {
  const at = (second: number) => new Date(T0 + second * 1000).toISOString();
  return {
    tenant_id: "t",
    namespace: "n",
    trace_id: "trace",
    span_id: id,
    parent_span_id: parent,
    span_type: "tool",
    name: id,
    start_time: at(start),
    end_time: end === null ? null : at(end),
    status: "ok",
    input: null,
    output: null,
    tokens: null,
    cost_usd: null,
    model: null,
    provider: null,
    error: null,
  };
}

const pathOf = (spans: Span[]) => criticalPath(buildTree(spans));
const ids = (spans: Span[]) => pathOf(spans).spans.map((node) => node.span.span_id);
/** A span's own stretches on the path, in seconds after T0. */
const own = (spans: Span[], id: string) => pathOf(spans).byId.get(id)?.own.map(([start, end]) => [(start - T0) / 1000, (end - T0) / 1000]);
/** A span's time on the path, in seconds after T0. */
const window = (spans: Span[], id: string) => pathOf(spans).byId.get(id)?.window.map((at) => (at - T0) / 1000);
/** All marks of the path together, in ms. */
const totalOwn = (spans: Span[]) => [...pathOf(spans).byId.values()].flatMap((step) => step.own).reduce((sum, [start, end]) => sum + end - start, 0);

describe("criticalPath", () => {
  it("follows children that run one after another, each of them on the path", () => {
    const spans = [span("root", null, 0, 10), span("a", "root", 0, 3), span("b", "root", 3, 7), span("c", "root", 7, 10)];
    expect(ids(spans)).toEqual(["root", "a", "b", "c"]);
    expect(own(spans, "root")).toEqual([]);
    const path = pathOf(spans);
    expect(path.coveredMs).toBe(10_000);
    expect(path.ownMs).toBe(0);
    expect(path.byId.get("root")?.children.map((node) => node.span.span_id)).toEqual(["a", "b", "c"]);
  });

  it("takes the child that ends last, skips children that ran inside it, and counts the gaps as the parent's own time", () => {
    // b and c run while a does: the end waited for a, not for them.
    const spans = [span("root", null, 0, 10), span("a", "root", 1, 9), span("b", "root", 2, 5), span("c", "root", 6, 8)];
    expect(ids(spans)).toEqual(["root", "a"]);
    expect(own(spans, "root")).toEqual([
      [0, 1],
      [9, 10],
    ]);
    expect(pathOf(spans).ownMs).toBe(2_000);
  });

  it("leaves out a child that ends after the point the walk has reached, even if it started earlier", () => {
    // b ends last; a ends at 6, after b started at 4, so it is not what the end waited for.
    const spans = [span("root", null, 0, 10), span("a", "root", 0, 6), span("b", "root", 4, 10), span("c", "root", 1, 3)];
    expect(ids(spans)).toEqual(["root", "c", "b"]);
    expect(own(spans, "root")).toEqual([
      [0, 1],
      [3, 4],
    ]);
  });

  it("goes down into the children of a child on the path", () => {
    const spans = [
      span("root", null, 0, 20),
      span("plan", "root", 0, 2),
      span("work", "root", 2, 18),
      span("fetch", "work", 3, 8),
      span("parse", "work", 4, 6),
      span("write", "work", 9, 17),
      span("flush", "write", 10, 16),
      span("log", "root", 5, 7),
    ];
    expect(ids(spans)).toEqual(["root", "plan", "work", "fetch", "write", "flush"]);
    expect(own(spans, "work")).toEqual([
      [2, 3],
      [8, 9],
      [17, 18],
    ]);
    expect(own(spans, "write")).toEqual([
      [9, 10],
      [16, 17],
    ]);
    expect(own(spans, "flush")).toEqual([[10, 16]]);
    expect(own(spans, "root")).toEqual([[18, 20]]);
    // Every moment of the top span is on the path exactly once: its own time or a child's.
    const path = pathOf(spans);
    const allOwn = [...path.byId.values()].flatMap((step) => step.own).reduce((sum, [start, end]) => sum + end - start, 0);
    expect(allOwn).toBe(path.coveredMs);
    // The parents' own time: root 2 s, work 3 s, write 2 s; plan, fetch and flush are work of their own.
    expect(path.ownMs).toBe(7_000);
  });

  it("leaves out spans that have not finished, and starts from the top-level span that ends last", () => {
    // root ends at 10, after later-root started at 5: the end waited for later-root only.
    const spans = [span("root", null, 0, 10), span("open", "root", 1, null), span("a", "root", 2, 4), span("later-root", null, 5, 12), span("never-ends", null, 0, null)];
    expect(ids(spans)).toEqual(["later-root"]);
    expect(pathOf(spans).coveredMs).toBe(7_000);
    expect(ids([span("root", null, 0, 10), span("open", "root", 1, null), span("a", "root", 2, 4)])).toEqual(["root", "a"]);
  });

  it("starts from a span whose parent was not received when it ends last", () => {
    const spans = [span("root", null, 0, 5), span("lost", "never-sent", 1, 9), span("lost-child", "lost", 2, 8)];
    expect(ids(spans)).toEqual(["lost", "lost-child"]);
    expect(pathOf(spans).tops.map((node) => node.span.span_id)).toEqual(["lost"]);
  });

  it("has no path when no top-level span has finished", () => {
    const path = pathOf([span("root", null, 0, null), span("a", "root", 1, 2)]);
    expect(path.spans).toEqual([]);
    expect(path.tops).toEqual([]);
    expect(path.coveredMs).toBe(0);
    expect(pathOf([]).spans).toEqual([]);
  });

  it("cuts a child whose clock puts it outside its parent to the parent's time, and leaves out what has no length", () => {
    // overrun ends after its parent: cut to 5–10, it is what the end waited for. early, cut to 2–6, ended after overrun began.
    const spans = [span("root", null, 2, 10), span("instant", "root", 10, 10), span("overrun", "root", 5, 12), span("early", "root", 0, 6)];
    expect(ids(spans)).toEqual(["root", "overrun"]);
    expect(own(spans, "root")).toEqual([[2, 5]]);
    expect(window(spans, "overrun")).toEqual([5, 10]);
    // A child wholly outside its parent has nothing left, and is not on the path.
    expect(ids([span("root", null, 2, 10), span("before", "root", 0, 2), span("after", "root", 10, 12)])).toEqual(["root"]);
  });

  it("passes the cut down: a grandchild that ran before the path reached its parent is not on the path, and nothing is drawn twice", () => {
    // r 0–100 > p 40–100 > q 20–70 > qq 10–35, and x 0–30 under r.
    const spans = [span("r", null, 0, 100), span("p", "r", 40, 100), span("q", "p", 20, 70), span("qq", "q", 10, 35), span("x", "r", 0, 30)];
    expect(ids(spans)).toEqual(["r", "x", "p", "q"]);
    expect(window(spans, "q")).toEqual([40, 70]);
    expect(own(spans, "q")).toEqual([[40, 70]]);
    expect(own(spans, "p")).toEqual([[70, 100]]);
    expect(own(spans, "r")).toEqual([[30, 40]]);
    expect(own(spans, "x")).toEqual([[0, 30]]);
    expect(totalOwn(spans)).toBe(100_000);
  });

  it("a child that ends after its parent, setting the end of the trace, is on the path up to the parent's end", () => {
    const spans = [span("r", null, 0, 100), span("work", "r", 2, 101)];
    expect(ids(spans)).toEqual(["r", "work"]);
    expect(window(spans, "work")).toEqual([2, 100]);
    expect(own(spans, "r")).toEqual([[0, 2]]);
    // The run is 0–101; the path covers the 100 s of r.
    expect(pathOf(spans).coveredMs).toBe(100_000);
  });

  it("takes top-level spans that ran one after another as steps of one run", () => {
    const spans = [span("r1", null, 0, 100), span("r1-a", "r1", 10, 90), span("r2", "lost-parent", 100, 200)];
    expect(ids(spans)).toEqual(["r1", "r1-a", "r2"]);
    expect(pathOf(spans).tops.map((node) => node.span.span_id)).toEqual(["r1", "r2"]);
    expect(pathOf(spans).coveredMs).toBe(200_000);
    // A pause between them is no span's time: the path covers 150 s of the 200 s.
    const apart = [span("r1", null, 0, 50), span("r2", null, 100, 200)];
    expect(ids(apart)).toEqual(["r1", "r2"]);
    expect(pathOf(apart).coveredMs).toBe(150_000);
    expect(totalOwn(apart)).toBe(150_000);
  });

  it("on random traces, the marks never overlap, stay within the run, and add up to what the path covers", () => {
    let seed = 20261124;
    const random = () => {
      seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
      return seed / 2_147_483_648;
    };
    for (let round = 0; round < 300; round += 1) {
      const count = 1 + Math.floor(random() * 40);
      const spans: Span[] = [];
      // A root over everything, with children inside it, unless the trace is to be messy.
      const tidy = round % 3 === 0;
      for (let index = 0; index < count; index += 1) {
        const start = tidy && index === 0 ? 0 : Math.floor(random() * 100);
        const length = tidy ? (index === 0 ? 200 : Math.floor(random() * 60)) : Math.floor(random() * 80) - 10;
        const parent = index === 0 ? null : random() < 0.1 && !tidy ? "missing" : `s${Math.floor(random() * index)}`;
        const open = !tidy && random() < 0.1;
        const tidyStart = tidy && index > 0 ? Math.min(start, 199) : start;
        spans.push(span(`s${index}`, parent, tidyStart, open ? null : tidy && index > 0 ? Math.min(200, tidyStart + length) : start + length));
      }
      const tree = buildTree(spans);
      const path = criticalPath(tree);
      const stretches = [...path.byId.values()].flatMap((step) => step.own).sort((left, right) => left[0] - right[0]);
      let sum = 0;
      let last = Number.NEGATIVE_INFINITY;
      for (const [from, to] of stretches) {
        expect(to).toBeGreaterThan(from);
        expect(from).toBeGreaterThanOrEqual(last);
        expect(from).toBeGreaterThanOrEqual(tree.startMs);
        expect(to).toBeLessThanOrEqual(tree.endMs);
        sum += to - from;
        last = to;
      }
      expect(sum).toBe(path.coveredMs);
      expect(path.coveredMs).toBeLessThanOrEqual(tree.endMs - tree.startMs);
      for (const step of path.byId.values()) {
        expect(step.node.endMs).not.toBeNull();
        for (const child of step.children) {
          const inner = path.byId.get(child.span.span_id)?.window;
          expect(inner?.[0]).toBeGreaterThanOrEqual(step.window[0]);
          expect(inner?.[1]).toBeLessThanOrEqual(step.window[1]);
        }
      }
      // One root over the whole run, everything inside it: the path is the whole run.
      if (tidy) expect(sum).toBe(tree.endMs - tree.startMs);
    }
  });

  it("of children that end together, takes the one that started first", () => {
    const spans = [span("root", null, 0, 10), span("short", "root", 6, 10), span("long", "root", 2, 10)];
    expect(ids(spans)).toEqual(["root", "long"]);
  });

  it("ends at the first span of each of two roots that end together", () => {
    expect(ids([span("b", null, 0, 10), span("a", null, 1, 10)])).toEqual(["b"]);
  });

  it("marks a row's own time, or its whole path time when path children are folded or filtered away", () => {
    const spans = [span("root", null, 0, 10), span("a", "root", 1, 4), span("b", "root", 4, 9), span("b1", "b", 5, 8)];
    const tree = buildTree(spans);
    const path = criticalPath(tree);
    const root = tree.byId.get("root");
    if (!root) throw new Error("no root");
    const seconds = (stretches: [number, number][]) => stretches.map(([start, end]) => [(start - T0) / 1000, (end - T0) / 1000]);
    const everyRow = () => true;
    expect(seconds(markedStretches(path, root, everyRow))).toEqual([
      [0, 1],
      [9, 10],
    ]);
    expect(hidesPath(path, root, everyRow)).toBe(false);
    // Folded: its children are not rows, so all of its path time is drawn on it.
    expect(seconds(markedStretches(path, root, () => false))).toEqual([[0, 10]]);
    expect(hidesPath(path, root, () => false)).toBe(true);
    // "Find" left out only b: b's time is drawn on the root, a keeps its own row.
    const onlyA = (child: { span: Span }) => child.span.span_id === "a";
    expect(seconds(markedStretches(path, root, onlyA))).toEqual([
      [0, 1],
      [4, 10],
    ]);
    const off = tree.byId.get("b1");
    expect(off && seconds(markedStretches(path, off, everyRow))).toEqual([[5, 8]]);
    // A span off the path has nothing to mark.
    expect(markedStretches(criticalPath(buildTree([...spans, span("side", "root", 2, 3)])), buildTree([...spans, span("side", "root", 2, 3)]).byId.get("side") ?? root, everyRow)).toEqual([]);
  });

  it("is quick for 5,000 spans, wide, deep or flat", () => {
    // Wide: a root, 100 groups of 49 overlapping calls.
    const wide = [span("root", null, 0, 10_000)];
    for (let group = 0; group < 100; group += 1) {
      wide.push(span(`g${group}`, "root", group * 100, group * 100 + 120));
      for (let call = 0; call < 49; call += 1) wide.push(span(`g${group}-${call}`, `g${group}`, group * 100 + call, group * 100 + call + 30 + (call % 7)));
    }
    // Deep: a chain of 5,000, each inside its parent.
    const deep = Array.from({ length: 5000 }, (_, index) => span(`d${index}`, index === 0 ? null : `d${index - 1}`, index, 20_000 - index));
    // Flat: 4,999 calls one after another under one root, every one of them on the path.
    const flat = [span("root", null, 0, 5_000), ...Array.from({ length: 4999 }, (_, index) => span(`f${index}`, "root", index, index + 1))];
    expect(criticalPath(buildTree(flat)).spans.length).toBe(5000);
    for (const spans of [wide, deep, flat]) {
      const tree = buildTree(spans);
      // The best of five runs: the machine may be busy with other work.
      let best = Number.POSITIVE_INFINITY;
      for (let run = 0; run < 5; run += 1) {
        const started = performance.now();
        const path = criticalPath(tree);
        best = Math.min(best, performance.now() - started);
        expect(path.spans.length).toBeGreaterThan(1);
      }
      expect(best).toBeLessThan(20);
    }
    expect(criticalPath(buildTree(deep)).spans.length).toBe(5000);
  });
});
