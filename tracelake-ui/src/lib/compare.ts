// Comparing two traces. Pure functions: which spans of A and B belong
// together (by route), what differs in each pair, where the two runs first
// part ways, and a line-by-line text difference for inputs and outputs.

import type { Span } from "../api/types";
import { type SpanNode, type TraceTree, buildTree, spanTypeName } from "./tree";

/** One step of a route: a span name and its place among the siblings of that name (0 = first). */
export interface RouteStep {
  name: string;
  index: number;
}

/**
 * Where a span sits, from its root down. Spans whose parent was not received
 * have a route that starts at the top span of their own group and is marked
 * "orphan", so they are only ever paired with each other.
 */
export interface Route {
  orphan: boolean;
  steps: RouteStep[];
}

/** A route as one string: equal routes give equal keys and nothing else does. */
export function routeKey(route: Route): string {
  const steps = route.steps.map((step) => [step.name, step.index]);
  return JSON.stringify(route.orphan ? [ORPHAN_MARK, ...steps] : steps);
}

/** The first element of the route of a span whose parent was not received; no span step looks like it (steps are [name, index]). */
export const ORPHAN_MARK = "parent not received";

/** A route in words: "support-agent › lookup-order (2nd of its name)". */
export function routeText(route: Route): string {
  const steps = route.steps.map((step) => `${step.name || "(no name)"}${step.index > 0 ? ` #${step.index + 1}` : ""}`);
  return (route.orphan ? ["(parent not received)", ...steps] : steps).join(" › ");
}

const byStart = (left: SpanNode, right: SpanNode) => left.startMs - right.startMs || left.span.span_id.localeCompare(right.span.span_id);

/**
 * The top-level spans of a trace: the real roots, and the spans whose parent
 * was not received. A span cut out of a loop of parent links (node.loop) is
 * one of the latter: it has no parent to sit under either.
 */
function topNodes(tree: TraceTree): { roots: SpanNode[]; orphans: SpanNode[] } {
  return { roots: tree.roots.filter((node) => !node.orphan).sort(byStart), orphans: tree.roots.filter((node) => node.orphan).sort(byStart) };
}

/** Gives each of some siblings its step: its name and its place among those of the same name, in start order (then span id). */
function steps(siblings: SpanNode[]): Map<SpanNode, RouteStep> {
  const seen = new Map<string, number>();
  const result = new Map<SpanNode, RouteStep>();
  for (const node of [...siblings].sort(byStart)) {
    const index = seen.get(node.span.name) ?? 0;
    seen.set(node.span.name, index + 1);
    result.set(node, { name: node.span.name, index });
  }
  return result;
}

/** The route of every span of a trace, by span id. */
export function routesOf(tree: TraceTree): Map<string, Route> {
  const routes = new Map<string, Route>();
  const { roots, orphans } = topNodes(tree);
  const walk = (siblings: SpanNode[], parent: Route) => {
    const stack: { siblings: SpanNode[]; parent: Route }[] = [{ siblings, parent }];
    while (stack.length > 0) {
      const level = stack.pop() as { siblings: SpanNode[]; parent: Route };
      for (const [node, step] of steps(level.siblings)) {
        const route = { orphan: level.parent.orphan, steps: [...level.parent.steps, step] };
        routes.set(node.span.span_id, route);
        if (node.children.length > 0) stack.push({ siblings: node.children, parent: route });
      }
    }
  };
  walk(roots, { orphan: false, steps: [] });
  walk(orphans, { orphan: true, steps: [] });
  return routes;
}

/** The fields of a span that are compared, in the order the page lists them. "finished" is whether the span has an end time. */
export const FIELDS = ["status", "finished", "error", "model", "input", "output", "type", "provider", "tokens", "cost", "tags", "scores", "attributes"] as const;
export type Field = (typeof FIELDS)[number];

/**
 * The fields whose difference says that the two runs did something
 * different. Attributes, tokens, cost and the rest differ between runs that
 * did the same thing (and run time always does), so they are shown but do
 * not decide where the runs parted.
 */
export const DECISIVE: readonly Field[] = ["status", "finished", "error", "model", "input", "output"];

export type PairKind = "same" | "different" | "onlyA" | "onlyB";

/** One row of the comparison: two spans that belong together, or a span that only one trace has. */
export interface PairRow {
  /** The name both spans have. */
  name: string;
  /**
   * Each side's place among its siblings of that name (0 = first), null on
   * the side that lacks the span. The two differ when a span was added to or
   * left out of a run of like-named siblings (see mergeLevel).
   */
  indexA: number | null;
  indexB: number | null;
  /** The row belongs to the spans whose parent was not received. */
  orphan: boolean;
  /** Levels below the top in the combined tree. */
  depth: number;
  a: SpanNode | null;
  b: SpanNode | null;
  kind: PairKind;
  /** The compared fields that differ (empty for a one-sided row). */
  fields: Field[];
  /** True when a decisive field differs, or the span is on one side only. */
  decisive: boolean;
  /**
   * When this row's difference happened, in ms from the start of its own
   * trace; null when the row does not take part in "first difference".
   */
  time: number | null;
  /** Index of the parent row, or -1 at the top. */
  parent: number;
  hasChildren: boolean;
}

export interface Comparison {
  a: TraceTree;
  b: TraceTree;
  /** Every row, parents before their children, siblings in time order. */
  rows: PairRow[];
  /** Index into rows of the earliest difference, or -1 when nothing decisive differs. */
  first: number;
  counts: Record<PairKind, number>;
}

/** A value as text that is equal for equal values: object keys sorted, so their order does not count. */
export function canonical(value: unknown): string {
  return JSON.stringify(sortKeys(value)) ?? "null";
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value !== null && typeof value === "object") {
    const source = value as Record<string, unknown>;
    const sorted: Record<string, unknown> = {};
    for (const key of Object.keys(source).sort()) sorted[key] = sortKeys(source[key]);
    return sorted;
  }
  return value;
}

/** The value of one compared field of a span, as the comparison sees it. */
export function fieldValue(span: Span, field: Field): unknown {
  switch (field) {
    case "status":
      return span.status;
    case "finished":
      return span.end_time !== null;
    case "error":
      return span.error ?? null;
    case "model":
      return span.model ?? null;
    case "input":
      return span.input ?? null;
    case "output":
      return span.output ?? null;
    case "type":
      return spanTypeName(span.span_type);
    case "provider":
      return span.provider ?? null;
    // No tokens and no cost are the same as zero of them: "none recorded" and "0" say the same about a run.
    case "tokens":
      return span.tokens ?? { prompt: 0, completion: 0, total: 0 };
    case "cost":
      return span.cost_usd ?? 0;
    case "tags":
      return [...(span.tags ?? [])].sort();
    case "scores":
      return [...(span.scores ?? [])].sort((left, right) => left.name.localeCompare(right.name));
    case "attributes":
      return span.attributes ?? null;
  }
}

/** The compared fields in which two spans differ. */
export function differingFields(a: Span, b: Span): Field[] {
  return FIELDS.filter((field) => {
    const left = fieldValue(a, field);
    const right = fieldValue(b, field);
    if (left === right) return false;
    return canonical(left) !== canonical(right);
  });
}

/** A node's start and end as offsets from its trace's start; the end is the start while the span has not finished. */
export function offsets(node: SpanNode, tree: TraceTree): { start: number; end: number } {
  const start = node.startMs - tree.startMs;
  return { start, end: node.endMs === null ? start : Math.max(start, node.endMs - tree.startMs) };
}

/**
 * When a row's difference happened, as an offset from the start of its own
 * trace, or null when nothing decisive differs:
 *  - a pair whose input or model differ: when it started (they were decided
 *    before the span ran); the earlier of the two sides' starts;
 *  - a pair whose status, error or output differ, or of which only one has
 *    finished: when it ended (its result). Where the two sides ended at
 *    different offsets, the earlier one counts: from that moment one run had
 *    a result that the other did not have. A side that has not finished has
 *    no end: the other side's end counts (both unfinished: the start).
 *  - a span only one trace has: when it started. One exception (`floor`):
 *    where the other trace's side of its parent ended with another status
 *    (one run failed or timed out there and the other went on), not before
 *    that parent ended: what the run that went on did next follows from the
 *    failure and must not come before it. Under a parent that is itself on
 *    one side only, not before the parent's own time.
 */
function differenceTime(row: Pick<PairRow, "a" | "b" | "fields">, a: TraceTree, b: TraceTree, floor: number): number | null {
  if (row.a === null || row.b === null) {
    const node = row.a ?? row.b;
    return node ? Math.max(offsets(node, row.a ? a : b).start, floor) : null;
  }
  const left = offsets(row.a, a);
  const right = offsets(row.b, b);
  const times: number[] = [];
  if (row.fields.includes("input") || row.fields.includes("model")) times.push(Math.min(left.start, right.start));
  if (row.fields.some((field) => field === "status" || field === "finished" || field === "error" || field === "output")) {
    const ends = [row.a.endMs === null ? null : left.end, row.b.endMs === null ? null : right.end].filter((end): end is number => end !== null);
    times.push(ends.length > 0 ? Math.min(...ends) : Math.min(left.start, right.start));
  }
  return times.length > 0 ? Math.min(...times) : null;
}

/** For a one-sided row: the earliest moment it can count from, given its parent row (see differenceTime). */
function floorOf(row: Pick<PairRow, "a" | "b">, parent: PairRow | undefined, a: TraceTree, b: TraceTree): number {
  if (!parent || (row.a !== null && row.b !== null)) return 0;
  if (parent.a !== null && parent.b !== null) {
    if (parent.a.span.status === parent.b.span.status) return 0;
    return row.a ? offsets(parent.b, b).end : offsets(parent.a, a).end;
  }
  return parent.time ?? 0;
}

interface Draft {
  name: string;
  a: SpanNode | null;
  b: SpanNode | null;
  indexA: number | null;
  indexB: number | null;
  /** For the order among siblings: the earlier of the two sides' start offsets. */
  start: number;
}

/** Siblings by name, each list in start order (then span id). */
function byName(nodes: SpanNode[]): Map<string, SpanNode[]> {
  const groups = new Map<string, SpanNode[]>();
  for (const node of [...nodes].sort(byStart)) {
    const group = groups.get(node.span.name);
    if (group) group.push(node);
    else groups.set(node.span.name, [node]);
  }
  return groups;
}

const contentKeys = new WeakMap<SpanNode, string>();

/** What a span did, as one text: equal for two spans with the same status, error, model, input and output (times and ids aside). */
function contentKey(node: SpanNode): string {
  let key = contentKeys.get(node);
  if (key === undefined) {
    const { span } = node;
    key = canonical([span.status, span.error ?? null, span.model ?? null, span.input ?? null, span.output ?? null]);
    contentKeys.set(node, key);
  }
  return key;
}

/**
 * Which of A's and B's siblings of one name belong together, as pairs of
 * positions (null: that side has no partner).
 *  - The same number on both sides: the first with the first, the second
 *    with the second, and so on.
 *  - Different numbers: one run made a call the other did not, and pairing by
 *    position would shift every later pair by one. So the spans that did the
 *    same in both runs (same status, error, model, input and output) are
 *    lined up first, in order; the spans between two such anchors are paired
 *    by position, and what is left over has no partner.
 */
export function alignSiblings(aNodes: SpanNode[], bNodes: SpanNode[]): [number | null, number | null][] {
  if (aNodes.length === bNodes.length) return aNodes.map((_, index) => [index, index]);
  const pairs: [number | null, number | null][] = [];
  let gapA: number[] = [];
  let gapB: number[] = [];
  const flush = () => {
    for (let at = 0; at < Math.max(gapA.length, gapB.length); at += 1) pairs.push([gapA[at] ?? null, gapB[at] ?? null]);
    gapA = [];
    gapB = [];
  };
  for (const [op, ai, bi] of middle(aNodes.map(contentKey), bNodes.map(contentKey))) {
    if (op === "remove") gapA.push(ai);
    else if (op === "add") gapB.push(bi);
    else {
      flush();
      pairs.push([ai, bi]);
    }
  }
  flush();
  return pairs;
}

/** The children (or top spans) of both sides as one list of pairs and one-sided spans, in time order. */
function mergeLevel(aNodes: SpanNode[], bNodes: SpanNode[], a: TraceTree, b: TraceTree): Draft[] {
  const left = byName(aNodes);
  const right = byName(bNodes);
  const drafts: Draft[] = [];
  for (const name of new Set([...left.keys(), ...right.keys()])) {
    const as = left.get(name) ?? [];
    const bs = right.get(name) ?? [];
    for (const [indexA, indexB] of alignSiblings(as, bs)) {
      const nodeA = indexA === null ? null : (as[indexA] as SpanNode);
      const nodeB = indexB === null ? null : (bs[indexB] as SpanNode);
      const starts = [nodeA ? nodeA.startMs - a.startMs : null, nodeB ? nodeB.startMs - b.startMs : null].filter((start): start is number => start !== null);
      drafts.push({ name, a: nodeA, b: nodeB, indexA, indexB, start: Math.min(...starts) });
    }
  }
  return drafts.sort((one, other) => one.start - other.start || one.name.localeCompare(other.name) || (one.indexA ?? one.indexB ?? 0) - (other.indexA ?? other.indexB ?? 0));
}

/**
 * The route of a row in one of the two traces: its own step and those of the
 * rows above it, each with that trace's position. Without a side: A's, or
 * B's for a span only B has.
 */
export function rowRoute(rows: PairRow[], index: number, side?: "a" | "b"): Route {
  const of = side ?? (rows[index]?.a ? "a" : "b");
  const found: RouteStep[] = [];
  for (let at = index; at >= 0; at = (rows[at] as PairRow).parent) {
    const row = rows[at] as PairRow;
    found.push({ name: row.name, index: (of === "a" ? row.indexA : row.indexB) ?? 0 });
  }
  return { orphan: rows[index]?.orphan ?? false, steps: found.reverse() };
}

/** A row's route in words; where the two traces have the span at different places, both routes. */
export function rowRouteText(rows: PairRow[], index: number): string {
  const row = rows[index];
  if (!row) return "";
  if (row.a === null || row.b === null) return routeText(rowRoute(rows, index));
  const inA = routeText(rowRoute(rows, index, "a"));
  const inB = routeText(rowRoute(rows, index, "b"));
  return inA === inB ? inA : `${inA} in A · ${inB} in B`;
}

/**
 * Compares two traces. Under parents that belong together, spans of one name
 * are paired by their place among the siblings of that name (see
 * alignSiblings for runs of different length); the others are only in A or
 * only in B. The rows come out as one combined tree, parents before children.
 */
export function compareTraces(aSpans: Span[], bSpans: Span[]): Comparison {
  return compareTrees(buildTree(aSpans), buildTree(bSpans));
}

export function compareTrees(a: TraceTree, b: TraceTree): Comparison {
  const rows: PairRow[] = [];
  const counts: Record<PairKind, number> = { same: 0, different: 0, onlyA: 0, onlyB: 0 };
  /** Rows in the order "children before their parent", for ties in time. */
  const closed: number[] = [];
  const aTop = topNodes(a);
  const bTop = topNodes(b);
  // Depth first without recursion: a chain of spans can be thousands deep.
  type Frame = { drafts: Draft[]; next: number; parent: number; depth: number; orphan: boolean };
  const stack: Frame[] = [];
  const open = (drafts: Draft[], parent: number, depth: number, orphan: boolean) => {
    if (drafts.length > 0) stack.push({ drafts, next: 0, parent, depth, orphan });
  };
  // Pushed in reverse: the real roots are walked first, the orphans after them.
  open(mergeLevel(aTop.orphans, bTop.orphans, a, b), -1, 0, true);
  open(mergeLevel(aTop.roots, bTop.roots, a, b), -1, 0, false);
  while (stack.length > 0) {
    const frame = stack[stack.length - 1] as Frame;
    const draft = frame.drafts[frame.next];
    if (!draft) {
      stack.pop();
      if (frame.parent >= 0) closed.push(frame.parent);
      continue;
    }
    frame.next += 1;
    const fields = draft.a && draft.b ? differingFields(draft.a.span, draft.b.span) : [];
    const kind: PairKind = draft.a === null ? "onlyB" : draft.b === null ? "onlyA" : fields.length > 0 ? "different" : "same";
    const decisive = kind === "onlyA" || kind === "onlyB" || fields.some((field) => DECISIVE.includes(field));
    const children = mergeLevel(draft.a?.children ?? [], draft.b?.children ?? [], a, b);
    const row: PairRow = { name: draft.name, indexA: draft.indexA, indexB: draft.indexB, orphan: frame.orphan, depth: frame.depth, a: draft.a, b: draft.b, kind, fields, decisive, time: null, parent: frame.parent, hasChildren: children.length > 0 };
    row.time = decisive ? differenceTime(row, a, b, floorOf(row, rows[frame.parent], a, b)) : null;
    counts[kind] += 1;
    const index = rows.push(row) - 1;
    if (children.length > 0) open(children, index, frame.depth + 1, frame.orphan);
    else closed.push(index);
  }
  return { a, b, rows, first: firstDifference(rows, closed), counts };
}

/**
 * The earliest difference: the row with the smallest time. When several
 * happened at the same moment:
 *  - a pair that differs comes before a span only one trace has;
 *  - among pairs, the one that comes first with children listed before their
 *    parents: a failed step before the parent that failed because of it, and
 *    before a later step;
 *  - among one-sided spans, the one highest up the page: the top of a
 *    subtree that only one trace has, not a span inside it.
 */
function firstDifference(rows: PairRow[], closed: number[]): number {
  let pair = -1;
  let single = -1;
  const timeOf = (index: number) => (index < 0 ? Number.POSITIVE_INFINITY : ((rows[index] as PairRow).time ?? Number.POSITIVE_INFINITY));
  for (const index of closed) {
    const row = rows[index] as PairRow;
    if (row.a !== null && row.b !== null && timeOf(index) < timeOf(pair)) pair = index;
  }
  rows.forEach((row, index) => {
    if ((row.a === null || row.b === null) && timeOf(index) < timeOf(single)) single = index;
  });
  return timeOf(single) < timeOf(pair) ? single : pair;
}

/** How a row is named in the URL: by its span in A, or in B when only B has it. */
export function rowId(row: PairRow): string {
  return row.a ? `a:${row.a.span.span_id}` : `b:${row.b?.span.span_id ?? ""}`;
}

/** The index of the row a URL names ("a:<span id>" or "b:<span id>"), or -1. */
export function findRow(rows: PairRow[], id: string | undefined): number {
  if (id === undefined) return -1;
  const side = id.startsWith("a:") ? "a" : id.startsWith("b:") ? "b" : null;
  if (side === null) return -1;
  const spanId = id.slice(2);
  return rows.findIndex((row) => row[side]?.span.span_id === spanId);
}

/** The rows to show with "only differences": every row that is not "same", and the rows above them for context. */
export function differenceRows(rows: PairRow[]): number[] {
  const keep = new Set<number>();
  rows.forEach((row, index) => {
    if (row.kind === "same") return;
    for (let at = index; at >= 0 && !keep.has(at); at = (rows[at] as PairRow).parent) keep.add(at);
  });
  return [...keep].sort((left, right) => left - right);
}

// ---------------------------------------------------------------------------
// Text difference

/** A payload as the text that is shown and compared: text as it is, anything else as indented JSON with sorted keys. */
export function payloadText(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") return value;
  return JSON.stringify(sortKeys(value), null, 2) ?? "";
}

export type DiffOp = "same" | "remove" | "add";

export interface DiffLine {
  op: DiffOp;
  text: string;
  /** 1-based line numbers; null on the side that does not have the line. */
  a: number | null;
  b: number | null;
}

/** More differing lines than this are not lined up one by one: the middle is then shown as removed, then added. */
const MAX_EDITS = 1500;

/** A line-by-line difference of two texts (Myers' algorithm on the part between the common beginning and end). */
export function diffLines(aText: string, bText: string): DiffLine[] {
  const a = aText === "" ? [] : aText.split("\n");
  const b = bText === "" ? [] : bText.split("\n");
  let head = 0;
  while (head < a.length && head < b.length && a[head] === b[head]) head += 1;
  let tail = 0;
  while (tail < a.length - head && tail < b.length - head && a[a.length - 1 - tail] === b[b.length - 1 - tail]) tail += 1;
  const lines: DiffLine[] = [];
  for (let index = 0; index < head; index += 1) lines.push({ op: "same", text: a[index] as string, a: index + 1, b: index + 1 });
  const midA = a.slice(head, a.length - tail);
  const midB = b.slice(head, b.length - tail);
  for (const [op, ai, bi] of middle(midA, midB)) {
    if (op === "same") lines.push({ op, text: midA[ai] as string, a: head + ai + 1, b: head + bi + 1 });
    else if (op === "remove") lines.push({ op, text: midA[ai] as string, a: head + ai + 1, b: null });
    else lines.push({ op, text: midB[bi] as string, a: null, b: head + bi + 1 });
  }
  for (let index = 0; index < tail; index += 1) {
    const ai = a.length - tail + index;
    lines.push({ op: "same", text: a[ai] as string, a: ai + 1, b: b.length - tail + index + 1 });
  }
  return lines;
}

type Edit = [DiffOp, number, number];

/** Myers' shortest edit script; each round's furthest points are kept (only the 2d+1 that exist) to walk back. */
function middle(a: string[], b: string[]): Edit[] {
  const n = a.length;
  const m = b.length;
  if (n === 0) return b.map((_, index): Edit => ["add", 0, index]);
  if (m === 0) return a.map((_, index): Edit => ["remove", index, 0]);
  const max = Math.min(n + m, MAX_EDITS);
  // furthest[d][k + d] = the furthest x reached on diagonal k after d edits.
  const furthest: Int32Array[] = [];
  let found = -1;
  for (let d = 0; d <= max && found < 0; d += 1) {
    const previous = furthest[d - 1];
    const current = new Int32Array(2 * d + 1);
    for (let k = -d; k <= d; k += 2) {
      let x = 0;
      if (previous) {
        const left = k - 1 >= -(d - 1) ? (previous[k - 1 + d - 1] as number) : -1;
        const right = k + 1 <= d - 1 ? (previous[k + 1 + d - 1] as number) : -1;
        x = k === -d || (k !== d && left < right) ? right : left + 1;
      }
      let y = x - k;
      while (x < n && y < m && a[x] === b[y]) {
        x += 1;
        y += 1;
      }
      current[k + d] = x;
      if (x >= n && y >= m) {
        found = d;
        break;
      }
    }
    furthest.push(current);
  }
  if (found < 0) {
    return [...a.map((_, index): Edit => ["remove", index, 0]), ...b.map((_, index): Edit => ["add", 0, index])];
  }
  const edits: Edit[] = [];
  let x = n;
  let y = m;
  for (let d = found; d > 0; d -= 1) {
    const previous = furthest[d - 1] as Int32Array;
    const k = x - y;
    const left = k - 1 >= -(d - 1) ? (previous[k - 1 + d - 1] as number) : -1;
    const right = k + 1 <= d - 1 ? (previous[k + 1 + d - 1] as number) : -1;
    const down = k === -d || (k !== d && left < right);
    const previousX = down ? right : left;
    const previousY = previousX - (down ? k + 1 : k - 1);
    while (x > previousX && y > previousY) {
      x -= 1;
      y -= 1;
      edits.push(["same", x, y]);
    }
    if (down) edits.push(["add", previousX, previousY]);
    else edits.push(["remove", previousX, previousY]);
    x = previousX;
    y = previousY;
  }
  while (x > 0 && y > 0) {
    x -= 1;
    y -= 1;
    edits.push(["same", x, y]);
  }
  return edits.reverse();
}
