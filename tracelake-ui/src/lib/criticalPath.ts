// The critical path of a trace: the chain of spans that make up its run time.
// The trace is read as one run from its earliest start to its latest end, with
// the top-level spans (real roots and spans whose parent was not received) as
// its steps. Walking back in time from the end, at every moment the span on the
// path is the one whose work the end was waiting for: the step that ended last
// (at or before that moment), and inside it, its own such child, and so on.
// Time that no child covers is the parent's own. A child is only looked at
// inside its parent's time on the path: a clock that puts it before its parent's
// start or after its end is cut to that window. Pure functions, linear in the
// spans apart from sorting each path span's children.

import type { SpanNode, TraceTree } from "./tree";

/** A stretch of time, in ms since the epoch: [start, end]. */
export type Stretch = [number, number];

export interface CriticalPath {
  /** The spans on the path, in the order of the walk: each parent before its children on the path, earlier before later. */
  spans: SpanNode[];
  /** Span id to what the path holds of it. */
  byId: Map<string, PathStep>;
  /** The top-level spans on the path, earliest first. */
  tops: SpanNode[];
  /** The time the path covers, in ms: the sum of the top-level spans' time on it. At most the run time; less where no top-level span ran. */
  coveredMs: number;
  /** Of that, the time spans with children on the path spent outside those children, in ms. */
  ownMs: number;
}

export interface PathStep {
  node: SpanNode;
  /** The span's time on the path: its own start and end, cut to its parent's time on the path. */
  window: Stretch;
  /** Its children on the path, earliest first. */
  children: SpanNode[];
  /** Its own time on the path: the stretches of its window that none of those children covers, earliest first. */
  own: Stretch[];
}

/** A span with the time it is given on the path. */
interface Candidate {
  node: SpanNode;
  start: number;
  end: number;
}

/** The finished spans among `nodes`, each cut to [from, to]; those with nothing left are left out. Latest end first; of equal ends, the earliest start, then the span id. */
function candidates(nodes: SpanNode[], from: number, to: number): Candidate[] {
  const list: Candidate[] = [];
  for (const node of nodes) {
    if (node.endMs === null) continue;
    const start = Math.max(from, node.startMs);
    const end = Math.min(to, node.endMs);
    if (end > start) list.push({ node, start, end });
  }
  list.sort((left, right) => right.end - left.end || left.start - right.start || left.node.span.span_id.localeCompare(right.node.span.span_id));
  return list;
}

/**
 * From `to` back to `from`: the candidate that ends last at or before the point
 * reached, then on from its start. Returns the chosen ones (earliest first) and
 * the stretches none of them covers.
 */
function chain(list: Candidate[], from: number, to: number): { chosen: Candidate[]; gaps: Stretch[] } {
  const chosen: Candidate[] = [];
  const gaps: Stretch[] = [];
  let at = to;
  for (const candidate of list) {
    if (at <= from) break;
    // It ends after the point the walk has reached: the run did not wait for it.
    if (candidate.end > at) continue;
    if (candidate.end < at) gaps.push([candidate.end, at]);
    chosen.push(candidate);
    at = candidate.start;
  }
  if (at > from) gaps.push([from, at]);
  chosen.reverse();
  gaps.reverse();
  return { chosen, gaps };
}

/**
 * The critical path. The top-level spans are taken as the steps of one run
 * from the trace's earliest start to its latest end: from the end back, the
 * one that ends last, then on from its start (so spans that ran one after
 * another are all on the path). Inside a span, from its end back: the child
 * that ends last at or before that point, into it, then on from that child's
 * start among the children that ended by then. Every child is first cut to its
 * parent's time on the path. Of children that end at the same moment, the one
 * that started first. Spans that have not finished, and spans of no length
 * (after cutting), are left out.
 */
export function criticalPath(tree: TraceTree): CriticalPath {
  const byId = new Map<string, PathStep>();
  const spans: SpanNode[] = [];
  const top = chain(candidates(tree.roots, tree.startMs, tree.endMs), tree.startMs, tree.endMs).chosen;
  let coveredMs = 0;
  let ownMs = 0;
  const stack: Candidate[] = [...top].reverse();
  while (stack.length > 0) {
    const { node, start, end } = stack.pop() as Candidate;
    const { chosen, gaps } = chain(candidates(node.children, start, end), start, end);
    byId.set(node.span.span_id, { node, window: [start, end], children: chosen.map((child) => child.node), own: gaps });
    spans.push(node);
    if (chosen.length > 0) for (const [from, to] of gaps) ownMs += to - from;
    // Pushed latest first, so the earliest child is walked next: parents come before their children in `spans`.
    for (let index = chosen.length - 1; index >= 0; index -= 1) stack.push(chosen[index] as Candidate);
  }
  for (const step of top) coveredMs += step.end - step.start;
  return { spans, byId, tops: top.map((step) => step.node), coveredMs, ownMs };
}

/**
 * What of one row's bar to mark as on the path, as stretches in ms since the
 * epoch. A span whose children are shown as rows of their own: its own time.
 * A span whose path children are not shown (folded, or left out by "find"):
 * their time too, since it is theirs that is hidden in it.
 */
export function markedStretches(path: CriticalPath, node: SpanNode, shown: (child: SpanNode) => boolean): Stretch[] {
  const step = path.byId.get(node.span.span_id);
  if (!step) return [];
  const hidden = step.children.filter((child) => !shown(child));
  if (hidden.length === 0) return step.own;
  const parts: Stretch[] = [...step.own, ...hidden.map((child): Stretch => [...(path.byId.get(child.span.span_id)?.window ?? [child.startMs, child.startMs])])];
  parts.sort((left, right) => left[0] - right[0]);
  // Neighbours touch: join them, so a folded span is one stretch.
  const joined: Stretch[] = [];
  for (const part of parts) {
    const last = joined.at(-1);
    if (last && part[0] <= last[1]) last[1] = Math.max(last[1], part[1]);
    else joined.push([part[0], part[1]]);
  }
  return joined;
}

/** Whether a span on the path has path children that are not shown as rows (folded or filtered away). */
export function hidesPath(path: CriticalPath, node: SpanNode, shown: (child: SpanNode) => boolean): boolean {
  return path.byId.get(node.span.span_id)?.children.some((child) => !shown(child)) ?? false;
}
