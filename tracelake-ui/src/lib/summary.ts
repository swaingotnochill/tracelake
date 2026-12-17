// What the trace page's summary and its "jump to" buttons are worked out from:
// the spans in the order the tree shows them, the failed ones among them, the
// longest and the most costly span, and the figures per model. Pure functions.

import type { Span } from "../api/types";
import type { SpanNode, TraceTree } from "./tree";

/** Every span in the order the fully expanded tree lists them. */
export function inOrder(tree: TraceTree): SpanNode[] {
  const order: SpanNode[] = [];
  const stack: SpanNode[] = [...tree.roots].reverse();
  while (stack.length > 0) {
    const node = stack.pop() as SpanNode;
    order.push(node);
    for (let index = node.children.length - 1; index >= 0; index -= 1) stack.push(node.children[index] as SpanNode);
  }
  return order;
}

/** A span that did not end well: status error or timeout. "Next error" stops at each of these. */
export const isFailed = (span: Span): boolean => span.status === "error" || span.status === "timeout";

export interface Step {
  node: SpanNode;
  /** 1-based place of the span among the failed spans, and how many there are. */
  position: number;
  of: number;
}

/**
 * The failed span after (direction 1) or before (-1) the selected one, in the
 * order of `spans`, going round at the ends. Without a selection, or with one
 * that is not in the list: the first, or for -1 the last.
 */
export function stepFailed(spans: SpanNode[], selectedId: string | undefined, direction: 1 | -1): Step | undefined {
  const failed: number[] = [];
  let current = -1;
  spans.forEach((node, index) => {
    if (isFailed(node.span)) failed.push(index);
    if (node.span.span_id === selectedId) current = index;
  });
  if (failed.length === 0) return undefined;
  let place: number;
  if (direction === 1) {
    place = failed.findIndex((index) => index > current);
    if (place < 0) place = 0;
  } else {
    // The last failed span above the selected one; from the first (or with no selection), round to the last.
    place = failed.length - 1;
    if (current >= 0) for (let index = failed.length - 1; index >= 0; index -= 1) {
      if ((failed[index] as number) < current) {
        place = index;
        break;
      }
    }
  }
  return { node: spans[failed[place] as number] as SpanNode, position: place + 1, of: failed.length };
}

/** Where the selected span stands among the failed ones: its 1-based place, or 0 when it is not one of them. */
export function failedPlace(spans: SpanNode[], selectedId: string | undefined): { position: number; of: number } {
  let position = 0;
  let of = 0;
  for (const node of spans) {
    if (!isFailed(node.span)) continue;
    of += 1;
    if (node.span.span_id === selectedId) position = of;
  }
  return { position, of };
}

const elapsedOf = (node: SpanNode): number | null => (node.endMs === null ? null : node.endMs - node.startMs);

/**
 * The longest span: the largest duration among the finished spans that have no
 * children. A parent lasts at least as long as its children, so without that
 * rule the answer would nearly always be the root. Ties go to the span listed first.
 */
export function longestSpan(spans: SpanNode[]): SpanNode | undefined {
  let best: SpanNode | undefined;
  let bestMs = Number.NEGATIVE_INFINITY;
  for (const node of spans) {
    const elapsed = elapsedOf(node);
    if (node.children.length > 0 || elapsed === null) continue;
    if (elapsed > bestMs) {
      best = node;
      bestMs = elapsed;
    }
  }
  return best;
}

/** The span with the largest cost of its own (cost_usd). Ties go to the span listed first; none when no span has a cost. */
export function costliestSpan(spans: SpanNode[]): SpanNode | undefined {
  let best: SpanNode | undefined;
  let bestCost = 0;
  for (const node of spans) {
    const cost = node.span.cost_usd;
    if (typeof cost === "number" && cost > bestCost) {
      best = node;
      bestCost = cost;
    }
  }
  return best;
}

/** One error text of a model's failed calls. */
export interface ErrorGroup {
  /** The span's error text; null when the failed span carries none. */
  message: string | null;
  count: number;
  /** How many of them are timeouts. */
  timeouts: number;
  /** The first span with this text, in tree order. */
  firstSpanId: string;
}

/** The figures of one model's spans. */
export interface ModelSummary {
  /** Null for the spans that name no model. */
  model: string | null;
  calls: number;
  errors: number;
  timeouts: number;
  tokens: number;
  costUsd: number;
  /** Distinct error texts of the failed spans, most frequent first. */
  messages: ErrorGroup[];
}

/**
 * Calls, errors, timeouts, tokens and cost per model, models in alphabetical
 * order and the spans without a model last. `spans` is in tree order, which
 * decides the "first span" of each error text.
 */
export function modelBreakdown(spans: SpanNode[]): ModelSummary[] {
  const byModel = new Map<string | null, ModelSummary & { groups: Map<string | null, ErrorGroup> }>();
  for (const { span } of spans) {
    const model = span.model || null;
    let entry = byModel.get(model);
    if (!entry) {
      entry = { model, calls: 0, errors: 0, timeouts: 0, tokens: 0, costUsd: 0, messages: [], groups: new Map() };
      byModel.set(model, entry);
    }
    entry.calls += 1;
    entry.tokens += span.tokens?.total ?? 0;
    entry.costUsd += span.cost_usd ?? 0;
    if (!isFailed(span)) continue;
    if (span.status === "error") entry.errors += 1;
    else entry.timeouts += 1;
    const message = span.error || null;
    const group = entry.groups.get(message);
    if (group) {
      group.count += 1;
      if (span.status === "timeout") group.timeouts += 1;
    } else {
      entry.groups.set(message, { message, count: 1, timeouts: span.status === "timeout" ? 1 : 0, firstSpanId: span.span_id });
    }
  }
  return [...byModel.values()]
    .sort((left, right) => Number(left.model === null) - Number(right.model === null) || (left.model ?? "").localeCompare(right.model ?? ""))
    .map(({ groups, ...entry }) => ({ ...entry, messages: [...groups.values()].sort((left, right) => right.count - left.count) }));
}
