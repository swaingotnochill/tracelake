// Turns the flat span list of a trace into a tree, and the tree into the
// rows that are currently visible. Pure functions, so they are easy to test
// and cheap enough to run on every keystroke for traces of thousands of spans.

import type { Span, SpanType } from "../api/types";

export interface SpanNode {
  span: Span;
  children: SpanNode[];
  depth: number;
  /** The span names a parent that is not in the trace (late, lost, or a cycle). */
  orphan: boolean;
  /** The orphan's parent is in the trace, but their parent links form a loop that was cut here. */
  loop: boolean;
  startMs: number;
  /** Null while the span has no end time. */
  endMs: number | null;
}

export interface TraceTree {
  /**
   * The top-level spans: first the real roots (no parent), then the spans whose
   * parent was not received (the "Parent not received" group), each part in start order.
   */
  roots: SpanNode[];
  /** How many of the top-level spans are in the "Parent not received" group. */
  orphans: number;
  /** How many of those are there because their parent links lead back to themselves. */
  loops: number;
  /** How many spans sit under the spans of that group (their children, and theirs). */
  orphanDescendants: number;
  byId: Map<string, SpanNode>;
  /** Earliest start and latest end over all spans, in ms since the epoch. */
  startMs: number;
  endMs: number;
  stats: TraceStats;
}

export interface TraceStats {
  spans: number;
  errors: number;
  timeouts: number;
  totalTokens: number;
  totalCostUsd: number;
  models: string[];
}

export interface Row {
  node: SpanNode;
  hasChildren: boolean;
  collapsed: boolean;
  /** False while a "find in trace" text is active: matches are always shown. */
  canToggle: boolean;
  /** True when the row matches the "find in trace" text. */
  match: boolean;
}

const byStart = (left: SpanNode, right: SpanNode) =>
  left.startMs - right.startMs || left.span.span_id.localeCompare(right.span.span_id);
/** Real roots before the spans whose parent was not received. */
const rootsFirst = (left: SpanNode, right: SpanNode) => Number(left.orphan) - Number(right.orphan) || byStart(left, right);

function parseMs(iso: string | null): number | null {
  if (!iso) return null;
  const ms = Date.parse(iso);
  return Number.isNaN(ms) ? null : ms;
}

/**
 * Builds the tree. Spans whose parent is missing are kept at the top level,
 * after the real roots and marked as orphans: the "Parent not received" group.
 */
export function buildTree(spans: Span[]): TraceTree {
  const byId = new Map<string, SpanNode>();
  for (const span of spans) {
    byId.set(span.span_id, {
      span,
      children: [],
      depth: 0,
      orphan: false,
      loop: false,
      startMs: parseMs(span.start_time) ?? 0,
      endMs: parseMs(span.end_time),
    });
  }
  const roots: SpanNode[] = [];
  for (const node of byId.values()) {
    const parentId = node.span.parent_span_id;
    const parent = parentId !== null && parentId !== node.span.span_id ? byId.get(parentId) : undefined;
    if (parent) parent.children.push(node);
    else {
      node.orphan = parentId !== null;
      // A span that names itself as its parent is the shortest loop.
      node.loop = parentId === node.span.span_id;
      roots.push(node);
    }
  }
  const seen = assignDepths(roots);
  // Anything not reached sits in a parent cycle; cut each cycle at one span.
  for (const node of byId.values()) {
    if (seen.has(node)) continue;
    const parent = byId.get(node.span.parent_span_id ?? "");
    if (parent) parent.children = parent.children.filter((child) => child !== node);
    node.orphan = true;
    node.loop = true;
    roots.push(node);
    assignDepths([node], seen);
  }
  roots.sort(rootsFirst);
  const orphanRoots = roots.filter((root) => root.orphan);
  return { roots, orphans: orphanRoots.length, loops: orphanRoots.filter((root) => root.loop).length, orphanDescendants: assignDepths(orphanRoots).size - orphanRoots.length, byId, ...bounds(byId), stats: collectStats(spans) };
}

function assignDepths(roots: SpanNode[], seen = new Set<SpanNode>()): Set<SpanNode> {
  const stack: SpanNode[] = [];
  for (const root of roots) {
    root.depth = 0;
    stack.push(root);
  }
  while (stack.length > 0) {
    const node = stack.pop() as SpanNode;
    if (seen.has(node)) continue;
    seen.add(node);
    node.children.sort(byStart);
    for (const child of node.children) {
      child.depth = node.depth + 1;
      stack.push(child);
    }
  }
  return seen;
}

function bounds(byId: Map<string, SpanNode>): { startMs: number; endMs: number } {
  let startMs = Number.POSITIVE_INFINITY;
  let endMs = Number.NEGATIVE_INFINITY;
  for (const node of byId.values()) {
    startMs = Math.min(startMs, node.startMs);
    endMs = Math.max(endMs, node.endMs ?? node.startMs);
  }
  if (!Number.isFinite(startMs)) return { startMs: 0, endMs: 0 };
  return { startMs, endMs };
}

function collectStats(spans: Span[]): TraceStats {
  const models = new Set<string>();
  let errors = 0;
  let timeouts = 0;
  let totalTokens = 0;
  let totalCostUsd = 0;
  for (const span of spans) {
    if (span.status === "error") errors += 1;
    if (span.status === "timeout") timeouts += 1;
    totalTokens += span.tokens?.total ?? 0;
    totalCostUsd += span.cost_usd ?? 0;
    if (span.model) models.add(span.model);
  }
  return { spans: spans.length, errors, timeouts, totalTokens, totalCostUsd, models: [...models].sort() };
}

/** The lower-cased text a "find in trace" query is matched against. */
export function searchText(span: Span): string {
  return [span.name, span.span_id, spanTypeName(span.span_type), span.status, span.model, span.error]
    .filter((part): part is string => typeof part === "string")
    .join("\n")
    .toLowerCase();
}

/** The type's name. A span whose type is missing or in a form this viewer does not know is "unknown". */
export function spanTypeName(type: SpanType | null | undefined): string {
  if (typeof type === "string") return type;
  return type !== null && typeof type === "object" && typeof type.custom === "string" ? type.custom : "unknown";
}

/**
 * The rows to show, top to bottom. Without a query, children of collapsed
 * spans are hidden. With a query, only matching spans and their ancestors are
 * shown, whatever is collapsed, so a match is never hidden.
 */
export function visibleRows(tree: TraceTree, isCollapsed: (spanId: string) => boolean, query: string): Row[] {
  const needle = query.trim().toLowerCase();
  const keep = needle ? matchingWithAncestors(tree, needle) : null;
  const rows: Row[] = [];
  const stack: SpanNode[] = [...tree.roots].reverse();
  while (stack.length > 0) {
    const node = stack.pop() as SpanNode;
    if (keep && !keep.has(node)) continue;
    const hasChildren = node.children.length > 0;
    const collapsed = !keep && hasChildren && isCollapsed(node.span.span_id);
    rows.push({ node, hasChildren, collapsed, canToggle: keep === null, match: keep !== null && searchText(node.span).includes(needle) });
    if (collapsed) continue;
    for (let index = node.children.length - 1; index >= 0; index -= 1) {
      stack.push(node.children[index] as SpanNode);
    }
  }
  return rows;
}

function matchingWithAncestors(tree: TraceTree, needle: string): Set<SpanNode> {
  const keep = new Set<SpanNode>();
  for (const node of tree.byId.values()) {
    if (!searchText(node.span).includes(needle)) continue;
    let current: SpanNode | undefined = node;
    while (current && !keep.has(current)) {
      keep.add(current);
      const parentId: string | null = current.span.parent_span_id;
      const parent: SpanNode | undefined = parentId === null ? undefined : tree.byId.get(parentId);
      current = parent && parent.children.includes(current) ? parent : undefined;
    }
  }
  return keep;
}

/** Ids from a span up to its root, nearest first; used to reveal a selected span. */
export function ancestorIds(tree: TraceTree, spanId: string): string[] {
  const ids: string[] = [];
  let current = tree.byId.get(spanId);
  while (current) {
    const parentId: string | null = current.span.parent_span_id;
    const parent: SpanNode | undefined = parentId === null ? undefined : tree.byId.get(parentId);
    if (!parent || !parent.children.includes(current)) break;
    ids.push(parent.span.span_id);
    current = parent;
  }
  return ids;
}

/**
 * Which spans are collapsed is stored in the URL as a default ("all" or
 * "none") plus the ids that differ from it, so "collapse all" on a trace of
 * thousands of spans stays a short link.
 */
export type Fold = "none" | "all";

export function isCollapsed(fold: Fold, exceptions: ReadonlySet<string>, spanId: string): boolean {
  return (fold === "all") !== exceptions.has(spanId);
}

export function toggleException(exceptions: readonly string[], spanId: string): string[] {
  return exceptions.includes(spanId) ? exceptions.filter((id) => id !== spanId) : [...exceptions, spanId];
}
