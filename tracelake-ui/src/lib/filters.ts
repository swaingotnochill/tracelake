// The search page's filters: how each one reads as a chip, how a chip is
// removed, and the body of POST /v1/traces/search they make (docs/api.md).

import type { CustomFilter, CustomOp, CustomScope, CustomValue, ScoreFilter, SearchFilters, SearchSort, SortBy, SortOrder, SpanStatus } from "../api/types";
import { cost, duration, timestamp } from "./format";
import { OP_SYMBOLS, opsFor } from "./paths";
import { type IgnoredParam, type Range, listOf, parseRange } from "./search";

export { OP_SYMBOLS, opsFor };
import { toTextQuery } from "./textQuery";

/** The kinds of filter, each the name of its URL parameter ("date" stands for from and to). */
export type FilterKind = "q" | "status" | "model" | "type" | "tag" | "root" | "date" | "slat" | "tlat" | "scost" | "tcost" | "score" | "where";

/** Filters that are a numeric range. */
export type RangeKind = "slat" | "tlat" | "scost" | "tcost";
export const RANGE_KINDS: readonly RangeKind[] = ["slat", "tlat", "scost", "tcost"];
/** Filters that are a list of values picked from the namespace's schema, OR-ed. */
export type ListKind = "model" | "type" | "tag";

/** One active filter as the page shows it. */
export interface Chip {
  /** Unique on the page: the kind, and the position for kinds that can be added several times. */
  id: string;
  kind: FilterKind;
  /** Position within score or where. */
  index?: number;
  label: string;
  value: string;
}

export const KIND_LABELS: Record<FilterKind, string> = {
  q: "Text",
  status: "Status",
  model: "Model",
  type: "Span type",
  tag: "Tag",
  root: "Root name starts with",
  date: "Date",
  slat: "Span latency",
  tlat: "Trace latency",
  scost: "Span cost",
  tcost: "Trace cost",
  score: "Score",
  where: "Custom",
};

export const SCOPE_LABELS: Record<CustomScope, string> = { any: "any span", all: "all spans", root: "root span", trace: "whole trace" };

/** Where a custom filter looks, for its chip: for the whole trace, a span attribute is the root span's. */
export function whereText(filter: Pick<CustomFilter, "path" | "scope">): string {
  if (filter.scope === "trace" && !filter.path.startsWith("trace.")) return "whole trace, root span's attribute";
  return SCOPE_LABELS[filter.scope];
}

const minute = (iso: string) => timestamp(iso).slice(0, 16);
const quoted = (value: string) => JSON.stringify(value);
const or = (values: string[]) => values.join(" or ");

/** "100 ms – 2.00 s", "≥ $0.01", "≤ 0.5". */
export function rangeText(range: Range, format: (value: number) => string): string {
  if (range.min !== undefined && range.max !== undefined) return `${format(range.min)} – ${format(range.max)}`;
  if (range.min !== undefined) return `≥ ${format(range.min)}`;
  return `≤ ${format(range.max ?? 0)}`;
}

const RANGE_FORMATS: Record<RangeKind, (value: number) => string> = { slat: duration, tlat: duration, scost: cost, tcost: cost };

/** The typed value as written in a chip: strings quoted, numbers and booleans as they are. */
export function valueText(value: CustomValue | undefined): string {
  return typeof value === "string" ? quoted(value) : String(value ?? "");
}

export function customText(filter: CustomFilter): string {
  const op = OP_SYMBOLS[filter.op];
  return filter.op === "exists" ? op : `${op} ${valueText(filter.value)}`;
}

function dateText(filters: SearchFilters): string {
  if (filters.from && filters.to) return `${minute(filters.from)} → ${minute(filters.to)}`;
  if (filters.from) return `from ${minute(filters.from)}`;
  return `until ${minute(filters.to ?? "")}`;
}

function scoreText(filter: ScoreFilter): string {
  const bounds = filter.min === undefined && filter.max === undefined ? "any value" : rangeText(filter, String);
  return `${filter.name} (${filter.scope === "trace" ? "trace" : "some span"}) ${bounds}`;
}

/** The active filters as chips, in the order of the URL. */
export function chipsOf(filters: SearchFilters): Chip[] {
  const chips: Chip[] = [];
  const add = (kind: FilterKind, value: string) => chips.push({ id: kind, kind, label: KIND_LABELS[kind], value });
  if (filters.q) add("q", filters.q);
  if (filters.status) add("status", or(listOf(filters.status)));
  if (filters.model) add("model", or(listOf(filters.model)));
  if (filters.type) add("type", or(listOf(filters.type)));
  if (filters.tag) add("tag", or(listOf(filters.tag)));
  if (filters.root) add("root", or(listOf(filters.root).map(quoted)));
  if (filters.from || filters.to) add("date", dateText(filters));
  for (const kind of RANGE_KINDS) {
    const range = parseRange(filters[kind]);
    if (range) add(kind, rangeText(range, RANGE_FORMATS[kind]));
  }
  (filters.score ?? []).forEach((filter, index) => chips.push({ id: `score:${index}`, kind: "score", index, label: KIND_LABELS.score, value: scoreText(filter) }));
  (filters.where ?? []).forEach((filter, index) =>
    chips.push({ id: `where:${index}`, kind: "where", index, label: `${filter.path} · ${whereText(filter)}`, value: customText(filter) }),
  );
  return chips;
}

function withoutIndex<T>(items: T[] | undefined, index: number | undefined): T[] | undefined {
  const kept = (items ?? []).filter((_, position) => position !== index);
  return kept.length > 0 ? kept : undefined;
}

/** The filters without the one a chip stands for. */
export function withoutChip(filters: SearchFilters, chip: Pick<Chip, "kind" | "index">): SearchFilters {
  const next: SearchFilters = { ...filters };
  if (chip.kind === "date") {
    delete next.from;
    delete next.to;
  } else if (chip.kind === "score") {
    next.score = withoutIndex(filters.score, chip.index);
  } else if (chip.kind === "where") {
    next.where = withoutIndex(filters.where, chip.index);
  } else {
    delete next[chip.kind];
  }
  if (next.score === undefined) delete next.score;
  if (next.where === undefined) delete next.where;
  return next;
}

/** A node of the server's filter tree. */
export type PathFilterJson = { predicate: { scope: CustomScope; path: string; op: CustomOp; value?: CustomValue } } | { and: PathFilterJson[] };

/**
 * One custom filter as a predicate of the server's filter tree. The whole-trace
 * scope tests one of the trace's own values (trace.duration_ms, ...), or the
 * root span's attributes through the trace view, as trace.attributes.*; the
 * other scopes test span attributes directly.
 */
export function customPredicate(filter: CustomFilter): PathFilterJson {
  const path = filter.scope === "trace" && !filter.path.startsWith("trace.") ? `trace.${filter.path}` : filter.path;
  const predicate = { scope: filter.scope, path, op: filter.op, ...(filter.op === "exists" ? {} : { value: filter.value }) };
  return { predicate };
}

/** Every custom filter must hold: one predicate, or an "and" of them. */
export function filterTree(filters: CustomFilter[] | undefined): PathFilterJson | undefined {
  if (!filters || filters.length === 0) return undefined;
  const predicates = filters.map(customPredicate);
  return predicates.length === 1 ? predicates[0] : { and: predicates };
}

/** How a value typed into the custom filter is sent, from the path's type in the schema. */
export type TypedValue = { value: CustomValue } | { error: string };

/** The element type of an array type ("[]i64" → "i64"); other types as they are. */
const elementType = (fieldType: string) => (fieldType.startsWith("[]") ? fieldType.slice(2) : fieldType);

const UNSAFE_INTEGER = "Whole numbers beyond ±9,007,199,254,740,991 cannot be sent exactly.";
/** A number as it would be sent, or why it cannot be: beyond 2^53 a whole number would be rounded. */
function numberValue(raw: string, whole: boolean): TypedValue {
  const number = raw.trim() === "" ? Number.NaN : Number(raw);
  if (!Number.isFinite(number)) return { error: "Enter a number." };
  if (whole && !Number.isInteger(number)) return { error: "Enter a whole number." };
  if (Number.isInteger(number) && !Number.isSafeInteger(number)) return { error: UNSAFE_INTEGER };
  return { value: number };
}

/**
 * The typed text as the value for a path of `fieldType`: a number for i64
 * and f64, a boolean for bool; for json (values of mixed types) a number or
 * true/false when it reads as one; otherwise the text itself.
 */
export function typedValue(raw: string, fieldType: string | undefined): TypedValue {
  const type = elementType(fieldType ?? "string");
  if (type === "i64" || type === "f64") return numberValue(raw, type === "i64");
  if (type === "bool") {
    if (raw === "true" || raw === "false") return { value: raw === "true" };
    return { error: "Pick true or false." };
  }
  if (type === "json") {
    if (raw === "true" || raw === "false") return { value: raw === "true" };
    if (raw.trim() !== "" && Number.isFinite(Number(raw))) return numberValue(raw, false);
  }
  return { value: raw };
}

/**
 * The filters without the custom filters whose operator cannot match their
 * path's type (= on a list, < on true/false), which a hand-edited link can
 * hold; `typeOf` gives a path's type, undefined while it is not known.
 */
export function fitToTypes(filters: SearchFilters, typeOf: (path: string) => string | undefined): { filters: SearchFilters; dropped: IgnoredParam[] } {
  const dropped: IgnoredParam[] = [];
  const kept = (filters.where ?? []).filter((filter) => {
    const type = typeOf(filter.path);
    if (type === undefined || opsFor(type).includes(filter.op)) return true;
    dropped.push({ param: "where", reason: `${OP_SYMBOLS[filter.op]} cannot match ${filter.path}, a ${type} value` });
    return false;
  });
  if (dropped.length === 0) return { filters, dropped };
  const next: SearchFilters = { ...filters, where: kept };
  if (kept.length === 0) delete next.where;
  return { filters: next, dropped };
}

/** A line that says how an operator works on a path of this type, when that may surprise. */
export function opHint(fieldType: string, op: CustomOp): string | undefined {
  if (fieldType.startsWith("[]")) return op === "contains" ? "Matches when the list has an element equal to the value." : undefined;
  if (fieldType === "json" && op !== "exists") return "This path holds values of mixed types: a number or true/false typed here is sent as such, anything else as text.";
  if ((op === "lt" || op === "gt") && !["i64", "f64", "bool"].includes(fieldType)) return 'Compares as text, character by character: "10" comes before "9".';
  if (op === "contains") return "Matches text that holds the value, letter case as typed.";
  return undefined;
}

/** Results per request; more are loaded by cursor while scrolling. */
export const PAGE_SIZE = 200;

export interface SortSpec {
  by: SortBy;
  order: SortOrder;
  score_name?: string;
}

/** The sort the URL asks for, with its defaults filled in. */
export function sortSpec(sort: SearchSort): SortSpec {
  return { by: sort.sort ?? "date", order: sort.order ?? "desc", ...(sort.sort === "score" && sort.sname ? { score_name: sort.sname } : {}) };
}

/** The body of POST /v1/traces/search, without the cursor. */
export interface SearchRequest {
  tenant_id: string;
  namespace: string;
  limit: number;
  sort: SortSpec;
  status?: SpanStatus[];
  models?: string[];
  span_types?: string[];
  tags?: string[];
  root_name_prefix?: string[];
  time_start?: string;
  time_end?: string;
  span_latency_ms?: Range;
  trace_latency_ms?: Range;
  span_cost_usd?: Range;
  trace_cost_usd?: Range;
  scores?: ScoreFilter[];
  text_query?: string;
  filter?: PathFilterJson;
}

const REQUEST_RANGES: Record<RangeKind, "span_latency_ms" | "trace_latency_ms" | "span_cost_usd" | "trace_cost_usd"> = {
  slat: "span_latency_ms",
  tlat: "trace_latency_ms",
  scost: "span_cost_usd",
  tcost: "trace_cost_usd",
};

function nonEmpty<T extends string>(values: T[]): T[] | undefined {
  return values.length > 0 ? values : undefined;
}

/** Builds the request from the URL's filters and sort. Different filters are AND-ed, values inside one OR-ed. */
export function searchRequest(tenant: string, namespace: string, filters: SearchFilters, sort: SearchSort): SearchRequest {
  const body: SearchRequest = {
    tenant_id: tenant,
    namespace,
    limit: PAGE_SIZE,
    sort: sortSpec(sort),
    status: nonEmpty(listOf(filters.status)),
    models: nonEmpty(listOf(filters.model)),
    span_types: nonEmpty(listOf(filters.type)),
    tags: nonEmpty(listOf(filters.tag)),
    root_name_prefix: nonEmpty(listOf(filters.root)),
    time_start: filters.from,
    time_end: filters.to,
    scores: filters.score,
    text_query: filters.q === undefined ? undefined : toTextQuery(filters.q),
    filter: filterTree(filters.where),
  };
  for (const kind of RANGE_KINDS) body[REQUEST_RANGES[kind]] = parseRange(filters[kind]);
  return Object.fromEntries(Object.entries(body).filter(([, value]) => value !== undefined)) as SearchRequest;
}
