// Reading view state out of the URL. Everything the user can change is a
// search parameter, so a reload or a pasted link shows the same view.

import type { CustomFilter, CustomOp, CustomScope, OneOrMany, ScoreFilter, SearchFilters, SearchSort, SpanStatus } from "../api/types";
import { OP_SYMBOLS, isAttributePath, opsFor, traceField } from "./paths";
import type { Fold } from "./tree";
import { formatZoom, parseZoom } from "./zoom";

export type TraceView = "tree" | "waterfall";
export type DetailTab = "overview" | "input" | "output" | "attributes" | "raw";

/** The results page: the filters, the sort, and how far the list is scrolled. */
export interface ResultsSearch extends SearchFilters, SearchSort {
  /** Index of the first result row shown; absent at the top of the list. */
  top?: number;
  /** The traces ticked for a comparison, in the order they were ticked: at most two. */
  cmp?: string[];
}

export interface TraceSearch extends ResultsSearch {
  /** Selected span id. */
  span?: string;
  view?: TraceView;
  /** "all" when every span is collapsed by default. */
  fold?: Fold;
  /** Span ids whose collapsed state is the opposite of the default. */
  x?: string[];
  tab?: DetailTab;
  /** "Find in trace" text. */
  find?: string;
  /** Index of the first span row shown; absent at the top of the list. */
  scroll?: number;
  /** Large inputs and outputs are shown whole. */
  full?: boolean;
  // Debugging (trace page):
  /** Text that narrows the attributes table of the selected span. */
  attr?: string;
  /** Nodes of the input/output JSON trees (and long texts in them) whose open or closed state differs from the default. */
  j?: string[];
  /** The per-model table: shown or hidden by hand. Absent: shown when a span of the trace failed. */
  bymodel?: "show" | "hide";
  /** The waterfall's zoom, "<start>..<end>" in ms after the trace's start; absent for the whole trace. */
  zoom?: string;
  /** "off" when the critical path is not marked; absent, it is. */
  critical?: "off";
}

const STATUSES: readonly SpanStatus[] = ["ok", "error", "timeout"];
const TABS: readonly DetailTab[] = ["overview", "input", "output", "attributes", "raw"];
const SORTS = ["duration", "cost", "tokens", "errors", "score"] as const;
const CUSTOM_OPS: readonly CustomOp[] = ["eq", "ne", "lt", "gt", "contains", "exists"];
const CUSTOM_SCOPES: readonly CustomScope[] = ["any", "all", "root", "trace"];
const MAX_ROW_INDEX = 10_000_000;
/** More than anyone builds by hand; keeps a pasted link from making a huge request. */
const MAX_LIST_ITEMS = 50;
/** How many opened and closed JSON nodes a trace link keeps. */
const MAX_JSON_KEYS = 200;
/** "min..max", either side optional but not both: "100..", "..2.5", "-1..1.5". */
const RANGE = /^(-?\d+(?:\.\d+)?)?\.\.(-?\d+(?:\.\d+)?)?$/;

/**
 * Reads one value of the address. Lists, objects and "quoted text" (which is
 * how the viewer writes text that would otherwise look like a number) are
 * JSON; anything else stays the text it is, so a typed ?q=1e3 is the text
 * "1e3", not the number 1000.
 */
export function parseSearchValue(value: string): unknown {
  try {
    const parsed: unknown = JSON.parse(value);
    return typeof parsed === "string" || (typeof parsed === "object" && parsed !== null) ? parsed : value;
  } catch {
    return value;
  }
}

function text(value: unknown): string | undefined {
  if (typeof value === "string") return value === "" ? undefined : value;
  // The router parses ?q=42 as a number and ?q=true as a boolean.
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return undefined;
}

function instant(value: unknown): string | undefined {
  const raw = text(value);
  return raw !== undefined && !Number.isNaN(Date.parse(raw)) ? raw : undefined;
}

const isNumber = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);
const isObject = (value: unknown): value is Record<string, unknown> => typeof value === "object" && value !== null && !Array.isArray(value);

/** One value or a list of them, without repeats; a list of one is written as the value itself. */
function oneOrMany<T extends string>(value: unknown, allowed?: readonly T[]): OneOrMany<T> | undefined {
  const items = (Array.isArray(value) ? value : [value]).map(text).filter((item): item is string => item !== undefined);
  const kept = [...new Set(items)].filter((item): item is T => !allowed || (allowed as readonly string[]).includes(item)).slice(0, MAX_LIST_ITEMS);
  if (kept.length === 0) return undefined;
  return kept.length === 1 ? kept[0] : kept;
}

/** The items of a one-or-many filter value. */
export function listOf<T extends string>(value: OneOrMany<T> | undefined): T[] {
  if (value === undefined) return [];
  return Array.isArray(value) ? value : [value];
}

/** A numeric range in the URL's "min..max" form. */
export interface Range {
  min?: number;
  max?: number;
}

/** Reads "min..max"; undefined when malformed, open on both sides, or with the minimum above the maximum. */
export function parseRange(value: unknown): Range | undefined {
  const match = typeof value === "string" ? RANGE.exec(value) : null;
  if (!match || (match[1] === undefined && match[2] === undefined)) return undefined;
  const range: Range = {};
  if (match[1] !== undefined) range.min = Number(match[1]);
  if (match[2] !== undefined) range.max = Number(match[2]);
  return range.min !== undefined && range.max !== undefined && range.min > range.max ? undefined : range;
}

/** Writes a range as "min..max"; undefined when both sides are open. */
export function formatRange(range: Range): string | undefined {
  const written = `${plainNumber(range.min)}..${plainNumber(range.max)}`;
  return parseRange(written) ? written : undefined;
}

/** A number without an exponent (0.0000001, not 1e-7), or "" when there is none. */
function plainNumber(value: number | undefined): string {
  if (value === undefined || !Number.isFinite(value)) return "";
  const written = String(value);
  return written.includes("e") ? value.toFixed(20).replace(/\.?0+$/, "") : written;
}

function range(value: unknown): string | undefined {
  const parsed = parseRange(value);
  return parsed ? formatRange(parsed) : undefined;
}

function scoreFilter(value: unknown): ScoreFilter | undefined {
  if (!isObject(value)) return undefined;
  const name = text(value.name);
  if (name === undefined || (value.scope !== "span" && value.scope !== "trace")) return undefined;
  const filter: ScoreFilter = { name, scope: value.scope };
  if (isNumber(value.min)) filter.min = value.min;
  if (isNumber(value.max)) filter.max = value.max;
  return filter.min !== undefined && filter.max !== undefined && filter.min > filter.max ? undefined : filter;
}

function customFilter(value: unknown): CustomFilter | undefined {
  if (!isObject(value)) return undefined;
  const { path, op, scope } = value;
  if (!(CUSTOM_OPS as readonly unknown[]).includes(op) || !(CUSTOM_SCOPES as readonly unknown[]).includes(scope)) return undefined;
  // A span attribute for any scope (for the whole trace: the root span's); a trace value only for the whole trace.
  if (typeof path !== "string" || !(isAttributePath(path) || (scope === "trace" && traceField(path)))) return undefined;
  const filter: CustomFilter = { path, op: op as CustomOp, scope: scope as CustomScope };
  // A trace value's type is known here; an attribute's comes with the schema (SearchPage).
  const field = traceField(path);
  if (field && !opsFor(field.fieldType).includes(filter.op)) return undefined;
  if (op === "exists") return filter;
  const typed = value.value;
  if (typeof typed === "string" || typeof typed === "boolean" || exactNumber(typed)) return { ...filter, value: typed };
  return undefined;
}

/** A number that can be sent as it is: beyond 2^53 a whole number has already lost digits. */
const exactNumber = (value: unknown): value is number => isNumber(value) && (!Number.isInteger(value) || Number.isSafeInteger(value));

function objects<T>(value: unknown, read: (item: unknown) => T | undefined): T[] | undefined {
  if (!Array.isArray(value)) return undefined;
  const kept = value.map(read).filter((item): item is T => item !== undefined);
  const unique = kept.filter((item, index) => kept.findIndex((other) => JSON.stringify(other) === JSON.stringify(item)) === index);
  return unique.length > 0 ? unique.slice(0, MAX_LIST_ITEMS) : undefined;
}

/** Keeps only well-formed filters, in one fixed order; anything else in the URL is dropped. */
export function parseFilters(search: Record<string, unknown>): SearchFilters {
  const filters: SearchFilters = {
    q: text(search.q),
    status: oneOrMany(search.status, STATUSES),
    model: oneOrMany(search.model),
    type: oneOrMany(search.type),
    tag: oneOrMany(search.tag),
    root: oneOrMany(search.root),
    ...timeRange(instant(search.from), instant(search.to)),
    slat: range(search.slat),
    tlat: range(search.tlat),
    scost: range(search.scost),
    tcost: range(search.tcost),
    score: objects(search.score, scoreFilter),
    where: objects(search.where, customFilter),
  };
  return withoutEmpty(filters);
}

/** A date range; one that ends before it starts is left out whole. */
function timeRange(from: string | undefined, to: string | undefined): Pick<SearchFilters, "from" | "to"> {
  if (from !== undefined && to !== undefined && Date.parse(from) > Date.parse(to)) return {};
  return { from, to };
}

const FILTER_PARAMS = ["q", "status", "model", "type", "tag", "root", "from", "to", "slat", "tlat", "scost", "tcost", "score", "where"] as const;

/** How many values a parameter holds: the entries of a list, else one. */
const valueCount = (value: unknown) => (Array.isArray(value) ? value.length : value === undefined || value === "" ? 0 : 1);

/** A parameter of a link that was left out, and why. */
export interface IgnoredParam {
  param: string;
  reason: string;
}

const RANGE_PARAMS = new Set(["slat", "tlat", "scost", "tcost"]);

/** Why one custom filter of a link could not be used. */
function customReason(value: unknown): string {
  if (!isObject(value)) return "not a custom filter";
  const field = typeof value.path === "string" ? traceField(value.path) : undefined;
  if (field && typeof value.op === "string" && !opsFor(field.fieldType).includes(value.op as CustomOp)) return `${OP_SYMBOLS[value.op as CustomOp]} cannot match ${field.path}, a ${field.fieldType} value`;
  if (isNumber(value.value) && !exactNumber(value.value)) return "a number too large to send exactly";
  return "not a custom filter this viewer can send";
}

/** Why a filter parameter of a link was left out. */
function reasonFor(param: string, value: unknown, search: Record<string, unknown>): string {
  if (param === "status") return "not ok, error or timeout";
  if (param === "from" || param === "to") {
    const bothDates = instant(search.from) !== undefined && instant(search.to) !== undefined;
    return bothDates ? "the date range ends before it starts" : "not a date";
  }
  if (RANGE_PARAMS.has(param)) return typeof value === "string" && RANGE.test(value) ? "its minimum is above its maximum" : "not a min..max range";
  if (param === "score") {
    const flipped = Array.isArray(value) && value.some((item) => isObject(item) && isNumber(item.min) && isNumber(item.max) && item.min > item.max);
    return flipped ? "a minimum above its maximum" : "not a score filter";
  }
  return "not text";
}

/**
 * The filter and sort parameters of an address that could not be read, with
 * the reason: they are left out of the search, and the page says so.
 */
export function ignoredParams(search: Record<string, unknown>): IgnoredParam[] {
  const filters = parseFilters(search) as Record<string, unknown>;
  const ignored: IgnoredParam[] = FILTER_PARAMS.filter((param) => param !== "where" && valueCount(search[param]) > valueCount(filters[param])).map((param) => ({ param, reason: reasonFor(param, search[param], search) }));
  // Each custom filter on its own, with its own reason.
  const where = search.where === undefined ? [] : Array.isArray(search.where) ? search.where : [search.where];
  for (const item of where) if (customFilter(item) === undefined) ignored.push({ param: "where", reason: customReason(item) });
  const sort = parseSort(search);
  if (search.sort !== undefined && search.sort !== "date" && sort.sort === undefined) ignored.push({ param: "sort", reason: "not a column to sort by" });
  if (search.order !== undefined && search.order !== "desc" && sort.order === undefined) ignored.push({ param: "order", reason: "not asc or desc" });
  return ignored;
}

/** The sort from the URL; the default (date, newest first) is left out. */
export function parseSort(search: Record<string, unknown>): SearchSort {
  const sort = (SORTS as readonly unknown[]).includes(search.sort) ? (search.sort as SearchSort["sort"]) : undefined;
  const sname = sort === "score" ? text(search.sname) : undefined;
  return withoutEmpty({ sort, order: search.order === "asc" ? "asc" : undefined, sname });
}

function withoutEmpty<T extends object>(value: T): T {
  return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined)) as T;
}

/** A row index: a whole number above zero (zero, the top, is left out of the URL). */
function rowIndex(value: unknown): number | undefined {
  const index = Number(value);
  return typeof value !== "boolean" && Number.isInteger(index) && index > 0 && index <= MAX_ROW_INDEX ? index : undefined;
}

export function parseResultsSearch(search: Record<string, unknown>): ResultsSearch {
  const parsed: ResultsSearch = { ...parseFilters(search), ...parseSort(search) };
  const top = rowIndex(search.top);
  if (top !== undefined) parsed.top = top;
  const cmp = tickedTraces(search.cmp);
  if (cmp.length > 0) parsed.cmp = cmp;
  return parsed;
}

// --- Comparison (compare-eng) ------------------------------------------------

/** How many traces can be ticked for a comparison. */
export const MAX_TICKED = 2;

/** The ticked trace ids of an address: distinct, at most two; one id may be written without a list. */
function tickedTraces(value: unknown): string[] {
  const items = (Array.isArray(value) ? value : [value]).map(text).filter((id): id is string => id !== undefined);
  return [...new Set(items)].slice(0, MAX_TICKED);
}

/** The ticks after a click on a trace's box: ticked if it was not (and there is room), unticked if it was. */
export function toggleTicked(ticked: readonly string[], traceId: string): string[] {
  if (ticked.includes(traceId)) return ticked.filter((id) => id !== traceId);
  return ticked.length >= MAX_TICKED ? [...ticked] : [...ticked, traceId];
}

export type CompareTab = "fields" | "input" | "output" | "error" | "attributes";
const COMPARE_TABS: readonly CompareTab[] = ["fields", "input", "output", "error", "attributes"];

/** The comparison page: the two traces, and what is selected, filtered and scrolled. */
export interface CompareSearch extends ResultsSearch {
  /** Trace A and trace B. */
  a?: string;
  b?: string;
  /** The selected row: "a:<span id in A>", or "b:<span id in B>" for a span only B has. */
  row?: string;
  /** "diff": only the rows that differ (and the rows above them). */
  show?: "diff";
  /** The tab of the selected pair's details; absent for the first ("fields"). */
  tab?: CompareTab;
  /** Index of the first row shown; absent when the page decides (it opens at the first difference). */
  scroll?: number;
  /** "all": a text difference shows every line, not only the changed ones and their surroundings. */
  lines?: "all";
}

export function parseCompareSearch(search: Record<string, unknown>): CompareSearch {
  const parsed: CompareSearch = parseResultsSearch(search);
  const a = text(search.a);
  if (a !== undefined) parsed.a = a;
  const b = text(search.b);
  if (b !== undefined) parsed.b = b;
  const row = text(search.row);
  if (row !== undefined && /^[ab]:./s.test(row)) parsed.row = row;
  if (search.show === "diff") parsed.show = "diff";
  const tab = text(search.tab);
  if (tab !== undefined && tab !== "fields" && (COMPARE_TABS as readonly string[]).includes(tab)) parsed.tab = tab as CompareTab;
  // Row 0 is kept here, unlike elsewhere: it says "at the top", where no value says "at the first difference".
  const scroll = search.scroll === 0 ? 0 : rowIndex(search.scroll);
  if (scroll !== undefined) parsed.scroll = scroll;
  if (search.lines === "all") parsed.lines = "all";
  return parsed;
}

// --- end of comparison -------------------------------------------------------

/** The filters part of the results page's URL state. */
export function filtersOf(search: ResultsSearch): SearchFilters {
  return parseFilters(search as Record<string, unknown>);
}

/** The JSON-node list with one node's state flipped; when the list is full the oldest entries go. */
export function toggleJsonKey(keys: readonly string[], key: string): string[] {
  return keys.includes(key) ? keys.filter((other) => other !== key) : [...keys, key].slice(-MAX_JSON_KEYS);
}

export function parseTraceSearch(search: Record<string, unknown>): TraceSearch {
  const parsed: TraceSearch = parseResultsSearch(search);
  const span = text(search.span);
  if (span !== undefined) parsed.span = span;
  if (search.view === "waterfall") parsed.view = "waterfall";
  if (search.fold === "all") parsed.fold = "all";
  if (Array.isArray(search.x)) {
    const ids = search.x.map(text).filter((id): id is string => id !== undefined);
    if (ids.length > 0) parsed.x = ids;
  }
  const tab = text(search.tab);
  if (tab !== undefined && tab !== "overview" && (TABS as readonly string[]).includes(tab)) parsed.tab = tab as DetailTab;
  const find = text(search.find);
  if (find !== undefined) parsed.find = find;
  const scroll = rowIndex(search.scroll);
  if (scroll !== undefined) parsed.scroll = scroll;
  if (search.full === true || search.full === 1) parsed.full = true;
  // Debugging (trace page):
  const attr = text(search.attr);
  if (attr !== undefined) parsed.attr = attr;
  if (Array.isArray(search.j)) {
    const keys = [...new Set(search.j.map(text).filter((key): key is string => key !== undefined))].slice(0, MAX_JSON_KEYS);
    if (keys.length > 0) parsed.j = keys;
  }
  if (search.bymodel === "show" || search.bymodel === "hide") parsed.bymodel = search.bymodel;
  const zoom = parseZoom(search.zoom);
  if (zoom) parsed.zoom = formatZoom(zoom);
  if (search.critical === "off") parsed.critical = "off";
  return parsed;
}

/** The results-page part of a trace page's URL, for the link back to the results. */
export function resultsOf(search: TraceSearch): ResultsSearch {
  return parseResultsSearch(search as Record<string, unknown>);
}
