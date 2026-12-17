// The search's expected answers, worked out from a corpus's spans the way
// docs/api.md defines them, without the server: the trace values derived from
// all spans, every filter, the sort with its tie-break, and the total. Specs
// compare what the viewer shows with this, so a wrong server answer or a
// wrong request from the viewer both fail.
import fs from "node:fs";
import type { Span, SpanStatus, TraceRow } from "./span";

/** The server counts matches up to this many and then says "10000+". */
export const TOTAL_CAP = 10_000;
const PREVIEW_BYTES = 512;
const UNINDEXED_WORD_BYTES = 40;
const STATUS_RANK: Record<SpanStatus, number> = { ok: 0, timeout: 1, error: 2 };

type Range = { min?: number; max?: number };
type Scalar = string | number | boolean;

/** The request fields the oracle understands (the viewer sends no others). */
export interface SearchBody {
  time_start?: string;
  time_end?: string;
  status?: SpanStatus | SpanStatus[];
  models?: string[];
  span_types?: string[];
  tags?: string[];
  root_name_prefix?: string[];
  span_latency_ms?: Range;
  trace_latency_ms?: Range;
  span_cost_usd?: Range;
  trace_cost_usd?: Range;
  scores?: { name: string; scope: "span" | "trace"; min?: number; max?: number }[];
  text_query?: string;
  filter?: FilterNode;
  sort?: { by: "date" | "duration" | "cost" | "tokens" | "errors" | "score"; order: "asc" | "desc"; score_name?: string };
}

export type FilterNode = { predicate: { scope: "span" | "any" | "all" | "root" | "trace"; path: string; op: string; value?: Scalar } } | { and: FilterNode[] } | { or: FilterNode[] };

/** A trace with its derived row and its spans. */
export interface OracleTrace {
  row: TraceRow;
  spans: Span[];
  rootSpan: Span;
}

export const spanTypeName = (type: Span["span_type"]) => (typeof type === "string" ? type : `custom:${type.custom}`);
const ms = (iso: string) => Date.parse(iso);
const byStartThenId = (left: Span, right: Span) => ms(left.start_time) - ms(right.start_time) || (left.span_id < right.span_id ? -1 : left.span_id > right.span_id ? 1 : 0);
const sortedDistinct = (values: Iterable<string>) => [...new Set(values)].sort();

/** Reads a spans.jsonl; a later copy of a span (same trace and span id) replaces an earlier one. */
export function readSpans(file: string): Span[] {
  const bySpan = new Map<string, Span>();
  for (const line of fs.readFileSync(file, "utf8").split("\n")) {
    if (line.trim() === "") continue;
    const span = JSON.parse(line) as Span;
    bySpan.set(`${span.trace_id}\u0000${span.span_id}`, span);
  }
  return [...bySpan.values()];
}

/** The root: no parent; else a parent outside the trace; else (a cycle) the earliest span. */
export function rootOf(spans: Span[]): Span {
  const ordered = [...spans].sort(byStartThenId);
  const ids = new Set(spans.map((span) => span.span_id));
  return ordered.find((span) => span.parent_span_id === null) ?? ordered.find((span) => !ids.has(span.parent_span_id ?? "")) ?? (ordered[0] as Span);
}

/** A JSON value with every object's keys in order, as the server's JSON library writes them. */
function sortedKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortedKeys);
  if (value === null || typeof value !== "object") return value;
  return Object.fromEntries(Object.keys(value).sort().map((key) => [key, sortedKeys((value as Record<string, unknown>)[key])]));
}

/**
 * A payload as preview text: a string as itself, anything else as compact
 * JSON, cut to 512 bytes at a character boundary. (A float with nothing after
 * the point, 1.0, is written "1.0" by the server and "1" here.)
 */
export function preview(payload: unknown): { text: string | null; truncated: boolean } {
  if (payload === null || payload === undefined) return { text: null, truncated: false };
  const text = typeof payload === "string" ? payload : JSON.stringify(sortedKeys(payload));
  const bytes = Buffer.from(text, "utf8");
  if (bytes.length <= PREVIEW_BYTES) return { text, truncated: false };
  let end = PREVIEW_BYTES;
  // Back up over UTF-8 continuation bytes (10xxxxxx) to a character boundary.
  while (end > 0 && ((bytes[end] ?? 0) & 0xc0) === 0x80) end -= 1;
  return { text: bytes.subarray(0, end).toString("utf8"), truncated: true };
}

function sumOrNull(values: (number | null | undefined)[]): number | null {
  const present = values.filter((value): value is number => typeof value === "number");
  return present.length === 0 ? null : present.reduce((sum, value) => sum + value, 0);
}

function scoreStats(spans: Span[]): TraceRow["scores"] {
  const stats = new Map<string, { name: string; min: number; max: number; count: number }>();
  for (const span of spans) {
    for (const score of span.scores ?? []) {
      const stat = stats.get(score.name) ?? { name: score.name, min: score.value, max: score.value, count: 0 };
      stat.min = Math.min(stat.min, score.value);
      stat.max = Math.max(stat.max, score.value);
      stat.count += 1;
      stats.set(score.name, stat);
    }
  }
  return [...stats.values()].sort((left, right) => (left.name < right.name ? -1 : 1));
}

/** The derived values of one trace. */
export function deriveTrace(spans: Span[]): OracleTrace {
  const root = rootOf(spans);
  const start = Math.min(...spans.map((span) => ms(span.start_time)));
  const ends = spans.filter((span) => span.end_time !== null).map((span) => ms(span.end_time ?? ""));
  const end = ends.length > 0 ? Math.max(...ends) : null;
  const status = spans.reduce<SpanStatus>((worst, span) => (STATUS_RANK[span.status] > STATUS_RANK[worst] ? span.status : worst), "ok");
  const failed = [...spans].sort(byStartThenId).find((span) => span.status === "error" || (span.error ?? "") !== "");
  const input = preview(root.input);
  const output = preview(root.output);
  const row: TraceRow = {
    trace_id: root.trace_id,
    start_time: new Date(start).toISOString(),
    end_time: end === null ? null : new Date(end).toISOString(),
    duration_ms: end === null ? null : end - start,
    status,
    span_count: spans.length,
    error_count: spans.filter((span) => span.status === "error").length,
    tokens: sumOrNull(spans.map((span) => span.tokens?.total)),
    cost_usd: sumOrNull(spans.map((span) => span.cost_usd)),
    models: sortedDistinct(spans.flatMap((span) => (span.model ? [span.model] : []))),
    tags: sortedDistinct(spans.flatMap((span) => span.tags ?? [])),
    span_types: sortedDistinct(spans.map((span) => spanTypeName(span.span_type))),
    scores: scoreStats(spans),
    first_error: failed ? { span_id: failed.span_id, name: failed.name, message: failed.error || null } : null,
    root: {
      span_id: root.span_id,
      name: root.name,
      span_type: spanTypeName(root.span_type),
      status: root.status,
      start_time: root.start_time,
      end_time: root.end_time,
      duration_ms: root.end_time === null ? null : ms(root.end_time) - ms(root.start_time),
      input_preview: input.text,
      input_truncated: input.truncated,
      output_preview: output.text,
      output_truncated: output.truncated,
    },
  };
  return { row, spans, rootSpan: root };
}

/** Every trace of a corpus with its derived values. */
export function deriveTraces(spans: Span[]): OracleTrace[] {
  const byTrace = new Map<string, Span[]>();
  for (const span of spans) {
    const list = byTrace.get(span.trace_id);
    if (list) list.push(span);
    else byTrace.set(span.trace_id, [span]);
  }
  return [...byTrace.values()].map(deriveTrace);
}

const inRange = (value: number | null | undefined, range: Range | undefined) =>
  range === undefined || (typeof value === "number" && (range.min === undefined || value >= range.min) && (range.max === undefined || value <= range.max));
const spanDuration = (span: Span) => (span.end_time === null ? null : ms(span.end_time) - ms(span.start_time));
const listOf = <T>(value: T | T[] | undefined): T[] | undefined => (value === undefined ? undefined : Array.isArray(value) ? value : [value]);

/** The trace's value for a score name: the highest over its spans (null when none has it). */
export function traceScore(trace: OracleTrace, name: string | undefined): number | null {
  const values = trace.spans.flatMap((span) => (span.scores ?? []).filter((score) => name === undefined || score.name === name).map((score) => score.value));
  return values.length === 0 ? null : Math.max(...values);
}

function matchesStructure(trace: OracleTrace, body: SearchBody): boolean {
  const { row, spans } = trace;
  const start = ms(row.start_time);
  if (body.time_start !== undefined && start < ms(body.time_start)) return false;
  if (body.time_end !== undefined && start > ms(body.time_end)) return false;
  const statuses = listOf(body.status);
  if (statuses && !statuses.includes(row.status)) return false;
  if (body.models && !row.models.some((model) => body.models?.includes(model))) return false;
  if (body.span_types && !row.span_types.some((type) => body.span_types?.includes(type))) return false;
  if (body.tags && !row.tags.some((tag) => body.tags?.includes(tag))) return false;
  if (body.root_name_prefix && !body.root_name_prefix.some((prefix) => row.root.name.startsWith(prefix))) return false;
  if (body.span_latency_ms && !spans.some((span) => span.end_time !== null && inRange(spanDuration(span), body.span_latency_ms))) return false;
  if (!inRange(row.duration_ms, body.trace_latency_ms)) return false;
  if (body.span_cost_usd && !spans.some((span) => inRange(span.cost_usd, body.span_cost_usd))) return false;
  if (!inRange(row.cost_usd, body.trace_cost_usd)) return false;
  for (const score of body.scores ?? []) {
    const ok =
      score.scope === "trace"
        ? inRange(traceScore(trace, score.name), score)
        : spans.some((span) => (span.scores ?? []).some((item) => item.name === score.name && inRange(item.value, score)));
    if (!ok) return false;
  }
  return true;
}

// ---- Text: the server's index splits name, input, output and error into lower-cased words of letters and digits.

const WORD = /[\p{Alphabetic}\p{N}]+/gu;
const tokenize = (text: string) => (text.match(WORD) ?? []).map((word) => word.toLowerCase()).filter((word) => Buffer.byteLength(word) < UNINDEXED_WORD_BYTES);
/** The server indexes at most this many characters of each field. */
const MAX_INDEXED_TEXT_CHARS = 256 * 1024;

/** Every string in a JSON value, objects in key order, joined by spaces: what the server indexes for an input or output. */
function jsonText(value: unknown, out: string[] = []): string[] {
  if (typeof value === "string") out.push(value);
  else if (Array.isArray(value)) for (const item of value) jsonText(item, out);
  else if (value !== null && typeof value === "object") for (const key of Object.keys(value).sort()) jsonText((value as Record<string, unknown>)[key], out);
  return out;
}

const clipped = (text: string) => [...text].slice(0, MAX_INDEXED_TEXT_CHARS).join("");
const fieldText = (value: unknown) => (value === null || value === undefined ? "" : clipped(jsonText(value).map((text) => `${text} `).join("")));
const spanFields = (span: Span) => [clipped(span.name), fieldText(span.input), fieldText(span.output), clipped(span.error ?? "")].map(tokenize);

type TextNode = { term: string[] } | { all: true } | { not: TextNode } | { and: TextNode[] } | { or: TextNode[] };

/**
 * Parses the queries the viewer writes: words, "phrases", *, NOT, AND (binding
 * tighter than OR), OR and brackets, with an operator between every two terms. Terms side by side without one
 * (Tantivy's own default) are refused rather than guessed at.
 */
export function parseTextQuery(query: string): TextNode {
  const pieces = query.match(/"[^"]*"|\(|\)|[^\s()"]+/g) ?? [];
  let at = 0;
  const parseOr = (): TextNode => {
    const items: TextNode[] = [parseAnd()];
    while (pieces[at] === "OR") {
      at += 1;
      items.push(parseAnd());
    }
    if (at < pieces.length && pieces[at] !== ")") throw new Error(`oracle: "${query}" has terms without an operator between them`);
    return items.length === 1 ? (items[0] as TextNode) : { or: items };
  };
  const parseAnd = (): TextNode => {
    const items: TextNode[] = [parseUnary()];
    while (pieces[at] === "AND") {
      at += 1;
      items.push(parseUnary());
    }
    return items.length === 1 ? (items[0] as TextNode) : { and: items };
  };
  const parseUnary = (): TextNode => {
    if (pieces[at] !== "NOT") return parseAtom();
    at += 1;
    return { not: parseUnary() };
  };
  const parseAtom = (): TextNode => {
    const piece = pieces[at] ?? "";
    at += 1;
    if (piece === "(") {
      const inner = parseOr();
      at += 1;
      return inner;
    }
    if (piece === "*") return { all: true };
    return { term: tokenize(piece.replace(/"/g, "")) };
  };
  return parseOr();
}

function hasPhrase(words: string[], phrase: string[]): boolean {
  if (phrase.length === 0) return false;
  for (let index = 0; index + phrase.length <= words.length; index += 1) if (phrase.every((word, offset) => words[index + offset] === word)) return true;
  return false;
}

function spanMatchesText(fields: string[][], node: TextNode): boolean {
  if ("all" in node) return true;
  if ("not" in node) return !spanMatchesText(fields, node.not);
  if ("term" in node) return fields.some((words) => hasPhrase(words, node.term));
  if ("and" in node) return node.and.every((child) => spanMatchesText(fields, child));
  return node.or.some((child) => spanMatchesText(fields, child));
}

// ---- Custom filters over attribute paths (tracelake-query/src/path_filter.rs).

/** A path segment below its root: a key, or "[]" for every element of an array. */
type Segment = { key: string } | { each: true };

/** The segments of an attribute path after its root: .key, ["any key"], []. */
export function pathSegments(rest: string): Segment[] {
  const segments: Segment[] = [];
  const part = /\.([^.[\]]+)|\["((?:[^"\\]|\\.)*)"\]|\[\]/y;
  let at = 0;
  while (at < rest.length) {
    part.lastIndex = at;
    const match = part.exec(rest);
    if (!match) throw new Error(`oracle: cannot read the path "${rest}" at ${at}`);
    if (match[1] !== undefined) segments.push({ key: match[1] });
    else if (match[2] !== undefined) segments.push({ key: JSON.parse(`"${match[2]}"`) as string });
    else segments.push({ each: true });
    at = part.lastIndex;
  }
  return segments;
}

function resolve(value: unknown, path: Segment[]): unknown[] {
  if (path.length === 0) return value === undefined || value === null ? [] : [value];
  if (value === null || typeof value !== "object") return [];
  const [head, ...rest] = path;
  if (Array.isArray(value)) return head && "each" in head ? value.flatMap((item) => resolve(item, rest)) : value.flatMap((item) => resolve(item, path));
  if (!head || "each" in head) return [];
  return resolve((value as Record<string, unknown>)[head.key], rest);
}

/** A span attribute path ("attributes.a", 'attributes["b c"]') as segments below the attributes. */
function attributeSegments(path: string, root = "attributes"): Segment[] {
  if (!path.startsWith(root)) throw new Error(`oracle: ${path} is not under ${root}`);
  return pathSegments(path.slice(root.length));
}

const floorMs = (ms: number) => Math.trunc(ms);

/** One of the trace's own values, as the server's trace view computes it. */
function traceValue(trace: OracleTrace, field: string): unknown {
  const { row, spans } = trace;
  const starts = spans.map((span) => ms(span.start_time));
  const ends = spans.map((span) => (span.end_time === null ? ms(span.start_time) : ms(span.end_time)));
  const latencies = spans.filter((span) => span.end_time !== null).map((span) => floorMs(ms(span.end_time ?? "") - ms(span.start_time)));
  const scoreValues = spans.flatMap((span) => (span.scores ?? []).map((score) => score.value));
  switch (field) {
    case "trace_id":
      return row.trace_id;
    case "span_count":
      return row.span_count;
    case "status":
      return row.status;
    case "error_count":
      return row.error_count;
    case "has_error":
      return row.error_count > 0;
    case "models":
      return row.models;
    case "span_types":
      return [...new Set(row.span_types.map((type) => (type.startsWith("custom:") ? "custom" : type)))].sort();
    case "tool_calls":
      return spans.filter((span) => span.span_type === "tool").length;
    case "total_cost":
      return row.cost_usd ?? 0;
    case "total_tokens":
      return row.tokens ?? 0;
    case "duration_ms":
      return floorMs(Math.max(...ends) - Math.min(...starts));
    case "max_latency_ms":
      return latencies.length === 0 ? 0 : Math.max(...latencies);
    case "max_score":
      return scoreValues.length === 0 ? null : Math.max(...scoreValues);
    case "min_score":
      return scoreValues.length === 0 ? null : Math.min(...scoreValues);
    default:
      throw new Error(`oracle: trace.${field} is not modelled`);
  }
}

function compare(left: unknown, right: Scalar): number | undefined {
  if (typeof left === "number" && typeof right === "number") return left - right;
  if (typeof left === "string" && typeof right === "string") return left < right ? -1 : left > right ? 1 : 0;
  if (typeof left === "boolean" && typeof right === "boolean") return Number(left) - Number(right);
  return undefined;
}

/** Whether a value holds data: null, [], [null] and {} (and containers of only those) count as missing. */
function holdsData(value: unknown): boolean {
  if (value === null || value === undefined) return false;
  if (Array.isArray(value)) return value.some(holdsData);
  if (typeof value === "object") return Object.values(value).some(holdsData);
  return true;
}

function valuesMatch(found: unknown[], op: string, target: Scalar | undefined): boolean {
  const values = found.filter(holdsData);
  const scalars = values.flatMap((value) => (Array.isArray(value) ? value : [value])).filter((value) => value !== null);
  if (op === "exists") return values.length > 0;
  if (target === undefined) return false;
  if (op === "contains") {
    return values.some((value) => (typeof value === "string" && typeof target === "string" ? value.includes(target) : Array.isArray(value) && value.some((item) => compare(item, target) === 0)));
  }
  const results = scalars.map((value) => compare(value, target)).filter((result): result is number => result !== undefined);
  if (op === "eq") return results.some((result) => result === 0);
  if (op === "ne") return values.length > 0 && !results.some((result) => result === 0);
  if (op === "gt") return results.some((result) => result > 0);
  if (op === "lt") return results.some((result) => result < 0);
  throw new Error(`oracle: operator ${op} is not modelled`);
}

function matchesFilter(trace: OracleTrace, node: FilterNode): boolean {
  if ("and" in node) return node.and.every((child) => matchesFilter(trace, child));
  if ("or" in node) return node.or.some((child) => matchesFilter(trace, child));
  const { scope, path, op, value } = node.predicate;
  if (scope === "trace") {
    if (path.startsWith("trace.attributes")) return valuesMatch(resolve(trace.rootSpan.attributes, attributeSegments(path, "trace.attributes")), op, value);
    return valuesMatch(resolve(traceValue(trace, path.slice("trace.".length)), []), op, value);
  }
  const segments = attributeSegments(path);
  const test = (span: Span) => valuesMatch(resolve(span.attributes, segments), op, value);
  if (scope === "root") return test(trace.rootSpan);
  if (scope === "all") return trace.spans.every(test);
  return trace.spans.some(test);
}

// ---- Sort and search.

function sortValue(trace: OracleTrace, sort: NonNullable<SearchBody["sort"]>): number | null {
  switch (sort.by) {
    case "date":
      return ms(trace.row.start_time);
    case "duration":
      return trace.row.duration_ms;
    case "cost":
      return trace.row.cost_usd;
    case "tokens":
      return trace.row.tokens;
    case "errors":
      return trace.row.error_count;
    default:
      return traceScore(trace, sort.score_name);
  }
}

/** Orders traces as the server does: by value in the given order, traces without a value last, ties by trace id. */
export function sortTraces(traces: OracleTrace[], sort: SearchBody["sort"] = { by: "date", order: "desc" }): OracleTrace[] {
  const keyed = traces.map((trace) => ({ trace, value: sortValue(trace, sort) }));
  keyed.sort((left, right) => {
    if (left.value === null || right.value === null) {
      if (left.value !== right.value) return left.value === null ? 1 : -1;
    } else if (left.value !== right.value) {
      return sort.order === "asc" ? left.value - right.value : right.value - left.value;
    }
    return left.trace.row.trace_id < right.trace.row.trace_id ? -1 : 1;
  });
  return keyed.map((item) => item.trace);
}

/** Every matching trace in the server's order, and the total as the server reports it. */
export function search(traces: OracleTrace[], body: SearchBody): { traces: OracleTrace[]; total: number; capped: boolean } {
  const text = body.text_query ? parseTextQuery(body.text_query) : undefined;
  const matching = traces.filter((trace) => {
    if (!matchesStructure(trace, body)) return false;
    if (body.filter && !matchesFilter(trace, body.filter)) return false;
    return text === undefined || trace.spans.some((span) => spanMatchesText(spanFields(span), text));
  });
  const sorted = sortTraces(matching, body.sort);
  return { traces: sorted, total: Math.min(sorted.length, TOTAL_CAP), capped: sorted.length > TOTAL_CAP };
}
