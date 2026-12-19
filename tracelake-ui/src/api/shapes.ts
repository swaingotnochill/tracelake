// Checks that an answer has the shape the pages rely on, so that an answer
// from something that is not a TraceLake server (a proxy's page, an older or
// newer API) is reported as such instead of breaking the page while drawing.

import type { DeletedTrace, NamespaceList, NamespaceSchema, RecordList, SearchPage, TableList, TableRecord, TableSchema, Trace, Whoami } from "./types";

type Fields = Record<string, unknown>;

const isObject = (value: unknown): value is Fields => typeof value === "object" && value !== null && !Array.isArray(value);
const isText = (value: unknown): value is string => typeof value === "string";
const isCount = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);
const isTextOrNull = (value: unknown): boolean => value === null || value === undefined || isText(value);

export function isNamespaceList(body: unknown): body is NamespaceList {
  return isObject(body) && Array.isArray(body.namespaces) && body.namespaces.every((entry) => isObject(entry) && isText(entry.tenant_id) && isText(entry.namespace));
}

const isFlag = (value: unknown): boolean => typeof value === "boolean";
const isCountOrNull = (value: unknown): boolean => value === null || isCount(value);
const isTextList = (value: unknown): boolean => Array.isArray(value) && value.every(isText);

function isRoot(root: unknown): boolean {
  return (
    isObject(root) &&
    isText(root.span_id) &&
    isText(root.name) &&
    isText(root.status) &&
    isText(root.start_time) &&
    isTextOrNull(root.end_time) &&
    isCountOrNull(root.duration_ms ?? null) &&
    isTextOrNull(root.input_preview) &&
    isTextOrNull(root.output_preview) &&
    isFlag(root.input_truncated ?? false) &&
    isFlag(root.output_truncated ?? false)
  );
}

function isTraceRow(row: unknown): boolean {
  return (
    isObject(row) &&
    isText(row.trace_id) &&
    isText(row.start_time) &&
    isText(row.status) &&
    isCount(row.span_count) &&
    isCount(row.error_count) &&
    isCountOrNull(row.duration_ms ?? null) &&
    isCountOrNull(row.tokens ?? null) &&
    isCountOrNull(row.cost_usd ?? null) &&
    isTextList(row.models) &&
    isTextList(row.tags) &&
    isTextList(row.span_types) &&
    Array.isArray(row.scores) &&
    row.scores.every((score) => isObject(score) && isText(score.name) && isCount(score.max) && isCount(score.min)) &&
    (row.first_error === null || row.first_error === undefined || (isObject(row.first_error) && isText(row.first_error.name) && isTextOrNull(row.first_error.message))) &&
    isRoot(row.root)
  );
}

export function isSearchPage(body: unknown): body is SearchPage {
  return isObject(body) && Array.isArray(body.traces) && body.traces.every(isTraceRow) && isTextOrNull(body.next_cursor) && isCount(body.total) && isFlag(body.total_capped);
}

export function isNamespaceSchema(body: unknown): body is NamespaceSchema {
  return (
    isObject(body) &&
    isObject(body.paths) &&
    Object.values(body.paths).every((entry) => isObject(entry) && isText(entry.field_type)) &&
    isTextList(body.models) &&
    isTextList(body.tags) &&
    isTextList(body.span_types) &&
    isTextList(body.score_names)
  );
}

export function isTrace(body: unknown): body is Trace {
  return (
    isObject(body) &&
    Array.isArray(body.spans) &&
    body.spans.every(
      (span) =>
        isObject(span) &&
        isText(span.span_id) &&
        isText(span.name) &&
        isText(span.start_time) &&
        isText(span.status) &&
        isTextOrNull(span.parent_span_id) &&
        isTextOrNull(span.end_time) &&
        isTextOrNull(span.model) &&
        isTextOrNull(span.error) &&
        (span.span_type === undefined || isText(span.span_type) || isObject(span.span_type)) &&
        (span.tokens === null || span.tokens === undefined || (isObject(span.tokens) && isCount(span.tokens.total) && isCount(span.tokens.prompt) && isCount(span.tokens.completion))) &&
        (span.cost_usd === null || span.cost_usd === undefined || isCount(span.cost_usd)) &&
        (span.tags === null || span.tags === undefined || (Array.isArray(span.tags) && span.tags.every(isText))) &&
        (span.scores === null || span.scores === undefined || (Array.isArray(span.scores) && span.scores.every((score) => isObject(score) && isText(score.name) && isCount(score.value)))),
    )
  );
}

// Debugging (trace page):

export function isWhoami(body: unknown): body is Whoami {
  return isObject(body) && (body.auth === "none" || body.auth === "admin" || body.auth === "tenant") && isTextOrNull(body.tenant_id) && isFlag(body.can_write);
}

export function isDeletedTrace(body: unknown): body is DeletedTrace {
  return isObject(body) && isCount(body.deleted_spans);
}

export function isTableList(body: unknown): body is TableList {
  return isObject(body) && isTextList(body.tables);
}

export function isTableSchema(body: unknown): body is TableSchema {
  return (
    isObject(body) &&
    isCount(body.version) &&
    isText(body.table) &&
    isText(body.primary_key) &&
    Array.isArray(body.fields) &&
    body.fields.every((field) => isObject(field) && isText(field.name) && isText(field.field_type) && isFlag(field.required))
  );
}

export function isRecordList(body: unknown): body is RecordList {
  return (
    isObject(body) &&
    Array.isArray(body.records) &&
    body.records.every(isObject) &&
    isCount(body.scanned_segments) &&
    isCount(body.pruned_segments)
  );
}

export function isRecord(body: unknown): body is TableRecord {
  return isObject(body);
}
