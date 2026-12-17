import type { CustomOp } from "../api/types";

// The paths a custom filter can name: a span attribute as the schema lists it
// ("attributes.user_id", "attributes[\"space key\"]", "attributes.items[].name"),
// or, for the whole trace, one of the trace's own values.

/** An attribute path: "attributes" followed by a key, in dotted or bracket form. */
export function isAttributePath(path: string): boolean {
  return /^attributes(?:\.[^.[\]]|\[.)/u.test(path);
}

/** A value of the whole trace that a custom filter can test (docs/api.md, "Custom filter"). */
export interface TraceField {
  path: string;
  /** The value's type, as the schema writes types. */
  fieldType: string;
  /** What it is, for the dropdown. */
  label: string;
}

export const TRACE_FIELDS: readonly TraceField[] = [
  { path: "trace.duration_ms", fieldType: "i64", label: "duration, ms (first start to last end)" },
  { path: "trace.max_latency_ms", fieldType: "i64", label: "longest span, ms" },
  { path: "trace.total_cost", fieldType: "f64", label: "total cost, USD (0 without costs)" },
  { path: "trace.total_tokens", fieldType: "i64", label: "total tokens (0 without tokens)" },
  { path: "trace.span_count", fieldType: "i64", label: "number of spans" },
  { path: "trace.error_count", fieldType: "i64", label: "number of failed spans" },
  { path: "trace.has_error", fieldType: "bool", label: "has a failed span" },
  { path: "trace.tool_calls", fieldType: "i64", label: "number of tool spans" },
  { path: "trace.status", fieldType: "string", label: "status: ok, error or timeout" },
  { path: "trace.error", fieldType: "string", label: "an error text of its spans" },
  { path: "trace.models", fieldType: "[]string", label: "models used" },
  { path: "trace.span_types", fieldType: "[]string", label: "span types (a custom type is \"custom\")" },
  { path: "trace.max_score", fieldType: "f64", label: "highest score of any name" },
  { path: "trace.min_score", fieldType: "f64", label: "lowest score of any name" },
  { path: "trace.trace_id", fieldType: "string", label: "trace id" },
];

/** The trace value a path names, if it names one. */
export function traceField(path: string): TraceField | undefined {
  return TRACE_FIELDS.find((field) => field.path === path);
}

/** The operators that can match a path of this type. */
export function opsFor(fieldType: string): CustomOp[] {
  if (fieldType.startsWith("[]")) return ["contains", "exists"];
  if (fieldType === "i64" || fieldType === "f64") return ["eq", "ne", "lt", "gt", "exists"];
  if (fieldType === "bool") return ["eq", "ne", "exists"];
  return ["eq", "ne", "contains", "lt", "gt", "exists"];
}


/** How the operators are written for people. */
export const OP_SYMBOLS: Record<CustomOp, string> = { eq: "=", ne: "!=", lt: "<", gt: ">", contains: "contains", exists: "exists" };
