// Shapes of the TraceLake HTTP API (docs/api.md).

export type SpanStatus = "ok" | "error" | "timeout";

export type SpanType =
  | "llm"
  | "tool"
  | "retriever"
  | "agent"
  | "chain"
  | "eval"
  | "system"
  | { custom: string };

export interface TokenUsage {
  prompt: number;
  completion: number;
  total: number;
}

export interface EvalScore {
  name: string;
  value: number;
}

export interface Span {
  tenant_id: string;
  namespace: string;
  trace_id: string;
  span_id: string;
  parent_span_id: string | null;
  span_type: SpanType;
  name: string;
  start_time: string;
  end_time: string | null;
  status: SpanStatus;
  attributes?: unknown;
  input: unknown;
  output: unknown;
  tokens: TokenUsage | null;
  cost_usd: number | null;
  model: string | null;
  provider: string | null;
  error: string | null;
  tags?: string[];
  scores?: EvalScore[];
}

export interface Trace {
  tenant_id: string;
  namespace: string;
  trace_id: string;
  spans: Span[];
}

/** Score statistics of one score name over a trace's spans. */
export interface ScoreStat {
  name: string;
  min: number;
  max: number;
  count: number;
}

/** The earliest span that failed or carries an error text. */
export interface FirstError {
  span_id: string;
  name: string;
  message: string | null;
}

/** The root span of a search result, with the first 512 bytes of its input and output. */
export interface RootSummary {
  span_id: string;
  name: string;
  span_type: string;
  status: SpanStatus;
  start_time: string;
  end_time: string | null;
  duration_ms: number | null;
  input_preview: string | null;
  input_truncated: boolean;
  output_preview: string | null;
  output_truncated: boolean;
}

/** One trace of POST /v1/traces/search: values derived from all of its spans. */
export interface TraceRow {
  trace_id: string;
  start_time: string;
  end_time: string | null;
  duration_ms: number | null;
  /** The worst status among the trace's spans. */
  status: SpanStatus;
  span_count: number;
  error_count: number;
  tokens: number | null;
  cost_usd: number | null;
  models: string[];
  tags: string[];
  span_types: string[];
  scores: ScoreStat[];
  first_error: FirstError | null;
  root: RootSummary;
}

/** One page of POST /v1/traces/search. */
export interface SearchPage {
  traces: TraceRow[];
  /** Null when this page ends the results. */
  next_cursor: string | null;
  /** Matching traces, capped at 10,000 (then total_capped is true). */
  total: number;
  total_capped: boolean;
  segments_total?: number;
  segments_pruned?: number;
  segments_examined?: number;
  hot_traces?: number;
}

/** One attribute path of a namespace's inferred schema. */
export interface SchemaPath {
  path: string;
  /** "bool", "i64", "f64", "timestamp", "string", "json", or an array such as "[]string". */
  field_type: string;
}

/** GET /v1/namespaces/{tenant}/{namespace}/schema, the parts the viewer uses. */
export interface NamespaceSchema {
  paths: Record<string, SchemaPath>;
  models: string[];
  tags: string[];
  span_types: string[];
  score_names: string[];
}

export interface NamespaceEntry {
  tenant_id: string;
  namespace: string;
  /** Missing on servers older than the span-count change. */
  span_count?: number | null;
  last_write_time?: string | null;
}

export interface NamespaceList {
  namespaces: NamespaceEntry[];
}

/** Several values of one filter, OR-ed; a single value is kept as a plain string so links stay readable. */
export type OneOrMany<T extends string> = T | T[];

/** Where a score filter looks: some span's score, or the trace's value (the max over its spans). */
export type ScoreScope = "span" | "trace";

export interface ScoreFilter {
  name: string;
  scope: ScoreScope;
  min?: number;
  max?: number;
}

/** The operators of the custom filter, as the server names them. */
export type CustomOp = "eq" | "ne" | "lt" | "gt" | "contains" | "exists";
/** Which spans the custom filter looks at: any, all, the root, or the whole trace (the root's attributes as trace.attributes.*). */
export type CustomScope = "any" | "all" | "root" | "trace";
export type CustomValue = string | number | boolean;

/** A predicate on one attribute path (always an "attributes.*" path here). */
export interface CustomFilter {
  path: string;
  op: CustomOp;
  scope: CustomScope;
  /** Absent for "exists". Typed from the schema: number, boolean or string. */
  value?: CustomValue;
}

/**
 * The filters of the search page, as they appear in the URL. Ranges are
 * "min..max" with either side optional: "100..", "..2.5", "0.1..0.5".
 */
export interface SearchFilters {
  q?: string;
  status?: OneOrMany<SpanStatus>;
  model?: OneOrMany<string>;
  /** Span types: "llm", "tool", ..., or "custom:<name>". */
  type?: OneOrMany<string>;
  tag?: OneOrMany<string>;
  /** Root span name prefixes. */
  root?: OneOrMany<string>;
  /** ISO 8601 instants, on the trace's start time. */
  from?: string;
  to?: string;
  /** Span latency in ms: some span's duration. */
  slat?: string;
  /** Trace latency (duration) in ms. */
  tlat?: string;
  /** Span cost in USD: some span's cost. */
  scost?: string;
  /** Trace cost in USD: the sum over its spans. */
  tcost?: string;
  score?: ScoreFilter[];
  where?: CustomFilter[];
}

/** What the results can be sorted by; "date" is the trace's start time. */
export type SortBy = "date" | "duration" | "cost" | "tokens" | "errors" | "score";
export type SortOrder = "asc" | "desc";

/** The sort, as it appears in the URL: absent parts are the default (date, newest first). */
export interface SearchSort {
  sort?: Exclude<SortBy, "date">;
  order?: "asc";
  /** The score name for sort=score; without it, a trace's highest score of any name. */
  sname?: string;
}

// Debugging (trace page):

/** GET /v1/whoami: what the token in use may do. */
export interface Whoami {
  /** "none": the server has no tokens configured; "admin": the admin token; "tenant": a token for one tenant. */
  auth: "none" | "admin" | "tenant";
  /** The tenant of a tenant token, else null. */
  tenant_id: string | null;
  /** False for a read-only token. */
  can_write: boolean;
}

/** DELETE /v1/traces/{tenant}/{namespace}/{trace_id}. */
export interface DeletedTrace {
  deleted_spans: number;
}

export type TableFieldType = "string" | "i64" | "f64" | "bool" | "json" | "timestamp" | string;

export interface TableField {
  name: string;
  field_type: TableFieldType;
  required: boolean;
  default?: unknown;
}

/** GET /v1/tables/{tenant}/{namespace}/{table}/schema. */
export interface TableSchema {
  version: number;
  table: string;
  primary_key: string;
  fields: TableField[];
}

/** GET /v1/tables/{tenant}/{namespace}. */
export interface TableList {
  tables: string[];
}

export type TableRecord = Record<string, unknown>;

/** POST /v1/tables/{tenant}/{namespace}/{table}/query. */
export interface RecordList {
  records: TableRecord[];
  scanned_segments: number;
  pruned_segments: number;
}
