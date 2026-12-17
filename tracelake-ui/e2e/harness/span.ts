// The JSON shape of a span, as POST /v1/spans accepts it and the trace
// endpoints return it (tracelake-core/src/span.rs).

export type SpanType = "llm" | "tool" | "retriever" | "agent" | "chain" | "eval" | "system" | { custom: string };
export type SpanStatus = "ok" | "error" | "timeout";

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
  /** Left out by the server when null. */
  attributes?: Record<string, unknown>;
  input: unknown;
  output: unknown;
  tokens: TokenUsage | null;
  cost_usd: number | null;
  model: string | null;
  provider: string | null;
  error: string | null;
  /** Left out by the server when empty. */
  tags?: string[];
  /** Left out by the server when empty. */
  scores?: EvalScore[];
}

export interface Trace {
  tenant_id: string;
  namespace: string;
  trace_id: string;
  spans: Span[];
}

/** One trace of POST /v1/traces/search (docs/api.md): values derived from all of its spans. */
export interface TraceRow {
  trace_id: string;
  start_time: string;
  end_time: string | null;
  duration_ms: number | null;
  /** The worst status over every span of the trace: error, else timeout, else ok. */
  status: SpanStatus;
  span_count: number;
  error_count: number;
  tokens: number | null;
  cost_usd: number | null;
  models: string[];
  tags: string[];
  span_types: string[];
  scores: { name: string; min: number; max: number; count: number }[];
  first_error: { span_id: string; name: string; message: string | null } | null;
  root: {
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
  };
}

/** One page of POST /v1/traces/search. */
export interface SearchPage {
  traces: TraceRow[];
  next_cursor: string | null;
  total: number;
  total_capped: boolean;
}
