import {
  createClient,
  createConfig,
  type Client,
  type Config,
} from './generated/client/index.js';
import {
  aggregateRecords,
  aggregateSpans,
  applyRetention,
  compact,
  deleteRecord,
  deleteTrace,
  getHealth,
  getLiveness,
  getMetrics,
  getPathSchema,
  getRecord,
  getSpanPayload,
  getTableSchema,
  getTrace,
  getWhoAmI,
  ingestEvals,
  ingestSpans,
  listNamespaces,
  listTables,
  putPathSchema,
  putRecords,
  putTableSchema,
  queryRecords,
  searchTraces,
} from './generated/sdk.gen.js';
import type {
  AggregateRequest,
  AggregateResult,
  DeleteRecordResult,
  DeleteTraceResult,
  ErrorBody,
  EvalRequest,
  EvalResponse,
  Health,
  NamespaceList,
  NamespaceSchema,
  PathSchemaBody,
  Record,
  RecordList,
  RecordQuery,
  RecordsBody,
  RetentionBody,
  RetentionResult,
  SearchRequest,
  SearchResponse,
  Span,
  SpanAggregateRequest,
  SpanPayload,
  TableList,
  TableSchema,
  TableSchemaResponse,
  Trace,
  WhoAmI,
  Written,
} from './generated/types.gen.js';
import type { RequestResult } from './generated/client/index.js';

export * from './generated/index.js';

export type TraceLakeClientOptions = {
  baseUrl?: string;
  apiToken?: string;
  fetch?: typeof fetch;
  headers?: HeadersInit;
  throwOnError?: boolean;
};

export type TraceLakeApi = {
  client: Client;
  getHealth(): RequestResult<{ 200: Health; 503: Health }, unknown>;
  getLiveness(): RequestResult<{ 200: Health }, unknown>;
  getMetrics(): RequestResult<{ 200: string }, unknown>;
  getWhoAmI(): RequestResult<{ 200: WhoAmI; 401: ErrorBody }, unknown>;
  ingestSpans(spans: Span[]): RequestResult<{ 200: Written }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody; 429: ErrorBody; 500: ErrorBody }>;
  ingestOtlp(payload: BodyInit, contentType: string, extraHeaders?: { [key: string]: string }): Promise<Response>;
  searchTraces(request: SearchRequest): RequestResult<{ 200: SearchResponse }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody; 429: ErrorBody; 500: ErrorBody }>;
  aggregateSpans(request: SpanAggregateRequest): RequestResult<{ 200: AggregateResult }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody; 429: ErrorBody; 500: ErrorBody }>;
  getTrace(tenantId: string, namespace: string, traceId: string): RequestResult<{ 200: Trace }, { 404: ErrorBody }>;
  deleteTrace(tenantId: string, namespace: string, traceId: string): RequestResult<{ 200: DeleteTraceResult }, { 401: ErrorBody; 403: ErrorBody }>;
  getSpanPayload(tenantId: string, namespace: string, traceId: string, spanId: string): RequestResult<{ 200: SpanPayload }, { 404: ErrorBody }>;
  applyRetention(body: RetentionBody): RequestResult<{ 200: RetentionResult }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
  compact(): RequestResult<{ 200: { segments: string[]; record_segments: string[] } }, { 401: ErrorBody; 403: ErrorBody; 500: ErrorBody; 503: ErrorBody }>;
  listNamespaces(tenantId?: string): RequestResult<{ 200: NamespaceList }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
  getPathSchema(tenantId: string, namespace: string): RequestResult<{ 200: NamespaceSchema }, { 404: ErrorBody }>;
  putPathSchema(tenantId: string, namespace: string, body: PathSchemaBody): RequestResult<{ 200: NamespaceSchema }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
  listTables(tenantId: string, namespace: string): RequestResult<{ 200: TableList }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
  getTableSchema(tenantId: string, namespace: string, table: string): RequestResult<{ 200: TableSchema }, { 404: ErrorBody }>;
  putTableSchema(tenantId: string, namespace: string, table: string, schema: TableSchema): RequestResult<{ 200: TableSchemaResponse }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody; 409: ErrorBody }>;
  putRecords(tenantId: string, namespace: string, table: string, records: Record[]): RequestResult<{ 200: Written }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
  getRecord(tenantId: string, namespace: string, table: string, recordId: string): RequestResult<{ 200: Record }, { 404: ErrorBody }>;
  deleteRecord(tenantId: string, namespace: string, table: string, recordId: string): RequestResult<{ 200: DeleteRecordResult }, { 401: ErrorBody; 403: ErrorBody }>;
  queryRecords(tenantId: string, namespace: string, table: string, query: RecordQuery): RequestResult<{ 200: RecordList }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
  aggregateRecords(tenantId: string, namespace: string, table: string, request: AggregateRequest): RequestResult<{ 200: AggregateResult }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
  ingestEvals(body: EvalRequest): RequestResult<{ 200: EvalResponse }, { 400: ErrorBody; 401: ErrorBody; 403: ErrorBody }>;
};

export function createTraceLakeClient(options: TraceLakeClientOptions = {}): TraceLakeApi {
  const config: Config = createConfig({
    baseUrl: options.baseUrl ?? 'http://127.0.0.1:8080',
    auth: options.apiToken,
    fetch: options.fetch,
    headers: options.headers,
    throwOnError: options.throwOnError,
  });
  const client = createClient(config);

  return {
    client,
    getHealth: () => getHealth({ client }),
    getLiveness: () => getLiveness({ client }),
    getMetrics: () => getMetrics({ client }),
    getWhoAmI: () => getWhoAmI({ client }),
    ingestSpans: (spans) => ingestSpans({ client, body: { spans } }),
    ingestOtlp: async (payload, contentType, extraHeaders = {}) => {
      const headers = new Headers(extraHeaders);
      headers.set('content-type', contentType);
      if (options.apiToken) {
        headers.set('authorization', `Bearer ${options.apiToken}`);
      }
      return (options.fetch ?? globalThis.fetch)(`${config.baseUrl}/otlp/v1/traces`, {
        method: 'POST',
        headers,
        body: payload,
      });
    },
    searchTraces: (request) => searchTraces({ client, body: request }),
    aggregateSpans: (request) => aggregateSpans({ client, body: request }),
    getTrace: (tenant_id, namespace, trace_id) =>
      getTrace({ client, path: { tenant_id, namespace, trace_id } }),
    deleteTrace: (tenant_id, namespace, trace_id) =>
      deleteTrace({ client, path: { tenant_id, namespace, trace_id } }),
    getSpanPayload: (tenant_id, namespace, trace_id, span_id) =>
      getSpanPayload({ client, path: { tenant_id, namespace, trace_id, span_id } }),
    applyRetention: (body) => applyRetention({ client, body }),
    compact: () => compact({ client }),
    listNamespaces: (tenant_id) =>
      listNamespaces({ client, query: tenant_id ? { tenant_id } : undefined }),
    getPathSchema: (tenant_id, namespace) =>
      getPathSchema({ client, path: { tenant_id, namespace } }),
    putPathSchema: (tenant_id, namespace, body) =>
      putPathSchema({ client, path: { tenant_id, namespace }, body }),
    listTables: (tenant_id, namespace) => listTables({ client, path: { tenant_id, namespace } }),
    getTableSchema: (tenant_id, namespace, table) =>
      getTableSchema({ client, path: { tenant_id, namespace, table } }),
    putTableSchema: (tenant_id, namespace, table, body) =>
      putTableSchema({ client, path: { tenant_id, namespace, table }, body }),
    putRecords: (tenant_id, namespace, table, records) =>
      putRecords({ client, path: { tenant_id, namespace, table }, body: { records } }),
    getRecord: (tenant_id, namespace, table, record_id) =>
      getRecord({ client, path: { tenant_id, namespace, table, record_id } }),
    deleteRecord: (tenant_id, namespace, table, record_id) =>
      deleteRecord({ client, path: { tenant_id, namespace, table, record_id } }),
    queryRecords: (tenant_id, namespace, table, body) =>
      queryRecords({ client, path: { tenant_id, namespace, table }, body }),
    aggregateRecords: (tenant_id, namespace, table, body) =>
      aggregateRecords({ client, path: { tenant_id, namespace, table }, body }),
    ingestEvals: (body) => ingestEvals({ client, body }),
  };
}
