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
  getOpenApi,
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
  AggregateRecordsErrors,
  AggregateRecordsResponses,
  AggregateRequest,
  AggregateSpansErrors,
  AggregateSpansResponses,
  ApplyRetentionErrors,
  ApplyRetentionResponses,
  CompactErrors,
  CompactResponses,
  DeleteRecordErrors,
  DeleteRecordResponses,
  DeleteTraceErrors,
  DeleteTraceResponses,
  EvalRequest,
  GetHealthErrors,
  GetHealthResponses,
  GetLivenessResponses,
  GetMetricsResponses,
  GetOpenApiResponses,
  GetPathSchemaErrors,
  GetPathSchemaResponses,
  GetRecordErrors,
  GetRecordResponses,
  GetSpanPayloadErrors,
  GetSpanPayloadResponses,
  GetTableSchemaErrors,
  GetTableSchemaResponses,
  GetTraceErrors,
  GetTraceResponses,
  GetWhoAmIErrors,
  GetWhoAmIResponses,
  IngestEvalsErrors,
  IngestEvalsResponses,
  IngestSpansErrors,
  IngestSpansResponses,
  ListNamespacesErrors,
  ListNamespacesResponses,
  ListTablesErrors,
  ListTablesResponses,
  PathSchemaBody,
  PutPathSchemaErrors,
  PutPathSchemaResponses,
  PutRecordsErrors,
  PutRecordsResponses,
  PutTableSchemaErrors,
  PutTableSchemaResponses,
  QueryRecordsErrors,
  QueryRecordsResponses,
  Record,
  RecordQuery,
  RetentionBody,
  SearchRequest,
  SearchTracesErrors,
  SearchTracesResponses,
  Span,
  SpanAggregateRequest,
  TableSchema,
} from './generated/types.gen.js';
import type { RequestResult } from './generated/client/index.js';
import {
  losslessResponseTransformer,
  stringifyLosslessJson,
  withLosslessJsonResponses,
  type LosslessResponses,
} from './lossless.js';

export * from './lossless.js';
export * from './generated/index.js';

type Result<TResponse, TError = unknown> = RequestResult<LosslessResponses<TResponse>, TError>;

export type TraceLakeClientOptions = {
  baseUrl?: string;
  apiToken?: string;
  fetch?: typeof fetch;
  headers?: HeadersInit;
  throwOnError?: boolean;
};

export type TraceLakeApi = {
  client: Client;
  getHealth(): Result<GetHealthResponses, GetHealthErrors>;
  getLiveness(): Result<GetLivenessResponses>;
  getMetrics(): Result<GetMetricsResponses>;
  getOpenApi(): Result<GetOpenApiResponses>;
  getWhoAmI(): Result<GetWhoAmIResponses, GetWhoAmIErrors>;
  ingestSpans(spans: Span[]): Result<IngestSpansResponses, IngestSpansErrors>;
  ingestOtlp(payload: BodyInit, contentType: string, extraHeaders?: HeadersInit): Promise<Response>;
  searchTraces(request: SearchRequest): Result<SearchTracesResponses, SearchTracesErrors>;
  aggregateSpans(request: SpanAggregateRequest): Result<AggregateSpansResponses, AggregateSpansErrors>;
  getTrace(tenantId: string, namespace: string, traceId: string): Result<GetTraceResponses, GetTraceErrors>;
  deleteTrace(tenantId: string, namespace: string, traceId: string): Result<DeleteTraceResponses, DeleteTraceErrors>;
  getSpanPayload(tenantId: string, namespace: string, traceId: string, spanId: string): Result<GetSpanPayloadResponses, GetSpanPayloadErrors>;
  applyRetention(body: RetentionBody): Result<ApplyRetentionResponses, ApplyRetentionErrors>;
  compact(): Result<CompactResponses, CompactErrors>;
  listNamespaces(tenantId?: string): Result<ListNamespacesResponses, ListNamespacesErrors>;
  getPathSchema(tenantId: string, namespace: string): Result<GetPathSchemaResponses, GetPathSchemaErrors>;
  putPathSchema(tenantId: string, namespace: string, body: PathSchemaBody): Result<PutPathSchemaResponses, PutPathSchemaErrors>;
  listTables(tenantId: string, namespace: string): Result<ListTablesResponses, ListTablesErrors>;
  getTableSchema(tenantId: string, namespace: string, table: string): Result<GetTableSchemaResponses, GetTableSchemaErrors>;
  putTableSchema(tenantId: string, namespace: string, table: string, schema: TableSchema): Result<PutTableSchemaResponses, PutTableSchemaErrors>;
  putRecords(tenantId: string, namespace: string, table: string, records: Record[]): Result<PutRecordsResponses, PutRecordsErrors>;
  getRecord(tenantId: string, namespace: string, table: string, recordId: string): Result<GetRecordResponses, GetRecordErrors>;
  deleteRecord(tenantId: string, namespace: string, table: string, recordId: string): Result<DeleteRecordResponses, DeleteRecordErrors>;
  queryRecords(tenantId: string, namespace: string, table: string, query: RecordQuery): Result<QueryRecordsResponses, QueryRecordsErrors>;
  aggregateRecords(tenantId: string, namespace: string, table: string, request: AggregateRequest): Result<AggregateRecordsResponses, AggregateRecordsErrors>;
  ingestEvals(body: EvalRequest): Result<IngestEvalsResponses, IngestEvalsErrors>;
};

export function createTraceLakeClient(options: TraceLakeClientOptions = {}): TraceLakeApi {
  const baseUrl = (options.baseUrl ?? 'http://127.0.0.1:8080').replace(/\/+$/, '');
  const config: Config = createConfig({
    baseUrl,
    auth: options.apiToken,
    fetch: withLosslessJsonResponses(options.fetch ?? globalThis.fetch),
    headers: options.headers,
    throwOnError: options.throwOnError,
    bodySerializer: stringifyLosslessJson,
    responseTransformer: losslessResponseTransformer,
  });
  const client = createClient(config);

  return {
    client,
    getHealth: () => getHealth({ client }),
    getLiveness: () => getLiveness({ client }),
    getMetrics: () => getMetrics({ client }),
    getOpenApi: () => getOpenApi({ client }),
    getWhoAmI: () => getWhoAmI({ client }),
    ingestSpans: (spans) => ingestSpans({ client, body: { spans } }),
    ingestOtlp: async (payload, contentType, extraHeaders = {}) => {
      const headers = new Headers(options.headers);
      new Headers(extraHeaders).forEach((value, name) => headers.set(name, value));
      headers.set('content-type', contentType);
      if (options.apiToken) {
        headers.set('authorization', `Bearer ${options.apiToken}`);
      }
      return (options.fetch ?? globalThis.fetch)(`${baseUrl}/otlp/v1/traces`, {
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
