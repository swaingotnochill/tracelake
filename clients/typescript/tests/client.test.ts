import { describe, expect, it, vi } from 'vitest';
import { createTraceLakeClient } from '../src/index.js';

function response(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

describe('TraceLake TypeScript client', () => {
  it('sends bearer auth, JSON bodies, and decoded paths', async () => {
    const fetch = vi.fn<typeof globalThis.fetch>(async () => response({ written: 1 }));
    const api = createTraceLakeClient({
      baseUrl: 'https://traces.example.com/',
      apiToken: 'secret',
      fetch,
    });

    const result = await api.ingestSpans([
      {
        tenant_id: 'acme',
        namespace: 'prod',
        trace_id: 't-1',
        span_id: 's-1',
        parent_span_id: null,
        span_type: 'llm',
        name: 'completion',
        start_time: '2026-10-01T12:00:00Z',
        status: 'ok',
      },
    ]);

    expect(result.data).toEqual({ written: 1 });
    const request = fetch.mock.calls[0]?.[0] as Request;
    expect(request.url).toBe('https://traces.example.com/v1/spans');
    expect(request.headers.get('authorization')).toBe('Bearer secret');
    expect(request.headers.get('content-type')).toBe('application/json');
    expect(await request.json()).toEqual({
      spans: [
        {
          tenant_id: 'acme',
          namespace: 'prod',
          trace_id: 't-1',
          span_id: 's-1',
          parent_span_id: null,
          span_type: 'llm',
          name: 'completion',
          start_time: '2026-10-01T12:00:00Z',
          status: 'ok',
        },
      ],
    });
  });

  it('encodes path identifiers and returns API errors without throwing by default', async () => {
    const fetch = vi.fn<typeof globalThis.fetch>(async () =>
      response({ error: 'trace missing' }, 404),
    );
    const api = createTraceLakeClient({ fetch, apiToken: 'token' });
    const result = await api.getTrace('tenant a', 'ns/1', 'trace 1');
    expect(result.error).toEqual({ error: 'trace missing' });
    const request = fetch.mock.calls[0]?.[0] as Request;
    expect(request.url).toBe(
      'http://127.0.0.1:8080/v1/traces/tenant%20a/ns%2F1/trace%201',
    );
  });

  it('covers search, records, evals, and pagination-friendly shapes', async () => {
    const fetch = vi.fn<typeof globalThis.fetch>(async (input) => {
      const request = input as Request;
      if (request.url.endsWith('/v1/traces/search')) {
        return response({
          traces: [],
          next_cursor: null,
          total: 0,
          total_capped: false,
          segments_total: 0,
          segments_pruned: 0,
          segments_examined: 0,
          hot_traces: 0,
        });
      }
      if (request.url.endsWith('/records')) {
        return response({ written: 1 });
      }
      if (request.url.endsWith('/query')) {
        return response({ records: [{ id: 'r-1' }], scanned_segments: 1, pruned_segments: 0 });
      }
      if (request.url.endsWith('/v1/evals')) {
        return response({ written: 2, table: 'inspect_ai_samples' });
      }
      return response({});
    });
    const api = createTraceLakeClient({ fetch });

    const search = await api.searchTraces({
      tenant_id: 'acme',
      namespace: 'prod',
      status: ['error'],
      limit: 10,
    });
    expect(search.data?.total).toBe(0);

    const records = await api.putRecords('acme', 'prod', 'notes', [{ id: 'r-1' }]);
    expect(records.data).toEqual({ written: 1 });

    const query = await api.queryRecords('acme', 'prod', 'notes', {
      projection: ['id'],
      limit: 10,
    });
    expect(query.data?.records).toEqual([{ id: 'r-1' }]);

    const evalResult = await api.ingestEvals({
      tenant_id: 'acme',
      namespace: 'evals',
      log: { eval: {}, samples: [] },
    });
    expect(evalResult.data?.written).toBe(2);
  });

  it('uses a custom fetch for OTLP bytes', async () => {
    const fetch = vi.fn<typeof globalThis.fetch>(async () => response({ partialSuccess: {} }));
    const api = createTraceLakeClient({ fetch, apiToken: 'token' });
    const payload = new Uint8Array([1, 2, 3]);
    await api.ingestOtlp(payload, 'application/x-protobuf');
    const [url, init] = fetch.mock.calls[0] as [string, RequestInit];
    expect(url).toBe('http://127.0.0.1:8080/otlp/v1/traces');
    expect(init.method).toBe('POST');
    expect((init.headers as Headers).get('authorization')).toBe('Bearer token');
    expect((init.headers as Headers).get('content-type')).toBe('application/x-protobuf');
  });
});
