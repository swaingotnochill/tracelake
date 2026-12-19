// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, REQUEST_TIMEOUT_MS, getToken, request, setToken } from "./client";
import { isNamespaceList, isNamespaceSchema, isRecord, isRecordList, isSearchPage, isTableList, isTableSchema, isTrace } from "./shapes";

/** Accepts any JSON, for the tests that are not about the answer's shape. */
const anything = { accept: (_body: unknown): _body is unknown => true };

function answer(status: number, body: string, contentType = "application/json"): Response {
  return new Response(body, { status, headers: { "content-type": contentType } });
}

async function failure(promise: Promise<unknown>): Promise<ApiError> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof ApiError) return error;
    throw error;
  }
  throw new Error("the request did not fail");
}

beforeEach(() => setToken(null));
afterEach(() => vi.unstubAllGlobals());

describe("request", () => {
  it.each([
    [400, "bad_request"],
    [401, "unauthorized"],
    [403, "forbidden"],
    [404, "not_found"],
    [409, "bad_request"],
    [429, "rate_limited"],
    [500, "server"],
    [502, "server"],
    [503, "server"],
    [504, "timeout"],
  ])("turns HTTP %i into the kind %s", async (status, kind) => {
    vi.stubGlobal("fetch", vi.fn(async () => answer(status, JSON.stringify({ error: "the server's words" }))));
    const error = await failure(request("/v1/namespaces", anything));
    expect(error.kind).toBe(kind);
    expect(error.status).toBe(status);
    expect(error.detail).toBe("the server's words");
  });

  it("reports a server that cannot be reached as offline", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Promise.reject(new TypeError("Failed to fetch"))));
    const error = await failure(request("/v1/namespaces", anything));
    expect(error.kind).toBe("offline");
    expect(error.status).toBeNull();
  });

  it("reports a 200 that is not JSON as invalid", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => answer(200, "<html>gateway</html>", "text/html")));
    expect((await failure(request("/v1/namespaces", anything))).kind).toBe("invalid");
  });

  it("keeps the start of an error body that is not JSON", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => answer(502, `Bad gateway ${"x".repeat(1000)}`, "text/plain")));
    const error = await failure(request("/v1/namespaces", anything));
    expect(error.detail?.startsWith("Bad gateway")).toBe(true);
    expect(error.detail?.length).toBe(300);
  });

  it("lets an aborted request through as an abort, not as a failure to show", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Promise.reject(new DOMException("aborted", "AbortError"))));
    await expect(request("/v1/namespaces", anything)).rejects.toMatchObject({ name: "AbortError" });
  });

  it("sends the saved token as a bearer header, and nothing when there is none", async () => {
    const fetchMock = vi.fn(async (_path: string, _init?: RequestInit) => answer(200, "{}"));
    vi.stubGlobal("fetch", fetchMock);
    await request("/v1/namespaces", anything);
    setToken("s3cret");
    expect(getToken()).toBe("s3cret");
    await request("/v1/traces/search", { method: "POST", body: { limit: 1 }, ...anything });
    const headersOf = (call: number) => (fetchMock.mock.calls[call]?.[1]?.headers ?? {}) as Record<string, string>;
    expect(headersOf(0).authorization).toBeUndefined();
    expect(headersOf(1).authorization).toBe("Bearer s3cret");
    expect(fetchMock.mock.calls[1]?.[0]).toBe("/v1/traces/search");
    expect(fetchMock.mock.calls[1]?.[1]?.body).toBe('{"limit":1}');
  });

  it("reports JSON of the wrong shape as invalid", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => answer(200, "{}")));
    const error = await failure(request("/v1/traces/search", { method: "POST", body: {}, accept: isSearchPage }));
    expect(error.kind).toBe("invalid");
    expect(error.detail).toContain("not in the form");
  });

  it("gives up when the server takes the request and never answers", async () => {
    vi.useFakeTimers();
    try {
      vi.stubGlobal(
        "fetch",
        vi.fn(
          (_path: string, init?: RequestInit) =>
            new Promise<Response>((_resolve, reject) => {
              init?.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")));
            }),
        ),
      );
      const pending = failure(request("/v1/namespaces", anything));
      await vi.advanceTimersByTimeAsync(REQUEST_TIMEOUT_MS + 1);
      const error = await pending;
      expect(error.kind).toBe("no_answer");
    } finally {
      vi.useRealTimers();
    }
  });

  it("still treats the caller's own abort as an abort while a request is waiting", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(
        (_path: string, init?: RequestInit) =>
          new Promise<Response>((_resolve, reject) => {
            init?.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")));
          }),
      ),
    );
    const controller = new AbortController();
    const pending = request("/v1/namespaces", { ...anything, signal: controller.signal });
    controller.abort();
    await expect(pending).rejects.toMatchObject({ name: "AbortError" });
  });
});

describe("answer shapes", () => {
  const row = {
    trace_id: "t",
    start_time: "2026-11-01T00:00:00Z",
    end_time: "2026-11-01T00:00:01Z",
    duration_ms: 1000,
    status: "error",
    span_count: 3,
    error_count: 1,
    tokens: 120,
    cost_usd: 0.002,
    models: ["gpt-4o"],
    tags: ["support"],
    span_types: ["agent", "llm"],
    scores: [{ name: "helpfulness", min: 0.5, max: 0.9, count: 2 }],
    first_error: { span_id: "s2", name: "tool", message: "boom" },
    root: { span_id: "s1", name: "agent", span_type: "agent", status: "ok", start_time: "2026-11-01T00:00:00Z", end_time: "2026-11-01T00:00:01Z", duration_ms: 1000, input_preview: "hi", input_truncated: false, output_preview: "x".repeat(512), output_truncated: true },
  };
  const searchPage = { traces: [row], next_cursor: "c1", total: 10000, total_capped: true, segments_total: 3, segments_pruned: 1, segments_examined: 2, hot_traces: 0 };
  const span = { span_id: "s", name: "n", start_time: "2026-11-01T00:00:00Z", end_time: null, status: "ok", parent_span_id: null, span_type: "llm", tokens: null, cost_usd: null, model: null, error: null };

  it("accepts what the server sends", () => {
    expect(isNamespaceList({ namespaces: [{ tenant_id: "acme", namespace: "prod", span_count: 3, last_write_time: null }] })).toBe(true);
    expect(isNamespaceList({ namespaces: [{ tenant_id: "acme", namespace: "prod" }] })).toBe(true);
    expect(isSearchPage({ traces: [], next_cursor: null, total: 0, total_capped: false })).toBe(true);
    expect(isSearchPage(searchPage)).toBe(true);
    expect(isSearchPage({ ...searchPage, traces: [{ ...row, root: { ...row.root, input_preview: null, output_preview: null, duration_ms: null, end_time: null }, first_error: null, tokens: null, cost_usd: null, duration_ms: null }] })).toBe(true);
    expect(isNamespaceSchema({ paths: { "attributes.user_id": { path: "attributes.user_id", field_type: "string" } }, models: ["m"], tags: [], span_types: ["llm"], score_names: [] })).toBe(true);
    expect(isNamespaceSchema({ paths: {}, models: [], tags: [], span_types: [], score_names: [] })).toBe(true);
    expect(isTrace({ tenant_id: "acme", namespace: "prod", trace_id: "t", spans: [span, { ...span, span_type: { custom: "x" }, tokens: { prompt: 1, completion: 2, total: 3 }, cost_usd: 0.1, tags: ["a"], scores: [] }] })).toBe(true);
    expect(isTrace({ spans: [] })).toBe(true);
    expect(isTableList({ tables: ["inspect_ai_samples"] })).toBe(true);
    expect(isTableList({ tables: [1] })).toBe(false);
    expect(isTableSchema({ version: 1, table: "inspect_ai_samples", primary_key: "sample_id", fields: [{ name: "sample_id", field_type: "string", required: false }] })).toBe(true);
    expect(isTableSchema({ version: 1, table: "inspect_ai_samples", primary_key: "sample_id", fields: [{ name: "sample_id" }] })).toBe(false);
    expect(isRecordList({ records: [{ sample_id: "e:1@1" }], scanned_segments: 1, pruned_segments: 0 })).toBe(true);
    expect(isRecordList({ records: [], scanned_segments: 1 })).toBe(false);
    expect(isRecord({ sample_id: "e:1@1" })).toBe(true);
    expect(isRecord([])).toBe(false);
  });

  it("refuses anything a page would trip over", () => {
    for (const body of [null, 42, "text", [], {}, { namespaces: 7 }, { namespaces: [{ tenant_id: "acme" }] }]) expect(isNamespaceList(body)).toBe(false);
    const withRow = (change: Record<string, unknown>) => ({ ...searchPage, traces: [{ ...row, ...change }] });
    for (const body of [null, {}, [], { traces: [] }, { ...searchPage, total: "1" }, { ...searchPage, total_capped: undefined }, { ...searchPage, next_cursor: 5 }, withRow({ trace_id: 1 }), withRow({ span_count: "2" }), withRow({ models: "m" }), withRow({ root: null }), withRow({ root: { ...row.root, name: 3 } }), withRow({ scores: [{ name: "x" }] }), withRow({ first_error: { name: "x", message: 3 } })])
      expect(isSearchPage(body)).toBe(false);
    for (const body of [null, {}, { paths: {} }, { paths: { a: 1 }, models: [], tags: [], span_types: [], score_names: [] }, { paths: {}, models: [1], tags: [], span_types: [], score_names: [] }])
      expect(isNamespaceSchema(body)).toBe(false);
    for (const body of [null, [], {}, { spans: 42 }, { spans: [null] }, { spans: [{ ...span, name: 5 }] }, { spans: [{ ...span, start_time: null }] }, { spans: [{ ...span, tokens: 7 }] }, { spans: [{ ...span, tokens: { total: 3 } }] }, { spans: [{ ...span, tags: "a" }] }, { spans: [{ ...span, tags: [1] }] }, { spans: [{ ...span, scores: [{ name: "x" }] }] }])
      expect(isTrace(body)).toBe(false);
  });
});
