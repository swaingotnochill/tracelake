// Proves the harness itself: servers, corpora, state.json and the fixtures.
// Nothing here depends on the viewer's own screens.
import fs from "node:fs";
import path from "node:path";
import type { APIRequestContext } from "@playwright/test";
import { expect, failApi, holdApi, restoreApi, test, type E2EState } from "./fixtures";
import { screenshotsDir } from "./harness/paths";
import { expectedSearch } from "./harness/expected";
import type { SearchBody } from "./harness/oracle";
import type { SearchPage, Trace, TraceRow } from "./harness/span";

interface NamespaceList {
  namespaces: { tenant_id: string; namespace: string }[];
}

function names(list: NamespaceList): string[] {
  return list.namespaces.map((entry) => `${entry.tenant_id}/${entry.namespace}`);
}

function tracePath(tenant: string, namespace: string, traceId: string): string {
  const enc = encodeURIComponent;
  return `/v1/traces/${enc(tenant)}/${enc(namespace)}/${enc(traceId)}`;
}

async function fetchTrace(request: APIRequestContext, tenant: string, namespace: string, traceId: string): Promise<Trace> {
  const response = await request.get(tracePath(tenant, namespace, traceId));
  expect(response.status(), `GET ${traceId}`).toBe(200);
  return (await response.json()) as Trace;
}

async function searchPage(request: APIRequestContext, body: Record<string, unknown>, baseUrl = ""): Promise<SearchPage> {
  const response = await request.post(`${baseUrl}/v1/traces/search`, { data: body });
  expect(response.status(), await response.text()).toBe(200);
  return (await response.json()) as SearchPage;
}

/** Every matching trace, page by page through next_cursor, with the total the first page stated. */
async function search(request: APIRequestContext, body: Record<string, unknown>, baseUrl = ""): Promise<{ rows: TraceRow[]; total: number; capped: boolean }> {
  const first = await searchPage(request, { limit: 1000, ...body }, baseUrl);
  const rows = [...first.traces];
  let cursor = first.next_cursor;
  while (cursor !== null) {
    const next = await searchPage(request, { limit: 1000, ...body, cursor }, baseUrl);
    rows.push(...next.traces);
    cursor = next.next_cursor;
  }
  return { rows, total: first.total, capped: first.total_capped };
}

test.describe("servers", () => {
  test("the main server lists the four corpora", async ({ request, state }) => {
    const response = await request.get("/v1/namespaces");
    expect(response.status()).toBe(200);
    // Other specs may add namespaces of their own, so only ours are checked.
    expect(names((await response.json()) as NamespaceList)).toEqual(
      expect.arrayContaining(["acme/edge", "acme/small", "acme/synthetic", "globex/prod"]),
    );
    expect(state.main.baseUrl).toBe(test.info().project.use.baseURL);
  });

  test("the auth server wants a token and scopes the tenant token", async ({ request, state }) => {
    const url = `${state.auth.baseUrl}/v1/namespaces`;
    const bearer = (token: string) => ({ headers: { authorization: `Bearer ${token}` } });

    expect((await request.get(url)).status(), "no token").toBe(401);
    expect((await request.get(url, bearer("wrong-token"))).status(), "wrong token").toBe(401);

    const admin = await request.get(url, bearer(state.auth.adminToken));
    expect(admin.status(), "admin token").toBe(200);
    // debug.spec.ts adds a namespace of its own here (acme/e2e-delete), so only ours are checked.
    expect(names((await admin.json()) as NamespaceList)).toEqual(expect.arrayContaining(["acme/small", "globex/prod"]));
    expect(state.auth.namespaces).toEqual([
      { tenant: "acme", namespace: "small" },
      { tenant: "globex", namespace: "prod" },
    ]);

    const acme = await request.get(url, bearer(state.auth.acmeReadToken));
    expect(acme.status(), "acme read token").toBe(200);
    const acmeNames = names((await acme.json()) as NamespaceList);
    expect(acmeNames).toContain("acme/small");
    expect(acmeNames.filter((name) => !name.startsWith("acme/"))).toEqual([]);

    // What each token may do, as the viewer asks it.
    const whoami = async (token: string) => (await request.get(`${state.auth.baseUrl}/v1/whoami`, bearer(token))).json();
    expect(await whoami(state.auth.adminToken)).toEqual({ auth: "admin", tenant_id: null, can_write: true });
    expect(await whoami(state.auth.acmeReadToken)).toEqual({ auth: "tenant", tenant_id: "acme", can_write: false });
    expect(await whoami(state.auth.acmeWriteToken)).toEqual({ auth: "tenant", tenant_id: "acme", can_write: true });
    expect((await request.get(`${state.auth.baseUrl}/v1/whoami`)).status(), "whoami without a token").toBe(401);

    const other = await request.get(`${url}?tenant_id=globex`, bearer(state.auth.acmeReadToken));
    expect(other.status(), "acme token asking for globex").toBe(403);

    const sample = state.corpora.small.sampleTraceIds.support?.[0] ?? "";
    const trace = await request.get(`${state.auth.baseUrl}${tracePath("acme", "small", sample)}`, bearer(state.auth.acmeReadToken));
    expect(trace.status(), "acme token reading an acme trace").toBe(200);
  });

  test("the viewer is served at /ui", async ({ request, state }) => {
    expect(state.ui.served, `${state.ui.url} must answer with the viewer: the server binary has to serve TRACELAKE_UI_DIR, and ${state.ui.distDir} has to hold a build`).toBe(true);
    const response = await request.get("/ui/");
    expect(response.status()).toBe(200);
    expect(response.headers()["content-type"]).toContain("text/html");
    expect(await response.text()).toContain('<div id="root">');
  });
});

test.describe("generated corpora", () => {
  test("acme/synthetic is the 10k corpus and its traces read back whole", async ({ request, state }) => {
    const corpus = state.corpora.synthetic;
    expect(corpus.traces).toBeGreaterThanOrEqual(10_000);
    expect(corpus.spans).toBeGreaterThan(100_000);
    expect(corpus.twins).toHaveLength(20);

    for (const shape of ["support", "coding", "rag"]) {
      const traceId = corpus.sampleTraceIds[shape]?.[0];
      expect(traceId, `a ${shape} sample`).toBeTruthy();
      const trace = await fetchTrace(request, corpus.tenant, corpus.namespace, traceId ?? "");
      expect(trace.spans.length).toBeGreaterThan(1);
      expect(trace.spans.filter((span) => span.parent_span_id === null)).toHaveLength(1);
    }

    const largest = await fetchTrace(request, corpus.tenant, corpus.namespace, corpus.largestTrace.traceId);
    expect(largest.spans).toHaveLength(corpus.largestTrace.spans);

    const failed = await fetchTrace(request, corpus.tenant, corpus.namespace, state.search.errorTraceId);
    expect(failed.spans.find((span) => span.parent_span_id === null)?.status).toBe("error");
  });

  test("twin groups match the manifest", async ({ request, state }) => {
    const corpus = state.corpora.synthetic;
    const twin = corpus.twins[0];
    if (!twin) throw new Error("no twin group in state.json");
    const [baseline, failing, retry] = await Promise.all(
      [twin.baselineTraceId, twin.failingTraceId, twin.retryTraceId].map((id) => fetchTrace(request, corpus.tenant, corpus.namespace, id)),
    );
    const failingSpan = failing?.spans.find((span) => span.span_id === twin.failingSpanId);
    expect(failingSpan?.status).toBe("error");
    expect(failingSpan?.error).toBe(twin.failingError);
    expect(baseline?.spans.find((span) => span.span_id === twin.failingSpanId)?.status).toBe("ok");
    expect(retry?.spans.find((span) => span.span_id === twin.retrySpanId)?.status).toBe("error");
    expect(retry?.spans.length).toBe((baseline?.spans.length ?? 0) + 1);
  });

  test.describe("search on acme/synthetic agrees with its spans", () => {
    // Each of these pages through every match in the 10k corpus, which can take a while.
    test.setTimeout(180_000);

    const base = (state: E2EState) => ({ tenant_id: state.corpora.synthetic.tenant, namespace: state.corpora.synthetic.namespace });

    /** The server's traces, in its order, are the oracle's; so is the total. */
    async function agrees(request: APIRequestContext, state: E2EState, body: SearchBody): Promise<number> {
      const found = await search(request, { ...base(state), ...body });
      const expected = expectedSearch("synthetic", body);
      expect(found.rows.map((row) => row.trace_id)).toEqual(expected.ids);
      expect({ total: found.total, capped: found.capped }).toEqual({ total: expected.total, capped: expected.capped });
      return expected.traces.length;
    }

    test("no filter: every trace, newest first, 10,000+", async ({ request, state }) => {
      expect(await agrees(request, state, {})).toBe(state.corpora.synthetic.traces);
    });

    test("status", async ({ request, state }) => {
      await agrees(request, state, { status: ["error"] });
      await agrees(request, state, { status: ["timeout"] });
    });

    test("model", async ({ request, state }) => {
      const { name, matchingTraces } = state.search.model;
      expect(await agrees(request, state, { models: [name] })).toBe(matchingTraces);
    });

    test("time range of about a tenth", async ({ request, state }) => {
      const { start, end } = state.search.timeRange;
      const matching = await agrees(request, state, { time_start: start, time_end: end });
      expect(matching / state.corpora.synthetic.traces).toBeGreaterThan(0.08);
      expect(matching / state.corpora.synthetic.traces).toBeLessThan(0.12);
    });

    test("a text term that matches some traces, not all", async ({ request, state }) => {
      const { term, matchingTraces } = state.search.text;
      expect(await agrees(request, state, { text_query: term })).toBe(matchingTraces);
      expect(matchingTraces).toBeGreaterThan(0);
      expect(matchingTraces).toBeLessThan(state.corpora.synthetic.traces);
    });

    test("each trace's derived values", async ({ request, state }) => {
      const found = await searchPage(request, { ...base(state), limit: 300 });
      const expected = new Map(expectedSearch("synthetic", {}).traces.map((trace) => [trace.row.trace_id, trace.row]));
      // Times compare as instants, costs to rounding, previews as the JSON they hold (1.0 and 1 are the same number).
      const instant = (value: string | null) => (value === null ? null : Date.parse(value));
      const payload = (text: string | null) => {
        try {
          return text === null ? null : (JSON.parse(text) as unknown);
        } catch {
          return text;
        }
      };
      const comparable = (row: TraceRow) => ({
        ...row,
        cost_usd: row.cost_usd === null ? null : Math.round(row.cost_usd * 1e9),
        start_time: instant(row.start_time),
        end_time: instant(row.end_time),
        root: { ...row.root, start_time: instant(row.root.start_time), end_time: instant(row.root.end_time), input_preview: payload(row.root.input_preview), output_preview: payload(row.root.output_preview) },
      });
      expect(found.traces).toHaveLength(300);
      for (const row of found.traces) {
        const wanted = expected.get(row.trace_id);
        expect(wanted, row.trace_id).toBeDefined();
        expect(comparable(row), row.trace_id).toEqual(comparable(wanted ?? row));
      }
    });
  });

  test("the smaller corpora are complete", async ({ request, state }) => {
    for (const corpus of [state.corpora.small, state.corpora.prod]) {
      const found = await search(request, { tenant_id: corpus.tenant, namespace: corpus.namespace });
      expect(found.rows, `${corpus.tenant}/${corpus.namespace}`).toHaveLength(corpus.traces);
      expect(found.total).toBe(corpus.traces);
    }
  });
});

test.describe("edge corpus", () => {
  test("big-5000 has exactly 5,000 spans, six levels deep", async ({ request, state }) => {
    const { edge } = state.corpora;
    const trace = await fetchTrace(request, edge.tenant, edge.namespace, edge.big.traceId);
    expect(trace.spans).toHaveLength(5000);
    expect(edge.big.depth).toBe(6);
    const types = new Set(trace.spans.map((span) => span.span_type));
    for (const type of ["llm", "tool", "retriever", "agent", "chain", "eval"]) expect(types, type).toContain(type);
    expect(trace.spans.find((span) => span.span_id === edge.big.errorToolSpanId)?.status).toBe("error");
    expect(trace.spans.find((span) => span.span_id === edge.big.timeoutToolSpanId)?.status).toBe("timeout");
  });

  test("orphans, two roots and unfinished spans are stored as sent", async ({ request, state }) => {
    const { edge } = state.corpora;

    const orphans = await fetchTrace(request, edge.tenant, edge.namespace, edge.orphans.traceId);
    const ids = new Set(orphans.spans.map((span) => span.span_id));
    const dangling = orphans.spans.filter((span) => span.parent_span_id !== null && !ids.has(span.parent_span_id));
    expect(dangling.map((span) => span.span_id).sort()).toEqual(edge.orphans.orphanSpanIds);

    const twoRoots = await fetchTrace(request, edge.tenant, edge.namespace, edge.twoRoots.traceId);
    const roots = twoRoots.spans.filter((span) => span.parent_span_id === null);
    expect(roots.map((span) => span.span_id).sort()).toEqual(edge.twoRoots.rootSpanIds);

    const unfinished = await fetchTrace(request, edge.tenant, edge.namespace, edge.unfinished.traceId);
    const open = unfinished.spans.filter((span) => span.end_time === null);
    expect(open.map((span) => span.span_id).sort()).toEqual(edge.unfinished.openSpanIds);
    expect(unfinished.spans.find((span) => span.span_id === edge.unfinished.customTypeSpanId)?.span_type).toEqual({ custom: "workflow_step" });
  });

  test("the huge payload, the unicode id and the HTML name survive the round trip", async ({ request, state }) => {
    const { edge } = state.corpora;

    const huge = await fetchTrace(request, edge.tenant, edge.namespace, edge.hugePayload.traceId);
    const output = huge.spans.find((span) => span.span_id === edge.hugePayload.spanId)?.output as { text: string };
    expect(output.text).toHaveLength(edge.hugePayload.outputChars);
    expect(output.text.length).toBeGreaterThan(290_000);

    expect(edge.unicode.traceId).toBe("trace ünï cödé 1");
    const unicode = await fetchTrace(request, edge.tenant, edge.namespace, edge.unicode.traceId);
    expect(unicode.trace_id).toBe(edge.unicode.traceId);
    expect(unicode.spans.map((span) => span.name).sort()).toEqual([...edge.unicode.spanNames].sort());

    const html = await fetchTrace(request, edge.tenant, edge.namespace, edge.html.traceId);
    expect(html.spans.find((span) => span.span_id === edge.html.spanId)?.name).toBe("<b>bold</b> & co");

    const listed = await search(request, { tenant_id: edge.tenant, namespace: edge.namespace });
    expect(listed.rows.map((row) => row.trace_id).sort()).toEqual(Object.values(edge.traceIds).sort());
  });
});

test.describe("odd corpus", () => {
  test("the odd server lists exactly the odd namespaces, with their span counts", async ({ request, state }) => {
    const response = await request.get(`${state.odd.baseUrl}/v1/namespaces`);
    expect(response.status()).toBe(200);
    const listed = ((await response.json()) as { namespaces: { tenant_id: string; namespace: string; span_count: number }[] }).namespaces;
    expect(listed.map((entry) => ({ tenant: entry.tenant_id, namespace: entry.namespace, spans: entry.span_count }))).toEqual(
      state.odd.namespaces.map(({ tenant, namespace, spans }) => ({ tenant, namespace, spans })),
    );
    expect(state.odd.namespaces).toHaveLength(50);
    expect(state.odd.many.namespaces).toHaveLength(45);
    expect(state.odd.baseUrl).not.toBe(state.main.baseUrl);
    // The main server is left alone: it has none of this.
    const main = names((await (await request.get("/v1/namespaces")).json()) as NamespaceList);
    expect(main).not.toContain(`${state.odd.main.tenant}/${state.odd.main.namespace}`);
    expect(main.filter((name) => name.startsWith(`${state.odd.many.tenant}/`))).toEqual([]);
  });

  test("every odd trace reads back by its id, with all of its spans", async ({ request, state }) => {
    test.setTimeout(120_000);
    const { odd } = state;
    expect(odd.traceList).toHaveLength(odd.traces);
    let spans = 0;
    for (const trace of odd.traceList) {
      const where = `${trace.tenant} / ${trace.namespace} / ${trace.traceId.slice(0, 40)}`;
      const response = await request.get(`${odd.baseUrl}${tracePath(trace.tenant, trace.namespace, trace.traceId)}`);
      expect(response.status(), where).toBe(200);
      const body = (await response.json()) as Trace;
      expect(body.trace_id, where).toBe(trace.traceId);
      expect(body.tenant_id, where).toBe(trace.tenant);
      expect(body.namespace, where).toBe(trace.namespace);
      expect(body.spans.length, where).toBe(trace.spans);
      spans += body.spans.length;
    }
    expect(spans).toBe(odd.spans);

    // The span ids made of URL syntax come back exactly as they were sent.
    const { urlSyntax } = odd;
    const urlTrace = (await (await request.get(`${odd.baseUrl}${tracePath(urlSyntax.tenant, urlSyntax.namespace, urlSyntax.traceId)}`)).json()) as Trace;
    expect(urlTrace.spans.map((span) => span.span_id).sort()).toEqual([urlSyntax.rootSpanId, ...urlSyntax.spanIds.map((span) => span.id)].sort());
    for (const expected of urlSyntax.spanIds) {
      const span = urlTrace.spans.find((candidate) => candidate.span_id === expected.id);
      expect(span?.parent_span_id, expected.id).toBe(expected.parentId);
      expect(span?.status, expected.id).toBe(expected.status);
      expect(span?.name, expected.id).toBe(expected.name);
    }
  });

  test("a search of acme/odd lists every trace with the status of its worst span", async ({ request, state }) => {
    const { odd } = state;
    const { rows } = await search(request, { tenant_id: odd.main.tenant, namespace: odd.main.namespace }, odd.baseUrl);
    expect(rows.map((row) => row.trace_id).sort()).toEqual([...odd.main.traceIds].sort());

    const expected = odd.traceList.filter((trace) => trace.tenant === odd.main.tenant && trace.namespace === odd.main.namespace);
    for (const trace of expected) {
      const row = rows.find((candidate) => candidate.trace_id === trace.traceId);
      expect(row?.span_count, `span count of ${trace.traceId.slice(0, 40)}`).toBe(trace.spans);
      expect(row?.status, `status of ${trace.traceId.slice(0, 40)}`).toBe(trace.status);
    }
    // The four traces whose status and error text do not go together the usual way.
    expect(odd.statusCases.map((one) => [one.traceId, one.status, one.errorText])).toEqual([
      ["wide-7000", "error", "failure number 0"],
      ["only-timeout", "timeout", null],
      ["status-error-no-text", "error", null],
      ["ok-with-error-text", "ok", "warning only"],
    ]);
    for (const one of odd.statusCases) {
      expect(rows.find((row) => row.trace_id === one.traceId)?.status, one.traceId).toBe(one.status);
    }
  });

  test("the odd server serves the viewer too", async ({ request, state }) => {
    const response = await request.get(`${state.odd.baseUrl}/ui/`);
    expect(response.status()).toBe(200);
    expect(await response.text()).toContain('<div id="root">');
  });
});

test.describe("fixtures", () => {
  // These tests open a bare JSON address, where Chrome looks for a favicon
  // the server does not have. The viewer names its own icon.
  test.beforeEach(({ pageIssues }) => {
    pageIssues.allow("/favicon.ico");
  });

  test("the installed Chrome opens a page and snap() saves a PNG", async ({ page, snap, browser }) => {
    expect(browser.version()).toMatch(/^\d+\./);
    await page.goto("/v1/namespaces");
    await expect(page.locator("body")).toContainText("synthetic");
    expect(page.viewportSize()).toEqual({ width: 1440, height: 900 });
    expect(await page.evaluate(() => Intl.DateTimeFormat().resolvedOptions().timeZone)).toBe("UTC");

    const file = await snap("harness/self-check");
    expect(file).toBe(path.join(screenshotsDir, "harness", "self-check.png"));
    const png = fs.readFileSync(file);
    expect(png.subarray(1, 4).toString("latin1")).toBe("PNG");
    // Only proof that snap works; it is not one of the viewer's screens.
    fs.rmSync(file);
    fs.rmdirSync(path.dirname(file));
    await expect(snap("Not A Valid Name")).rejects.toThrow(/lower-case/);
  });

  test("failApi fakes error answers and dropped connections; restoreApi undoes it", async ({ page }) => {
    await page.goto("/v1/namespaces");
    const status = () => page.evaluate(() => fetch("/v1/namespaces").then((response) => response.status, () => "network error"));
    const body = () => page.evaluate(() => fetch("/v1/namespaces").then((response) => response.text()));
    expect(await status()).toBe(200);

    for (const code of [401, 403, 404, 429, 500, 503, 504] as const) {
      const fault = await failApi(page, { match: "**/v1/namespaces", status: code });
      expect(await status(), `faked ${code}`).toBe(code);
      expect(Object.keys(JSON.parse(await body()) as object)).toEqual(["error"]);
      expect(fault.hits).toBe(2);
      await restoreApi(page);
    }

    await failApi(page, { match: /\/v1\/namespaces$/, status: "offline" });
    expect(await status()).toBe("network error");
    await restoreApi(page);
    expect(await status()).toBe(200);

    const once = await failApi(page, { match: "**/v1/**", status: 500, times: 1, message: "first try fails" });
    expect(await body()).toBe('{"error":"first try fails"}');
    expect(await status(), "the second request reaches the server").toBe(200);
    expect(once.hits).toBe(1);

    await restoreApi(page);
    await failApi(page, { match: "**/v1/namespaces", status: 401, body: "empty", method: "GET" });
    expect(await body()).toBe("");
  });

  test("holdApi keeps a request waiting until it is released", async ({ page }) => {
    await page.goto("/v1/namespaces");
    const hold = await holdApi(page, { match: "**/v1/namespaces" });
    await page.evaluate(() => {
      const view = window as unknown as { answered?: number };
      void fetch("/v1/namespaces").then((response) => (view.answered = response.status));
    });
    await expect.poll(() => hold.hits).toBe(1);
    expect(await page.evaluate(() => (window as unknown as { answered?: number }).answered)).toBeUndefined();
    hold.release();
    await expect.poll(() => page.evaluate(() => (window as unknown as { answered?: number }).answered)).toBe(200);
  });

  test("an expected console error can be allowed", async ({ page, pageIssues }) => {
    await page.goto("/v1/namespaces");
    pageIssues.allow("expected by this test");
    await page.evaluate(() => console.error("expected by this test"));
    expect(pageIssues.all).toHaveLength(1);
    expect(pageIssues.unexpected()).toEqual([]);
  });

  test.describe("with failOnPageErrors off", () => {
    test.use({ failOnPageErrors: false });

    test("errors are still collected but do not fail the test", async ({ page, pageIssues }) => {
      await page.goto("/v1/namespaces");
      await page.evaluate(() => {
        console.error("ignored console error");
        setTimeout(() => {
          throw new Error("ignored exception");
        });
      });
      await expect.poll(() => pageIssues.unexpected().map((issue) => issue.kind).sort()).toEqual(["console error", "uncaught exception"]);
    });
  });

  test("an unexpected console error or uncaught exception fails the check", async ({ page, pageIssues }) => {
    await page.goto("/v1/namespaces");
    await page.evaluate(() => {
      console.error("nobody expected this");
      setTimeout(() => {
        throw new Error("nobody caught this");
      });
    });
    await expect.poll(() => pageIssues.unexpected().length).toBe(2);
    // The page fixture runs this same check when a test ends, and so fails the test.
    expect(() => pageIssues.assertNone()).toThrow(/2 unexpected error[^]*nobody expected this[^]*nobody caught this/);
    pageIssues.allow("nobody expected this", "nobody caught this");
  });
});
