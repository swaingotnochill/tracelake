// The comparison's "first difference" against the generator's twin traces:
// for each of the 100 twin groups of acme/twins (and the 20 of
// acme/synthetic), the traces are read from the server the way the viewer
// reads them and compared by the viewer's own code (src/lib/compare.ts).
// The generator's manifest says where each twin was made to differ; the
// first difference has to be exactly there. No browser is opened here;
// compare.spec.ts checks a few of the same pairs on the page.
import type { APIRequestContext } from "@playwright/test";
import { compareTraces, rowRoute, routeText } from "../src/lib/compare";
import type { Span } from "../src/api/types";
import { expect, test } from "./fixtures";
import type { CorpusFacts } from "./harness/state";

async function spansOf(request: APIRequestContext, corpus: CorpusFacts, traceId: string): Promise<Span[]> {
  const enc = encodeURIComponent;
  const response = await request.get(`/v1/traces/${enc(corpus.tenant)}/${enc(corpus.namespace)}/${enc(traceId)}`);
  expect(response.status(), `GET trace ${traceId}`).toBe(200);
  return ((await response.json()) as { spans: Span[] }).spans;
}

interface Miss {
  group: string;
  expected: string;
  found: string;
}

/** Compares every group's baseline with its failing and its retry twin; returns the groups where the first difference is somewhere else. */
async function check(request: APIRequestContext, corpus: CorpusFacts): Promise<{ failing: Miss[]; retry: Miss[]; rows: Miss[] }> {
  const failing: Miss[] = [];
  const retry: Miss[] = [];
  const rows: Miss[] = [];
  for (const twin of corpus.twins) {
    const [baseline, failed, retried] = await Promise.all([twin.baselineTraceId, twin.failingTraceId, twin.retryTraceId].map((id) => spansOf(request, corpus, id)));
    if (!baseline || !failed || !retried) throw new Error("a twin trace is missing");
    // The manifest's claim itself: the failing twin has the failing span, with an error; the retry twin has the extra call.
    expect(failed.find((span) => span.span_id === twin.failingSpanId)?.status, `${twin.group}: the failing span's status`).toBe("error");
    expect(retried.find((span) => span.span_id === twin.retrySpanId)?.status, `${twin.group}: the extra call's status`).toBe("error");
    expect(baseline.some((span) => span.span_id === twin.retrySpanId)).toBe(false);

    const describe = (result: ReturnType<typeof compareTraces>) => {
      const row = result.rows[result.first];
      return row ? `${row.b?.span.span_id ?? "(only in A)"} at ${routeText(rowRoute(result.rows, result.first))}` : "no difference";
    };
    const withFailing = compareTraces(baseline, failed);
    if (withFailing.rows[withFailing.first]?.b?.span.span_id !== twin.failingSpanId) failing.push({ group: twin.group, expected: twin.failingSpanId, found: describe(withFailing) });
    const withRetry = compareTraces(baseline, retried);
    if (withRetry.rows[withRetry.first]?.b?.span.span_id !== twin.retrySpanId) retry.push({ group: twin.group, expected: twin.retrySpanId, found: describe(withRetry) });
    // And the rows tell the same story: the extra call alone has no partner, every baseline span keeps its own
    // (the call that was repeated one place further down in the retry twin), and nothing else differs in what was done.
    const told = withRetry.rows.filter((row) => row.decisive).map((row) => `${row.kind} ${row.a?.span.span_id ?? "-"} ${row.b?.span.span_id ?? "-"}`);
    if (told.join("; ") !== `onlyB - ${twin.retrySpanId}`) rows.push({ group: twin.group, expected: `onlyB - ${twin.retrySpanId}`, found: told.join("; ") });
    const repeated = withRetry.rows.find((row) => row.a?.span.span_id === twin.retriedSpanId);
    if (repeated?.b?.span.span_id !== twin.retriedSpanId || repeated.indexB !== (repeated.indexA ?? 0) + 1) rows.push({ group: twin.group, expected: "the repeated call paired with itself, one place down in B", found: `${repeated?.b?.span.span_id} at ${repeated?.indexA} / ${repeated?.indexB}` });
  }
  return { failing, retry, rows };
}

test.describe("first difference on generator twins", () => {
  test("100 of 100 twin groups: the failing step, and the extra call of the retry", async ({ request, state }, testInfo) => {
    const corpus = state.corpora.twins;
    expect(corpus.twins).toHaveLength(100);
    // All three shapes take part (the RAG shape is the one with calls that start together).
    expect(new Set(corpus.twins.map((twin) => twin.shape))).toEqual(new Set(["support", "coding", "rag"]));
    const { failing, retry, rows } = await check(request, corpus);
    testInfo.annotations.push({ type: "twins", description: `baseline against failing twin: ${corpus.twins.length - failing.length}/${corpus.twins.length}; baseline against retry twin: ${corpus.twins.length - retry.length}/${corpus.twins.length}` });
    expect(failing, "baseline against failing twin: first difference is not the failing span").toEqual([]);
    expect(retry, "baseline against retry twin: first difference is not the extra call").toEqual([]);
    expect(rows, "baseline against retry twin: more than the extra call is told as different").toEqual([]);
  });

  test("the 20 twin groups of the large corpus as well", async ({ request, state }) => {
    const corpus = state.corpora.synthetic;
    expect(corpus.twins).toHaveLength(20);
    expect(await check(request, corpus)).toEqual({ failing: [], retry: [], rows: [] });
  });

  test("the other way round (failing twin as A) finds the same span", async ({ request, state }) => {
    const corpus = state.corpora.twins;
    for (const twin of corpus.twins.slice(0, 25)) {
      const [baseline, failed] = await Promise.all([spansOf(request, corpus, twin.baselineTraceId), spansOf(request, corpus, twin.failingTraceId)]);
      const result = compareTraces(failed, baseline);
      expect(result.rows[result.first]?.a?.span.span_id, twin.group).toBe(twin.failingSpanId);
    }
  });
});
