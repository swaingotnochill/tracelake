// Comparing two traces: the tick boxes of the results, the comparison page
// (rows, marks, first difference, details, text differences), its address,
// and how it holds up with large and awkward traces. The rule for the first
// difference is checked on all 100 twin groups in compare-twins.spec.ts; here
// a few of the same pairs are opened on the page.
import type { APIRequestContext, Page } from "@playwright/test";
import type { Span as ViewerSpan } from "../src/api/types";
import { type Comparison, compareTraces, differenceRows, payloadText, rowId, rowRouteText } from "../src/lib/compare";
import { cost, duration, exactCount } from "../src/lib/format";
import { type E2EState, expect, failApi, holdApi, test } from "./fixtures";
import type { Span } from "./harness/span";
import type { TwinGroup } from "./harness/state";
import { expectSmoothScroll, firstTraceIds, resultCount, searchUrl } from "./ui-helpers";

const enc = encodeURIComponent;
const MAX_RENDERED_ROWS = 90;

function compareUrl(tenant: string, namespace: string, params: Record<string, string | number> = {}, base = ""): string {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) query.set(key, String(value));
  const text = query.toString();
  return `${base}/ui/t/${enc(tenant)}/${enc(namespace)}/compare${text ? `?${text}` : ""}`;
}

async function spansOf(request: APIRequestContext, tenant: string, namespace: string, traceId: string, base = ""): Promise<ViewerSpan[]> {
  const response = await request.get(`${base}/v1/traces/${enc(tenant)}/${enc(namespace)}/${enc(traceId)}`);
  expect(response.status(), `GET trace ${traceId}`).toBe(200);
  return ((await response.json()) as { spans: ViewerSpan[] }).spans;
}

/** What the page should show for two traces, worked out from the API's answers by the viewer's own comparison. */
async function expected(request: APIRequestContext, tenant: string, namespace: string, a: string, b: string, base = ""): Promise<Comparison> {
  return compareTraces(await spansOf(request, tenant, namespace, a, base), await spansOf(request, tenant, namespace, b, base));
}

const row = (page: Page, id: string) => page.locator(`[data-testid="compare-row"][data-row=${JSON.stringify(id)}]`);
const firstRow = (page: Page) => page.locator('[data-testid="compare-row"][data-first="true"]');
const param = (page: Page, name: string) => new URL(page.url()).searchParams.get(name);

/** One twin group of each shape, and the group whose baseline is largest. */
function someTwins(state: E2EState): TwinGroup[] {
  const twins = state.corpora.twins.twins;
  const picked = ["coding", "support", "rag"].map((shape) => twins.find((twin) => twin.shape === shape));
  return [...picked, twins.at(-1)].filter((twin): twin is TwinGroup => twin !== undefined);
}

// ---------------------------------------------------------------------------
// Hand-made pairs, written to a namespace of their own (acme/e2e-compare).

const CRAFTED_NAMESPACE = "e2e-compare";
const T0 = Date.parse("2026-11-03T08:00:00.000Z");

function span(traceId: string, id: string, parent: string | null, name: string, start: number, end: number | null, extra: Partial<Span> = {}): Span {
  return {
    tenant_id: "acme",
    namespace: CRAFTED_NAMESPACE,
    trace_id: traceId,
    span_id: id,
    parent_span_id: parent,
    span_type: parent === null ? "agent" : "tool",
    name,
    start_time: new Date(T0 + start).toISOString(),
    end_time: end === null ? null : new Date(T0 + end).toISOString(),
    status: "ok",
    input: null,
    output: null,
    tokens: null,
    cost_usd: null,
    model: null,
    provider: null,
    error: null,
    ...extra,
  };
}

/** Removes traces a test wrote, so the namespace does not grow with every run. */
async function remove(request: APIRequestContext, traceIds: string[]): Promise<void> {
  for (const id of traceIds) await request.delete(`/v1/traces/acme/${CRAFTED_NAMESPACE}/${enc(id)}`);
}

async function post(request: APIRequestContext, spans: Span[]): Promise<void> {
  for (let at = 0; at < spans.length; at += 500) {
    const response = await request.post("/v1/spans", { data: { spans: spans.slice(at, at + 500) } });
    expect(response.ok(), `POST /v1/spans: ${response.status()}`).toBeTruthy();
  }
}

const LONG_ANSWER = Array.from({ length: 40 }, (_, index) => `Paragraph ${index + 1}: the order left the warehouse and is on its way.`);
/** 1.2 MB of text: over the limit above which only the first 64 KB are shown. */
const HUGE_TEXT = "0123456789abcdef".repeat(75_000);

/**
 * Two small traces that differ in every way the page shows: a model, an
 * input and an output that differ in a few lines, tokens and cost, a span
 * only B has, spans whose parent was not received, and a 1.2 MB input.
 */
function craftedPair(stamp: number): { a: string; b: string; spans: Span[] } {
  const a = `crafted-${stamp}-a`;
  const b = `crafted-${stamp}-b`;
  const trace = (id: string, other: boolean): Span[] => [
    span(id, "root", null, "assistant", 0, 5000, { input: { question: "Where is my order?" }, output: { answer: other ? "It arrives on Friday." : "It arrives on Thursday." } }),
    span(id, "plan", "root", "plan", 100, 900, {
      span_type: "llm",
      model: other ? "gpt-4o-mini" : "gpt-4o",
      provider: "openai",
      tokens: other ? { prompt: 120, completion: 48, total: 168 } : { prompt: 120, completion: 40, total: 160 },
      cost_usd: other ? 0.0004 : 0.0021,
      input: { messages: [{ role: "system", content: "You are a support agent." }, { role: "user", content: "Where is my order?" }], temperature: 0 },
      output: { steps: other ? ["look up the order", "look up the carrier", "answer"] : ["look up the order", "answer"], confidence: other ? 0.71 : 0.93 },
      attributes: { "prompt.version": other ? "v8" : "v7" },
    }),
    span(id, "lookup", "root", "lookup-order", 1000, 1400, { input: { order_id: "A-1001" }, output: { status: "shipped" } }),
    ...(other ? [span(id, "carrier", "root", "lookup-carrier", 1500, 1900, { input: { order_id: "A-1001" }, output: { carrier: "DHL", eta: "Friday" } })] : []),
    span(id, "answer", "root", "answer", 2000, 4800, {
      span_type: "llm",
      model: "gpt-4o",
      tokens: { prompt: 300, completion: 400, total: 700 },
      cost_usd: 0.0105,
      input: { context: HUGE_TEXT + (other ? " B" : " A") },
      output: LONG_ANSWER.map((line, index) => (other && index === 19 ? "Paragraph 20: the carrier is DHL and it arrives on Friday." : line)).join("\n"),
    }),
    span(id, "callback", "lost-parent", "late-callback", 4900, 4950, { output: { delivered: true } }),
    span(id, "callback-child", "callback", "notify", 4910, 4940),
    ...(other ? [span(id, "stray", "another-lost-parent", "stray-metric", 4960, 4970)] : []),
  ];
  return { a, b, spans: [...trace(a, false), ...trace(b, true)] };
}

/** A trace of exactly 2,001 spans: a root, 40 agents, 49 calls under each. */
function largeTrace(traceId: string, change: (id: string, value: Span) => Span | null = (_, value) => value): Span[] {
  const spans: (Span | null)[] = [change("root", span(traceId, "root", null, "batch-agent", 0, 400_000, { input: { job: "reindex" } }))];
  for (let agent = 0; agent < 40; agent += 1) {
    const agentId = `agent-${String(agent).padStart(2, "0")}`;
    const from = agent * 10_000;
    spans.push(change(agentId, span(traceId, agentId, "root", "shard-agent", from, from + 9_900, { span_type: "agent" })));
    for (let call = 0; call < 49; call += 1) {
      const id = `${agentId}-call-${String(call).padStart(2, "0")}`;
      const llm = call % 7 === 0;
      spans.push(
        change(
          id,
          span(traceId, id, agentId, llm ? "summarize" : "fetch-page", from + call * 200, from + call * 200 + 150, {
            span_type: llm ? "llm" : "tool",
            model: llm ? "gpt-4o" : null,
            tokens: llm ? { prompt: 200, completion: 50, total: 250 } : null,
            cost_usd: llm ? 0.00125 : null,
            input: { shard: agent, page: call },
            output: { ok: true, bytes: 1000 + call },
          }),
        ),
      );
    }
  }
  return spans.filter((value): value is Span => value !== null);
}

/** Where the second large trace was made to differ from the first. */
const LARGE_FAILED = "agent-31-call-20";

test.describe("tick boxes in the results", () => {
  test("two traces can be ticked; the ticks are in the address and survive scrolling and a reload", async ({ page, state, snap }) => {
    const corpus = state.corpora.twins;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    const ids = await firstTraceIds(page, 8);
    const tick = (id: string) => page.locator(`[data-testid="row-tick"][data-trace-id=${JSON.stringify(id)}] input`);
    await expect(page.getByTestId("compare-bar")).toHaveCount(0);

    // One tick: the bar appears and asks for the other.
    await tick(ids[1] ?? "").check();
    await expect(page.getByTestId("compare-bar")).toBeVisible();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(1);
    await expect(page.getByTestId("compare-hint")).toBeVisible();
    await expect(page.getByTestId("compare-go")).toBeDisabled();
    expect(JSON.parse(param(page, "cmp") ?? "null")).toEqual([ids[1]]);
    // Ticking does not open the trace.
    expect(new URL(page.url()).pathname).toBe(`/ui/t/${corpus.tenant}/${corpus.namespace}`);
    await snap("compare/ticks-one");

    // Two ticks: A is the first ticked, B the second; no third box can be ticked.
    await tick(ids[4] ?? "").check();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(2);
    await expect(page.getByTestId("ticked-trace").nth(0)).toContainText(ids[1] ?? "");
    await expect(page.getByTestId("ticked-trace").nth(0).locator(".side-badge")).toHaveText("A");
    await expect(page.getByTestId("ticked-trace").nth(1)).toContainText(ids[4] ?? "");
    await expect(page.getByTestId("ticked-trace").nth(1).locator(".side-badge")).toHaveText("B");
    await expect(page.getByTestId("compare-go")).toBeEnabled();
    // The list cuts long ids short (twins differ only at the end): the bar has them whole, and so has the id's tooltip.
    await expect(page.getByTestId("ticked-trace").nth(1).locator(".mono")).toHaveText(ids[4] ?? "");
    expect(await page.getByTestId("ticked-trace").nth(1).locator(".mono").evaluate((element) => element.scrollWidth <= element.clientWidth)).toBe(true);
    await expect(page.locator(`[data-testid="result-row"][data-trace-id=${JSON.stringify(ids[4])}] .trace-id`)).toHaveAttribute("title", ids[4] ?? "");
    await expect(tick(ids[0] ?? "")).toBeDisabled();
    await expect(tick(ids[1] ?? "")).toBeEnabled();
    expect(JSON.parse(param(page, "cmp") ?? "null")).toEqual([ids[1], ids[4]]);
    await snap("compare/ticks-two");

    // Far down the list and back: the rows were taken out of the page and drawn again, still ticked.
    const scroller = page.getByTestId("results-scroll");
    await scroller.evaluate((element) => element.scrollTo(0, 150 * 44));
    await expect(page.locator('[data-testid="result-row"][data-index="150"]')).toBeVisible();
    await expect(tick(ids[1] ?? "")).toHaveCount(0);
    await expect(page.getByTestId("ticked-trace")).toHaveCount(2);
    await scroller.evaluate((element) => element.scrollTo(0, 0));
    await expect(tick(ids[1] ?? "")).toBeChecked();
    await expect(tick(ids[4] ?? "")).toBeChecked();
    await expect(tick(ids[2] ?? "")).not.toBeChecked();

    // A reload, and a pasted link, show the same ticks (once the address has caught up with the scrolling).
    await expect.poll(() => param(page, "top")).toBeNull();
    await page.reload();
    await resultCount(page);
    await expect(tick(ids[1] ?? "")).toBeChecked();
    await expect(tick(ids[4] ?? "")).toBeChecked();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(2);

    // Unticking: by the box, by the bar's x, and Clear.
    await tick(ids[1] ?? "").uncheck();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(1);
    await expect(page.getByTestId("ticked-trace").locator(".side-badge")).toHaveText("A");
    await expect(tick(ids[0] ?? "")).toBeEnabled();
    await tick(ids[0] ?? "").check();
    await page.getByTestId("ticked-trace").nth(0).getByRole("button").click();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(1);
    await expect(tick(ids[4] ?? "")).not.toBeChecked();
    await page.getByTestId("compare-clear").click();
    await expect(page.getByTestId("compare-bar")).toHaveCount(0);
    expect(param(page, "cmp")).toBeNull();
    await expect(tick(ids[0] ?? "")).not.toBeChecked();
  });

  test("ticks outlive a new sort and new filters; Compare opens the comparison and Results comes back with them", async ({ page, state }) => {
    const corpus = state.corpora.twins;
    const twin = corpus.twins[0] as TwinGroup;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    const ids = await firstTraceIds(page, 3);
    await page.locator(`[data-testid="row-tick"][data-trace-id=${JSON.stringify(ids[0])}] input`).check();
    // Another sort: another list, the tick stays.
    await page.getByTestId("sort-duration").click();
    await expect(page).toHaveURL(/sort=duration/);
    await resultCount(page);
    await expect(page.getByTestId("ticked-trace")).toHaveCount(1);
    // A filter that leaves the ticked trace out of the list: the bar still names it.
    await page.getByTestId("filter-text").fill(twin.failingSpanName);
    await expect(page).toHaveURL(/q=/);
    await resultCount(page);
    await expect(page.getByTestId("ticked-trace")).toContainText(ids[0] ?? "");
    const other = (await firstTraceIds(page, 5)).find((id) => id !== ids[0]) ?? "";
    await page.locator(`[data-testid="row-tick"][data-trace-id=${JSON.stringify(other)}] input`).check();

    await page.getByTestId("compare-go").click();
    await expect(page.getByTestId("compare-page")).toBeVisible();
    expect(new URL(page.url()).pathname).toBe(`/ui/t/${corpus.tenant}/${corpus.namespace}/compare`);
    expect(param(page, "a")).toBe(ids[0]);
    expect(param(page, "b")).toBe(other);
    await expect(page.getByTestId("open-a")).toHaveText(ids[0] ?? "");
    await expect(page.getByTestId("open-b")).toHaveText(other);
    await expect(page.getByTestId("compare-row").first()).toBeVisible();

    // Back to the results: the sort, the text and the ticks are as they were. The browser's Back does the same.
    await page.getByTestId("back-to-results").click();
    await expect(page.getByTestId("search-page")).toBeVisible();
    expect(param(page, "sort")).toBe("duration");
    expect(param(page, "q")).toBe(twin.failingSpanName);
    await expect(page.getByTestId("ticked-trace")).toHaveCount(2);
    await page.getByTestId("compare-go").click();
    await expect(page.getByTestId("compare-page")).toBeVisible();
    await page.goBack();
    await expect(page.getByTestId("search-page")).toBeVisible();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(2);
  });

  test("Enter moves into the selected pair's details; Esc goes back to the results, with their sort and ticks", async ({ page, state }) => {
    const corpus = state.corpora.twins;
    const twin = corpus.twins[0] as TwinGroup;
    const ticks = JSON.stringify([twin.baselineTraceId, twin.failingTraceId]);
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId, sort: "duration", cmp: ticks }));
    const rows = page.getByTestId("compare-row");
    await expect(rows.first()).toBeVisible();
    // Nothing selected: Enter has nothing to open.
    await page.keyboard.press("Enter");
    await expect(page.getByTestId("pair-placeholder")).toBeVisible();
    await rows.nth(1).click();
    await expect(page.getByTestId("pair-detail")).toBeVisible();
    await page.keyboard.press("ArrowDown");
    await expect(rows.nth(2)).toHaveClass(/selected/);
    await expect(page.getByTestId("compare-scroll")).toBeFocused();
    await page.keyboard.press("Enter");
    await expect(page.getByTestId("pair-tab-fields")).toBeFocused();
    await expect(rows.nth(2)).toHaveClass(/selected/);
    // The Keys list names them; while it is open the keys wait, and Esc closes it first.
    await page.getByTestId("keys-hint").locator("summary").click();
    const keys = page.getByTestId("keys-list");
    for (const line of ["↑ ↓previous, next row", "Enterinto the selected pair's details", "Escback to the results"]) await expect(keys).toContainText(line);
    await page.getByTestId("keys-hint").locator("summary").blur();
    await page.keyboard.press("Enter");
    await expect(page.getByTestId("pair-tab-fields")).not.toBeFocused();
    await page.keyboard.press("Escape");
    await expect(keys).toBeHidden();
    await expect(page.getByTestId("compare-page")).toBeVisible();
    // Esc goes back, wherever the focus is (outside a text box), as the "Results" link does.
    await page.getByTestId("compare-swap").focus();
    await page.keyboard.press("Escape");
    await expect(page.getByTestId("search-page")).toBeVisible();
    expect(new URL(page.url()).pathname).toBe(`/ui/t/${corpus.tenant}/${corpus.namespace}`);
    expect(param(page, "sort")).toBe("duration");
    expect(param(page, "a")).toBeNull();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(2);
  });
});

test.describe("first difference", () => {
  test("twin pairs on the page: the failing step, and the retry's extra call, are marked and in view", async ({ page, state, snap }) => {
    test.setTimeout(120_000);
    const corpus = state.corpora.twins;
    for (const [index, twin] of someTwins(state).entries()) {
      // Baseline against the failing twin.
      await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId }));
      await expect(firstRow(page), `${twin.group}: one row is marked as the first difference`).toHaveCount(1);
      await expect(firstRow(page)).toHaveAttribute("data-b", twin.failingSpanId);
      await expect(firstRow(page)).toHaveAttribute("data-a", twin.failingSpanId);
      await expect(firstRow(page)).toBeInViewport({ ratio: 1 });
      await expect(firstRow(page).getByTestId("first-mark")).toBeVisible();
      await expect(firstRow(page).getByTestId("side-b")).toHaveAttribute("data-status", "error");
      await expect(page.getByTestId("first-difference")).toContainText(twin.failingSpanName);
      if (index === 0) await snap("compare/first-difference-failing-twin");

      // Baseline against the retry twin: the extra failed call is only in B, and nothing else differs
      // (but the root's twin.role attribute): the call it repeats keeps its partner, one place further down in B.
      await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.retryTraceId }));
      await expect(firstRow(page)).toHaveCount(1);
      await expect(firstRow(page)).toHaveAttribute("data-b", twin.retrySpanId);
      await expect(firstRow(page)).toHaveAttribute("data-kind", "onlyB");
      await expect(firstRow(page).getByTestId("side-a")).toHaveText("not in A");
      await expect(firstRow(page).getByTestId("side-b")).toHaveAttribute("data-status", "error");
      await expect(firstRow(page)).toBeInViewport({ ratio: 1 });
      await expect(page.getByTestId("first-difference")).toContainText(twin.retriedSpanName);
      await expect(page.getByTestId("count-only-b")).toHaveAttribute("data-count", "1");
      await expect(page.getByTestId("count-only-a")).toHaveAttribute("data-count", "0");
      await expect(page.getByTestId("count-different")).toHaveAttribute("data-count", "1");
      const repeated = page.locator(`[data-testid="compare-row"][data-a="${twin.retriedSpanId}"]`);
      await expect(repeated).toHaveAttribute("data-b", twin.retriedSpanId);
      await expect(repeated).toHaveAttribute("data-kind", "same");
      await expect(repeated.getByTestId("place")).toHaveText(/^#\d+ in A, #\d+ in B$/);
      await expect(repeated.getByTestId("place")).toHaveAttribute("title", /paired by their place/);
      if (index === 0) await snap("compare/first-difference-retry-twin");
    }
  });

  test("the button selects it and brings it back into view; the emphasis is not the selection", async ({ page, state, request, snap }, testInfo) => {
    const corpus = state.corpora.twins;
    // The twin pair whose first difference lies furthest down its list, by the viewer's own comparison of the two
    // traces as the server returns them: the test does not rest on one pair's shape or on the window's size.
    let pick: { twin: TwinGroup; line: number; rowId: string } | undefined;
    for (const twin of corpus.twins) {
      const want = await expected(request, corpus.tenant, corpus.namespace, twin.baselineTraceId, twin.failingTraceId);
      const first = want.rows[want.first];
      if (!first) continue;
      // The "Parent not received" heading is a line of the list too.
      const line = want.first + (want.rows.slice(0, want.first + 1).some((pair) => pair.orphan) ? 1 : 0);
      if (!pick || line > pick.line) pick = { twin, line, rowId: rowId(first) };
    }
    if (!pick) throw new Error("no twin pair has a first difference");
    const { twin, line } = pick;
    const url = compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId });
    const scroller = page.getByTestId("compare-scroll");
    /** Where the first difference's row is, top to bottom, in the list's box: whole, partly, or not on screen (or not in the page at all). */
    const firstShown = () =>
      page.evaluate(() => {
        const row = document.querySelector('[data-testid="compare-row"][data-first="true"]');
        const list = document.querySelector('[data-testid="compare-scroll"]');
        if (!row || !list) return "absent";
        const box = row.getBoundingClientRect();
        const frame = list.getBoundingClientRect();
        if (box.top >= frame.top - 1 && box.bottom <= frame.bottom + 1) return "whole";
        return box.bottom > frame.top && box.top < frame.bottom ? "partly" : "away";
      });
    const hidden = async () => ["away", "absent"].includes(await firstShown());

    // The list must be too short to show the first difference while it is scrolled to the top: when this window is tall
    // enough to show it, the window is made lower (by the part of the list that is too much, and a row more).
    await page.goto(url);
    await expect.poll(firstShown).toBe("whole");
    const rowPx = (await page.getByTestId("compare-row").first().boundingBox())?.height ?? 30;
    const room = (await scroller.evaluate((element) => element.clientHeight)) - line * rowPx;
    const viewport = page.viewportSize() ?? { width: 1440, height: 900 };
    if (room > 0) {
      const height = viewport.height - room - 2 * rowPx;
      // Below this the page has no room for a list at all; the pair's first difference is then too near the top to test.
      test.skip(height < 320, `the furthest first difference (line ${line}) fits even in a window of 320 px`);
      await page.setViewportSize({ width: viewport.width, height });
      await page.goto(url);
    }
    testInfo.annotations.push({ type: "layout", description: `twin ${twin.group}, first difference on line ${line}, window ${JSON.stringify(page.viewportSize())}` });
    // Opened: the list is at the first difference, and nothing is selected (the address says only which traces).
    await expect.poll(firstShown).toBe("whole");
    await expect(page.getByTestId("pair-placeholder")).toBeVisible();
    expect(param(page, "row")).toBeNull();

    await scroller.evaluate((element) => element.scrollTo(0, 0));
    await expect.poll(hidden).toBe(true);
    await page.getByTestId("first-difference").click();
    await expect.poll(firstShown).toBe("whole");
    await expect(firstRow(page)).toHaveClass(/selected/);
    await expect(page.getByTestId("pair-detail")).toBeVisible();
    expect(param(page, "row")).toBe(pick.rowId);
    await snap("compare/first-difference-selected");

    // Another row selected: the first difference keeps its mark. Scrolled away, the button brings it back,
    // every time. The top row is clicked only once the list has drawn it at the top (a click on a row the
    // list is about to replace would select whatever row sits there by then).
    const topRow = page.locator('[data-testid="compare-row"][data-line="0"]');
    for (let round = 0; round < 3; round += 1) {
      await scroller.evaluate((element) => element.scrollTo(0, 0));
      await expect.poll(() => topRow.evaluate((row) => row.getBoundingClientRect().top >= (document.querySelector('[data-testid="compare-scroll"]')?.getBoundingClientRect().top ?? 0) - 1)).toBe(true);
      await topRow.click();
      await expect(topRow).toHaveClass(/selected/);
      await expect.poll(() => param(page, "row")).not.toBe(pick.rowId);
      await expect(page.locator('[data-testid="compare-row"].selected.first-difference')).toHaveCount(0);
      await expect.poll(hidden).toBe(true);
      await page.getByTestId("first-difference").click();
      await expect.poll(firstShown).toBe("whole");
      await expect(firstRow(page)).toHaveClass(/selected/);
      await expect.poll(() => param(page, "row")).toBe(pick.rowId);
      // It stays there once the page has written where the list is scrolled.
      await page.waitForTimeout(400);
      expect(await firstShown()).toBe("whole");
      await expect(firstRow(page)).toHaveClass(/selected/);
    }
  });

  test("traces without a decisive difference say so", async ({ page, state, request, snap }) => {
    const corpus = state.corpora.twins;
    const twin = corpus.twins[0] as TwinGroup;
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.baselineTraceId }));
    await expect(page.getByTestId("compare-row").first()).toBeVisible();
    await expect(firstRow(page)).toHaveCount(0);
    await expect(page.getByTestId("no-first-difference")).toHaveText("The two traces are the same, span for span.");
    await expect(page.getByTestId("summary-delta")).toContainText("A and B are the same trace");
    const spans = await spansOf(request, corpus.tenant, corpus.namespace, twin.baselineTraceId);
    await expect(page.getByTestId("count-same")).toHaveAttribute("data-count", String(spans.length));
    await expect(page.getByTestId("next-difference")).toBeDisabled();
    await page.getByTestId("show-diff").click();
    await expect(page.getByTestId("compare-no-differences")).toBeVisible();
    await snap("compare/no-differences");
  });
});

test.describe("rows", () => {
  test("every row's mark, statuses, run times, cost, tokens and deltas are those of the two spans", async ({ page, state, request, snap }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    for (const other of [twin.failingTraceId, twin.retryTraceId]) {
      const want = await expected(request, corpus.tenant, corpus.namespace, twin.baselineTraceId, other);
      // A tall window: every row of these small traces is in the page.
      await page.setViewportSize({ width: 1440, height: 1400 });
      await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: other }));
      await expect(page.getByTestId("compare-row")).toHaveCount(want.rows.length);
      await expect(page.getByTestId("count-different")).toHaveAttribute("data-count", String(want.counts.different));
      await expect(page.getByTestId("count-only-a")).toHaveAttribute("data-count", String(want.counts.onlyA));
      await expect(page.getByTestId("count-only-b")).toHaveAttribute("data-count", String(want.counts.onlyB));
      await expect(page.getByTestId("count-same")).toHaveAttribute("data-count", String(want.counts.same));
      await expect(page.getByTestId("count-different")).toHaveText(`${want.counts.different} differ`);

      const drawn = await page.getByTestId("compare-row").evaluateAll((rows) =>
        rows.map((element) => {
          const text = (selector: string) => element.querySelector(selector)?.textContent?.trim() ?? null;
          return {
            id: element.getAttribute("data-row"),
            kind: element.getAttribute("data-kind"),
            depth: Number(element.getAttribute("data-depth")),
            top: element.getBoundingClientRect().top,
            name: text(".name-text"),
            a: { missing: element.querySelector('[data-testid="side-a"]')?.getAttribute("data-missing") === "true", status: element.querySelector('[data-testid="side-a"]')?.getAttribute("data-status") ?? null, time: text('[data-testid="side-a"] [data-testid="cell-time"]'), cost: text('[data-testid="side-a"] [data-testid="cell-cost"]'), tokens: text('[data-testid="side-a"] [data-testid="cell-tokens"]') },
            b: { missing: element.querySelector('[data-testid="side-b"]')?.getAttribute("data-missing") === "true", status: element.querySelector('[data-testid="side-b"]')?.getAttribute("data-status") ?? null, time: text('[data-testid="side-b"] [data-testid="cell-time"]'), cost: text('[data-testid="side-b"] [data-testid="cell-cost"]'), tokens: text('[data-testid="side-b"] [data-testid="cell-tokens"]') },
            deltaTime: element.querySelector('[data-testid="delta-time"]')?.getAttribute("data-value") ?? null,
            deltaTokens: element.querySelector('[data-testid="delta-tokens"]')?.getAttribute("data-value") ?? null,
            difference: text('[data-testid="difference"]'),
          };
        }),
      );
      drawn.sort((left, right) => left.top - right.top);
      const side = (node: Comparison["rows"][number]["a"]) => {
        if (node === null) return { missing: true, status: null, time: null, cost: null, tokens: null };
        const { span: one } = node;
        return { missing: false, status: one.status, time: node.endMs === null ? "not finished" : duration(node.endMs - node.startMs), cost: typeof one.cost_usd === "number" ? cost(one.cost_usd) : "", tokens: one.tokens ? exactCount(one.tokens.total) : "" };
      };
      const elapsed = (node: Comparison["rows"][number]["a"]) => (node === null || node.endMs === null ? null : node.endMs - node.startMs);
      expect(drawn.map((one) => one.id)).toEqual(want.rows.map(rowId));
      for (const [index, pair] of want.rows.entries()) {
        const shown = drawn[index];
        const what = `row ${index} (${rowId(pair)})`;
        expect(shown?.kind, what).toBe(pair.kind);
        expect(shown?.depth, what).toBe(pair.depth);
        expect(shown?.name, what).toBe(pair.name);
        expect(shown?.a, `${what}, side A`).toEqual(side(pair.a));
        expect(shown?.b, `${what}, side B`).toEqual(side(pair.b));
        const both = pair.a !== null && pair.b !== null;
        const timeA = elapsed(pair.a);
        const timeB = elapsed(pair.b);
        expect(shown?.deltaTime, `${what}, run time B − A`).toBe(both && timeA !== null && timeB !== null ? String(timeB - timeA) : "");
        const tokensA = pair.a?.span.tokens?.total;
        const tokensB = pair.b?.span.tokens?.total;
        expect(shown?.deltaTokens, `${what}, tokens B − A`).toBe(tokensA !== undefined && tokensB !== undefined ? String(tokensB - tokensA) : "");
        const words = pair.kind === "same" ? "same" : pair.kind === "onlyA" ? "only in A" : pair.kind === "onlyB" ? "only in B" : `differs${pair.fields.join(", ")}`;
        // The first difference carries its mark in place of the word "differs".
        const first = index === want.first;
        expect(shown?.difference, `${what}, what differs`).toBe(first ? `first difference${pair.kind === "different" ? pair.fields.join(", ") : words}` : words);
      }
      // Gaps: a span only one trace has leaves the other side empty, and says so.
      const oneSided = want.rows.find((pair) => pair.kind === (other === twin.failingTraceId ? "onlyA" : "onlyB"));
      if (!oneSided) throw new Error("this pair has no one-sided row");
      await expect(row(page, rowId(oneSided)).getByTestId(other === twin.failingTraceId ? "side-b" : "side-a")).toHaveText(other === twin.failingTraceId ? "not in B" : "not in A");
      if (other === twin.failingTraceId) await snap("compare/rows-all-marks");
    }
  });

  test("the totals of both traces, and B compared with A", async ({ page, state, request }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    const want = await expected(request, corpus.tenant, corpus.namespace, twin.baselineTraceId, twin.failingTraceId);
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId }));
    for (const [side, tree] of [["a", want.a], ["b", want.b]] as const) {
      const line = page.getByTestId(`summary-${side}`);
      await expect(line.getByTestId("summary-spans")).toHaveText(exactCount(tree.stats.spans));
      await expect(line.getByTestId("summary-time")).toHaveText(duration(tree.endMs - tree.startMs));
      await expect(line.getByTestId("summary-cost")).toHaveText(cost(tree.stats.totalCostUsd));
      await expect(line.getByTestId("summary-tokens")).toHaveText(exactCount(tree.stats.totalTokens));
      await expect(line.getByTestId("summary-errors")).toHaveText(exactCount(tree.stats.errors));
    }
    const fewer = want.a.stats.spans - want.b.stats.spans;
    expect(fewer).toBeGreaterThan(0);
    await expect(page.getByTestId("summary-delta")).toContainText(`−${fewer}`);
    // Each trace opens on its own page.
    await expect(page.getByTestId("open-a")).toHaveAttribute("href", new RegExp(`/ui/t/acme/twins/trace/${twin.baselineTraceId}`));
    await page.getByTestId("open-b").click();
    await expect(page.getByTestId("trace-title")).toHaveText(twin.failingTraceId);
    await page.goBack();
    await expect(page.getByTestId("compare-page")).toBeVisible();
    await expect(firstRow(page)).toBeInViewport();
  });

  test("only differences: the rows that differ with the rows above them, in the address", async ({ page, state, request, snap }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    const want = await expected(request, corpus.tenant, corpus.namespace, twin.baselineTraceId, twin.retryTraceId);
    const differing = differenceRows(want.rows).map((index) => rowId(want.rows[index] as Comparison["rows"][number]));
    expect(differing.length).toBeLessThan(want.rows.length);
    await page.setViewportSize({ width: 1440, height: 1400 });
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.retryTraceId }));
    await expect(page.getByTestId("compare-row")).toHaveCount(want.rows.length);
    await expect(page.getByTestId("show-all")).toHaveAttribute("aria-pressed", "true");

    await page.getByTestId("show-diff").click();
    expect(param(page, "show")).toBe("diff");
    await expect(page.getByTestId("compare-row")).toHaveCount(differing.length);
    const ids = async () => {
      const rows = await page.getByTestId("compare-row").evaluateAll((elements) => elements.map((element) => ({ id: element.getAttribute("data-row") ?? "", top: element.getBoundingClientRect().top })));
      return rows.sort((left, right) => left.top - right.top).map((one) => one.id);
    };
    expect(await ids()).toEqual(differing);
    await expect(firstRow(page)).toBeVisible();
    await snap("compare/only-differences");
    // A reload, and the link, give the same rows.
    await page.reload();
    await expect(page.getByTestId("compare-row")).toHaveCount(differing.length);
    await expect(page.getByTestId("show-diff")).toHaveAttribute("aria-pressed", "true");

    await page.getByTestId("show-all").click();
    expect(param(page, "show")).toBeNull();
    await expect(page.getByTestId("compare-row")).toHaveCount(want.rows.length);
  });

  test("next and previous difference, and the arrow keys, move the selection", async ({ page, state, request }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    const want = await expected(request, corpus.tenant, corpus.namespace, twin.baselineTraceId, twin.failingTraceId);
    const differing = want.rows.filter((pair) => pair.kind !== "same").map(rowId);
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId }));
    await expect(page.getByTestId("compare-row").first()).toBeVisible();
    const selected = page.locator('[data-testid="compare-row"].selected');
    await page.getByTestId("next-difference").click();
    await expect(selected).toHaveAttribute("data-row", differing[0] ?? "");
    await page.getByTestId("next-difference").click();
    await expect(selected).toHaveAttribute("data-row", differing[1] ?? "");
    await expect(selected).toBeInViewport({ ratio: 1 });
    await page.getByTestId("previous-difference").click();
    await expect(selected).toHaveAttribute("data-row", differing[0] ?? "");
    // Arrow keys in the list: one row at a time.
    await page.getByTestId("next-difference").click();
    const at = want.rows.findIndex((pair) => rowId(pair) === differing[1]);
    expect(at).toBeGreaterThan(1);
    await page.getByTestId("compare-scroll").focus();
    await page.keyboard.press("ArrowDown");
    await expect(selected).toHaveAttribute("data-row", rowId(want.rows[at + 1] as Comparison["rows"][number]));
    await page.keyboard.press("ArrowUp");
    await page.keyboard.press("ArrowUp");
    await expect(selected).toHaveAttribute("data-row", rowId(want.rows[at - 1] as Comparison["rows"][number]));
    expect(param(page, "row")).toBe(rowId(want.rows[at - 1] as Comparison["rows"][number]));
  });
});

test.describe("details of a pair", () => {
  test("field by field, with the differing fields marked; the address holds the row and the tab", async ({ page, state, request, snap }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    const want = await expected(request, corpus.tenant, corpus.namespace, twin.baselineTraceId, twin.failingTraceId);
    const index = want.first;
    const pair = want.rows[index] as Comparison["rows"][number];
    expect(pair.fields).toEqual(["status", "error", "output"]);
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId }));
    await firstRow(page).click();
    const detail = page.getByTestId("pair-detail");
    await expect(detail).toBeVisible();
    await expect(page.getByTestId("pair-kind")).toHaveText("differs: status, error, output");
    await expect(page.getByTestId("pair-route")).toHaveText(rowRouteText(want.rows, index));
    await expect(detail.locator(".first-mark")).toContainText(`first difference, ${duration(pair.time)} into the trace`);

    // The table: both spans' values, and which rows differ.
    const line = (name: string) => page.getByTestId(`field-${name}`);
    await expect(line("span-id").locator("td").nth(0).locator("code")).toHaveText(twin.failingSpanId);
    // Each side's span opens on its own trace page, selected.
    await expect(page.getByTestId("open-span-b")).toHaveAttribute("href", new RegExp(`/trace/${twin.failingTraceId}\\?.*span=${twin.failingSpanId}`));
    await expect(line("status")).toHaveAttribute("data-differs", "true");
    await expect(line("status").locator("td").nth(0)).toHaveText("ok");
    await expect(line("status").locator("td").nth(1)).toHaveText("error");
    await expect(line("status").getByTestId("verdict")).toHaveText("differs");
    await expect(line("error")).toHaveAttribute("data-differs", "true");
    await expect(line("error").locator("td").nth(1)).toHaveText(twin.failingError);
    await expect(line("output")).toHaveAttribute("data-differs", "true");
    for (const name of ["type", "model", "tokens", "cost", "input", "tags", "attributes"]) {
      await expect(line(name), name).toHaveAttribute("data-differs", "false");
      await expect(line(name).getByTestId("verdict"), name).toHaveText("same");
    }
    const timeA = (pair.a?.endMs ?? 0) - (pair.a?.startMs ?? 0);
    const timeB = (pair.b?.endMs ?? 0) - (pair.b?.startMs ?? 0);
    await expect(line("run-time").locator("td").nth(0)).toHaveText(duration(timeA));
    await expect(line("run-time").locator("td").nth(1)).toHaveText(duration(timeB));
    await expect(line("run-time").getByTestId("verdict")).toHaveText(`${timeB > timeA ? "+" : "−"}${duration(Math.abs(timeB - timeA))}`);
    // Tabs with a difference carry a dot.
    await expect(page.getByTestId("pair-tab-output")).toHaveAttribute("data-differs", "true");
    await expect(page.getByTestId("pair-tab-error")).toHaveAttribute("data-differs", "true");
    await expect(page.getByTestId("pair-tab-input")).toHaveAttribute("data-differs", "false");
    await snap("compare/detail-fields");

    // Error: B's text as an added line. Output: A's lines removed, B has none.
    await line("error").getByRole("button", { name: "show" }).click();
    expect(param(page, "tab")).toBe("error");
    await expect(page.getByTestId("text-diff")).toHaveAttribute("data-field", "error");
    await expect(page.locator('[data-testid="diff-line"][data-op="add"] .diff-text')).toHaveText([twin.failingError]);
    await expect(page.locator('[data-testid="diff-line"][data-op="remove"]')).toHaveCount(0);
    await page.getByTestId("pair-tab-output").click();
    const outputLines = payloadText(pair.a?.span.output).split("\n");
    await expect(page.locator('[data-testid="diff-line"][data-op="remove"] .diff-text')).toHaveText(outputLines.map((text) => text.trim()));
    await expect(page.getByTestId("text-diff-summary")).toContainText("B has no output.");
    await snap("compare/detail-output-one-side-empty");
    await page.getByTestId("pair-tab-input").click();
    await expect(page.getByTestId("text-diff-summary")).toContainText("The input is the same in A and B.");
    await expect(page.locator('[data-testid="diff-line"][data-op="same"]')).toHaveCount(payloadText(pair.a?.span.input).split("\n").length);

    // The address brings the same pair and tab back.
    expect(param(page, "row")).toBe(rowId(pair));
    expect(param(page, "tab")).toBe("input");
    await page.reload();
    await expect(page.getByTestId("pair-panel-input")).toBeVisible();
    await expect(page.getByTestId("pair-route")).toHaveText(rowRouteText(want.rows, index));
    await expect(page.locator('[data-testid="compare-row"].selected')).toHaveAttribute("data-row", rowId(pair));
    await expect(page.locator('[data-testid="compare-row"].selected')).toBeInViewport({ ratio: 1 });

    // Closing it clears the selection from the address too.
    await page.getByTestId("pair-close").click();
    await expect(page.getByTestId("pair-placeholder")).toBeVisible();
    expect(param(page, "row")).toBeNull();
    expect(param(page, "tab")).toBeNull();
  });

  test("a span only one trace has shows that side alone", async ({ page, state, request, snap }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    const want = await expected(request, corpus.tenant, corpus.namespace, twin.baselineTraceId, twin.retryTraceId);
    const extra = want.rows.find((pair) => pair.kind === "onlyB") as Comparison["rows"][number];
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.retryTraceId, row: rowId(extra) }));
    await expect(page.getByTestId("pair-kind")).toHaveText("only in B");
    expect(rowId(extra).startsWith("b:")).toBe(true);
    await expect(page.getByTestId("field-status").locator("td").nth(0)).toHaveText("not in A");
    await expect(page.getByTestId("field-status").locator("td").nth(1)).toHaveText(extra.b?.span.status ?? "");
    await page.getByTestId("pair-tab-input").click();
    await expect(page.getByTestId("text-diff-summary")).toContainText("Only trace B has this span");
    await expect(page.locator('[data-testid="diff-line"][data-op="add"]')).toHaveCount(payloadText(extra.b?.span.input).split("\n").length);
    await snap("compare/detail-only-in-b");
    // A row the traces do not have: the page says so instead of showing nothing.
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.retryTraceId, row: "a:no-such-span" }));
    await expect(page.getByTestId("pair-placeholder")).toContainText("The selected span (no-such-span) is not in trace A.");
  });
});

test.describe("hand-made pair", () => {
  let pair: { a: string; b: string };

  test.beforeAll(async ({ request }) => {
    const made = craftedPair(Date.now());
    await post(request, made.spans);
    pair = made;
  });

  test.afterAll(async ({ request }) => {
    if (pair) await remove(request, [pair.a, pair.b]);
  });

  test("a text difference of a few lines: removed and added lines with their numbers, the rest folded", async ({ page, snap }) => {
    await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a: pair.a, b: pair.b, row: "a:plan", tab: "output" }));
    await expect(page.getByTestId("pair-kind")).toHaveText("differs: model, output, tokens, cost, attributes");
    const lines = async () =>
      page.getByTestId("diff-line").evaluateAll((elements) =>
        elements.map((element) => {
          const numbers = [...element.querySelectorAll(".line-number")].map((cell) => cell.textContent ?? "");
          return `${numbers[0]}|${numbers[1]}|${element.getAttribute("data-op")}|${element.querySelector(".diff-text")?.textContent ?? ""}`;
        }),
      );
    // Keys are sorted, so "confidence" comes first.
    expect(await lines()).toEqual([
      '1|1|same|{',
      '2||remove|  "confidence": 0.93,',
      '|2|add|  "confidence": 0.71,',
      '3|3|same|  "steps": [',
      '4|4|same|    "look up the order",',
      '|5|add|    "look up the carrier",',
      '5|6|same|    "answer"',
      '6|7|same|  ]',
      '7|8|same|}',
    ]);
    await expect(page.getByTestId("text-diff-summary")).toContainText("−1 line only in A, +2 only in B");
    await snap("compare/text-diff-lines");

    // Fields: the numbers B differs by.
    await page.getByTestId("pair-tab-fields").click();
    await expect(page.getByTestId("field-model").locator("td").nth(0)).toHaveText("gpt-4o");
    await expect(page.getByTestId("field-model").locator("td").nth(1)).toHaveText("gpt-4o-mini");
    await expect(page.getByTestId("field-tokens").getByTestId("verdict")).toHaveText("+8");
    await expect(page.getByTestId("field-cost").getByTestId("verdict")).toHaveText("−$0.0017");
    await expect(row(page, "a:plan").getByTestId("delta-cost")).toHaveText("−$0.0017");
    await expect(row(page, "a:plan").getByTestId("delta-tokens")).toHaveText("+8");
    await page.getByTestId("pair-tab-attributes").click();
    await expect(page.locator('[data-testid="diff-line"][data-op="remove"] .diff-text')).toHaveText('"prompt.version": "v7"');
    await expect(page.locator('[data-testid="diff-line"][data-op="add"] .diff-text')).toHaveText('"prompt.version": "v8"');

    // A long text with one changed line: the unchanged stretches are folded until asked for.
    await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a: pair.a, b: pair.b, row: "a:answer", tab: "output" }));
    await expect(page.locator('[data-testid="diff-line"][data-op="remove"] .diff-text')).toHaveText("Paragraph 20: the order left the warehouse and is on its way.");
    await expect(page.locator('[data-testid="diff-line"][data-op="add"] .diff-text')).toHaveText("Paragraph 20: the carrier is DHL and it arrives on Friday.");
    await expect(page.getByTestId("diff-line")).toHaveCount(8);
    await expect(page.getByTestId("diff-fold")).toHaveText(["⋯ 16 unchanged lines", "⋯ 17 unchanged lines"]);
    await snap("compare/text-diff-folded");
    await page.getByTestId("diff-fold").first().click();
    expect(param(page, "lines")).toBe("all");
    await expect(page.getByTestId("diff-line")).toHaveCount(41);
    await expect(page.getByTestId("diff-fold")).toHaveCount(0);
    await page.reload();
    await expect(page.getByTestId("diff-line")).toHaveCount(41);
    await page.getByTestId("text-diff-all").click();
    expect(param(page, "lines")).toBeNull();
    await expect(page.getByTestId("diff-line")).toHaveCount(8);
  });

  test("a payload over 1 MB is cut to its first 64 KB, and the page says so", async ({ page, snap }) => {
    await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a: pair.a, b: pair.b, row: "a:answer", tab: "input" }));
    // The two inputs differ only in their last character, far beyond the part that is shown.
    await expect(row(page, "a:answer").getByTestId("difference")).toContainText("input");
    const notes = page.getByTestId("text-diff-cut");
    await expect(notes).toHaveCount(2);
    // Measured as on the trace page: the bytes of the JSON as it was sent.
    const size = Buffer.byteLength(JSON.stringify({ context: `${HUGE_TEXT} A` }));
    expect(size).toBeGreaterThan(1_048_576);
    await expect(notes.nth(0)).toHaveText(`A's input is ${exactCount(size)} bytes of JSON (1.1 MB), more than 1 MB: only its first 64.0 KB are shown and compared.`);
    await expect(notes.nth(1)).toHaveText(`B's input is ${exactCount(size)} bytes of JSON (1.1 MB), more than 1 MB: only its first 64.0 KB are shown and compared.`);
    await expect(page.getByTestId("text-diff-summary")).toContainText("The part of the input that is shown is the same in A and B; they differ further on.");
    await expect(page.locator('[data-testid="diff-line"]:not([data-op="same"])')).toHaveCount(0);
    const drawn = await page.getByTestId("diff-lines").evaluate((element) => element.textContent?.length ?? 0);
    expect(drawn).toBeGreaterThan(60_000);
    expect(drawn).toBeLessThan(70_000);
    await snap("compare/large-payload-cut");
  });

  test("a span that finished against one that has not differs; no cost against a cost of zero does not", async ({ page, request, snap }) => {
    const stamp = Date.now();
    const ids = [`open-${stamp}-a`, `open-${stamp}-b`];
    await post(request, [
      span(ids[0] as string, "root", null, "job", 0, 5000),
      span(ids[0] as string, "call", "root", "call", 100, 900, { cost_usd: 0, tokens: { prompt: 0, completion: 0, total: 0 } }),
      span(ids[1] as string, "root", null, "job", 0, null),
      span(ids[1] as string, "call", "root", "call", 100, 900),
    ]);
    await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a: ids[0] as string, b: ids[1] as string, row: "a:root" }));
    // The root: finished after 5 s in A, still open in B. Timed when A's ended.
    await expect(row(page, "a:root")).toHaveAttribute("data-kind", "different");
    await expect(row(page, "a:root").getByTestId("difference")).toHaveText("first differencefinished");
    await expect(row(page, "a:root").getByTestId("side-b").getByTestId("cell-time")).toHaveText("not finished");
    await expect(page.getByTestId("first-difference")).toContainText("at 5.00 s");
    await expect(page.getByTestId("field-run-time")).toHaveAttribute("data-differs", "true");
    await expect(page.getByTestId("field-run-time").locator("td").nth(1)).toHaveText("not finished");
    await expect(page.getByTestId("field-run-time").getByTestId("verdict")).toHaveText("differs");
    await snap("compare/unfinished-against-finished");
    // The call: $0 and 0 tokens in A, none recorded in B: the same.
    await expect(row(page, "a:call")).toHaveAttribute("data-kind", "same");
    await row(page, "a:call").click();
    await expect(page.getByTestId("field-cost").locator("td").nth(0)).toHaveText("$0");
    await expect(page.getByTestId("field-cost").locator("td").nth(1)).toHaveText("–");
    await expect(page.getByTestId("field-cost").getByTestId("verdict")).toHaveText("same");
    await expect(page.getByTestId("field-tokens").getByTestId("verdict")).toHaveText("same");
    await remove(request, ids);
  });

  test("an extra call among calls of the same name has no partner, and the calls after it keep theirs", async ({ page, request, snap }) => {
    const stamp = Date.now();
    const ids = [`steps-${stamp}-a`, `steps-${stamp}-b`];
    const step = (traceId: string, id: string, at: number, question: string) => span(traceId, id, "root", "step", at, at + 50, { input: { question }, output: { answer: `to ${question}` } });
    await post(request, [
      span(ids[0] as string, "root", null, "agent", 0, 1000),
      step(ids[0] as string, "c1", 100, "q1"),
      step(ids[0] as string, "c2", 200, "q2"),
      step(ids[0] as string, "c3", 300, "q3"),
      span(ids[1] as string, "root", null, "agent", 0, 1000),
      step(ids[1] as string, "c1", 100, "q1"),
      step(ids[1] as string, "cX", 200, "new"),
      step(ids[1] as string, "c2", 300, "q2"),
      step(ids[1] as string, "c3", 400, "q3"),
    ]);
    await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a: ids[0] as string, b: ids[1] as string }));
    await expect(page.getByTestId("compare-row")).toHaveCount(5);
    await expect(page.getByTestId("count-different")).toHaveAttribute("data-count", "0");
    await expect(page.getByTestId("count-only-b")).toHaveAttribute("data-count", "1");
    await expect(page.getByTestId("count-same")).toHaveAttribute("data-count", "4");
    await expect(firstRow(page)).toHaveAttribute("data-row", "b:cX");
    await expect(page.getByTestId("first-difference")).toContainText("at 200 ms");
    // Each call of A with the call of B that did the same, one place further down from the extra one on.
    await expect(row(page, "a:c2")).toHaveAttribute("data-b", "c2");
    await expect(row(page, "a:c2").getByTestId("place")).toHaveText("#2 in A, #3 in B");
    await expect(row(page, "a:c3").getByTestId("place")).toHaveText("#3 in A, #4 in B");
    await expect(row(page, "b:cX").getByTestId("place")).toHaveText("#2");
    await row(page, "a:c2").click();
    await expect(page.getByTestId("pair-route")).toHaveText("agent › step #2 in A · agent › step #3 in B");
    await snap("compare/extra-call-among-like-named");
    await remove(request, ids);
  });

  test("a payload under 1 MB is shown whole, however long it is when indented", async ({ page, request }) => {
    // 40,000 small objects: about 0.8 MB as sent, about 1.5 MB once indented for reading.
    const stamp = Date.now();
    const ids = [`mid-${stamp}-a`, `mid-${stamp}-b`];
    const items = (last: string) => Array.from({ length: 40_000 }, (_, index) => ({ i: index, v: index === 39_999 ? last : "x" }));
    const sent = Buffer.byteLength(JSON.stringify(items("x")));
    expect(sent).toBeLessThan(1_048_576);
    expect(Buffer.byteLength(JSON.stringify(items("x"), null, 2))).toBeGreaterThan(1_048_576);
    await post(request, [span(ids[0] as string, "root", null, "job", 0, 100, { input: items("x") }), span(ids[1] as string, "root", null, "job", 0, 100, { input: items("y") })]);
    await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a: ids[0] as string, b: ids[1] as string, row: "a:root", tab: "input" }));
    await expect(page.getByTestId("text-diff-cut")).toHaveCount(0);
    // The one changed line, at the very end, is found.
    await expect(page.locator('[data-testid="diff-line"][data-op="remove"] .diff-text')).toHaveText('"v": "x"');
    await expect(page.locator('[data-testid="diff-line"][data-op="add"] .diff-text')).toHaveText('"v": "y"');
    await page.getByTestId("pair-tab-fields").click();
    await expect(page.getByTestId("field-input").locator("td").nth(0)).toHaveText(`JSON, ${(sent / 1024).toFixed(1)} KB`);
    await remove(request, ids);
  });

  test("spans whose parent was not received sit under their own heading and pair only with each other", async ({ page, request, snap }) => {
    const want = await expected(request, "acme", CRAFTED_NAMESPACE, pair.a, pair.b);
    await page.setViewportSize({ width: 1440, height: 1100 });
    await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a: pair.a, b: pair.b }));
    const heading = page.getByTestId("compare-orphans-heading");
    await expect(heading).toBeVisible();
    await expect(heading).toContainText("Parent not received");
    // Counted as on the trace page: the top spans of the group, not what hangs below them.
    await expect(heading).toContainText("1 span in A, 2 in B");
    await expect(heading).toContainText("compared only with each other");
    await expect(page.getByTestId("compare-row")).toHaveCount(want.rows.length);
    // After the heading: the orphan both have (with its child), and the one only B has.
    const below = await page.getByTestId("compare-row").evaluateAll((rows, top) => rows.filter((element) => element.getBoundingClientRect().top > top).map((element) => `${element.getAttribute("data-row")} ${element.getAttribute("data-kind")}`), (await heading.boundingBox())?.y ?? 0);
    expect(below.sort()).toEqual(["a:callback same", "a:callback-child same", "b:stray onlyB"]);
    await row(page, "a:callback-child").click();
    await expect(page.getByTestId("pair-route")).toHaveText("(parent not received) › late-callback › notify");
    // What the first difference is here: the model of "plan", decided when it started.
    await expect(firstRow(page)).toHaveAttribute("data-row", "a:plan");
    await expect(page.getByTestId("first-difference")).toContainText("plan");
    await expect(page.getByTestId("first-difference")).toContainText("at 100 ms");
    await snap("compare/parent-not-received");
  });
});

test.describe("choosing the traces", () => {
  test("with only A in the address, the page asks for B", async ({ page, state, snap }) => {
    const corpus = state.corpora.twins;
    const twin = corpus.twins[1] as TwinGroup;
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId }));
    await expect(page.getByTestId("compare-pick")).toBeVisible();
    await expect(page.getByTestId("compare-pick")).toContainText(`Which trace to compare ${twin.baselineTraceId} with?`);
    await expect(page.getByTestId("pick-a")).toHaveValue(twin.baselineTraceId);
    await expect(page.getByTestId("pick-b")).toBeFocused();
    await expect(page.getByTestId("pick-go")).toBeDisabled();
    await snap("compare/pick-second-trace");
    await page.getByTestId("pick-b").fill(`  ${twin.failingTraceId} `);
    await page.getByTestId("pick-b").press("Enter");
    await expect(firstRow(page)).toHaveAttribute("data-b", twin.failingSpanId);
    expect(param(page, "a")).toBe(twin.baselineTraceId);
    expect(param(page, "b")).toBe(twin.failingTraceId);
    // Back returns to the question.
    await page.goBack();
    await expect(page.getByTestId("compare-pick")).toBeVisible();
  });

  test("with no trace in the address it asks for both; the pencil changes one; Swap turns them round", async ({ page, state, snap }) => {
    const corpus = state.corpora.twins;
    const twin = corpus.twins[1] as TwinGroup;
    await page.goto(compareUrl(corpus.tenant, corpus.namespace));
    await expect(page.getByTestId("compare-pick")).toContainText("Which two traces?");
    await expect(page.getByTestId("compare-swap")).toHaveCount(0);
    await snap("compare/pick-both");
    await page.getByTestId("pick-a").fill(twin.baselineTraceId);
    await page.getByTestId("pick-b").fill(twin.retryTraceId);
    await page.getByTestId("pick-go").click();
    await expect(firstRow(page)).toHaveAttribute("data-b", twin.retrySpanId);

    await page.getByTestId("change-b").click();
    await expect(page.getByTestId("pick-a")).toHaveValue(twin.baselineTraceId);
    await expect(page.getByTestId("pick-b")).toHaveValue("");
    await page.getByTestId("pick-b").fill(twin.failingTraceId);
    await page.getByTestId("pick-go").click();
    await expect(firstRow(page)).toHaveAttribute("data-b", twin.failingSpanId);

    // Swapped: the failing twin is A now, its failing span is still the first difference, and what A lacked B lacks.
    const onlyA = Number(await page.getByTestId("count-only-a").getAttribute("data-count"));
    expect(onlyA).toBeGreaterThan(0);
    await page.getByTestId("compare-swap").click();
    expect(param(page, "a")).toBe(twin.failingTraceId);
    expect(param(page, "b")).toBe(twin.baselineTraceId);
    await expect(page.getByTestId("open-a")).toHaveText(twin.failingTraceId);
    await expect(firstRow(page)).toHaveAttribute("data-a", twin.failingSpanId);
    await expect(page.getByTestId("count-only-b")).toHaveAttribute("data-count", String(onlyA));
    await expect(page.getByTestId("count-only-a")).toHaveAttribute("data-count", "0");
  });

  test("a trace that does not exist, and a server error, are said for the side they concern", async ({ page, state, snap, pageIssues }) => {
    // The browser logs the 404 it is about to get.
    pageIssues.allow("/no-such-trace");
    const corpus = state.corpora.twins;
    const twin = corpus.twins[1] as TwinGroup;
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: "no-such-trace" }));
    const panel = page.getByTestId("compare-error-b");
    await expect(panel).toBeVisible();
    await expect(panel).toContainText("no-such-trace");
    await expect(page.getByTestId("compare-error-a")).toHaveCount(0);
    await expect(page.getByTestId("compare-rows")).toHaveCount(0);
    await snap("compare/trace-b-not-found");
    await page.getByTestId("compare-change-b").click();
    await expect(page.getByTestId("pick-a")).toHaveValue(twin.baselineTraceId);
    await expect(page.getByTestId("pick-b")).toHaveValue("");

    // A failing server: an error with Retry, and the comparison once it answers.
    await failApi(page, { match: `**/v1/traces/${corpus.tenant}/${corpus.namespace}/${twin.failingTraceId}`, status: 500, times: 4 });
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.failingTraceId, b: twin.baselineTraceId }));
    await expect(page.getByTestId("compare-error-a")).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId("compare-error-b")).toHaveCount(0);
    await snap("compare/trace-a-server-error");
    await expect(async () => {
      await page.getByTestId("compare-error-a").getByTestId("retry").click();
      await expect(firstRow(page)).toBeVisible({ timeout: 3000 });
    }).toPass({ timeout: 30_000 });
  });

  test("while the traces load the page says so", async ({ page, state, snap }) => {
    const corpus = state.corpora.twins;
    const twin = corpus.twins[1] as TwinGroup;
    const hold = await holdApi(page, { match: `**/v1/traces/${corpus.tenant}/${corpus.namespace}/${twin.failingTraceId}` });
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId }));
    await expect(page.getByTestId("compare-loading")).toBeVisible();
    await snap("compare/loading");
    hold.release();
    await expect(firstRow(page)).toBeVisible();
  });
});

test.describe("from the trace page and back", () => {
  test("Compare with… on a trace opens the comparison at the first difference; its links open each trace with the span selected", async ({ page, state, request, snap }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    // From results narrowed by a text and to the minute the group started in, to the baseline's trace page.
    const started = Date.parse((await spansOf(request, corpus.tenant, corpus.namespace, twin.baselineTraceId)).find((one) => one.parent_span_id === null)?.start_time ?? "");
    const from = new Date(started - 1000).toISOString();
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: twin.failingSpanName, from, to: new Date(started + 60_000).toISOString() }));
    expect(await resultCount(page)).toBeLessThan(20);
    await page.locator(`[data-testid="result-row"][data-trace-id=${JSON.stringify(twin.baselineTraceId)}]`).click();
    await expect(page.getByTestId("trace-title")).toHaveText(twin.baselineTraceId);

    // "Compare with…": the failing twin, typed into the picker.
    await page.getByTestId("compare-with").click();
    const picker = page.getByTestId("compare-picker");
    // The failing twin is among those results: narrowed by typing, picked from the list.
    await picker.getByTestId("compare-input").fill("-fail");
    await picker.locator(`[data-testid="compare-pick"][data-trace-id=${JSON.stringify(twin.failingTraceId)}]`).click();

    // The comparison: this trace is A, the picked one B, and the failing step is marked and in view.
    await expect(page.getByTestId("compare-page")).toBeVisible();
    expect(param(page, "a")).toBe(twin.baselineTraceId);
    expect(param(page, "b")).toBe(twin.failingTraceId);
    await expect(page.getByTestId("open-a")).toHaveText(twin.baselineTraceId);
    await expect(page.getByTestId("open-b")).toHaveText(twin.failingTraceId);
    await expect(firstRow(page)).toHaveAttribute("data-b", twin.failingSpanId);
    await expect(firstRow(page)).toBeInViewport({ ratio: 1 });
    await expect(page.getByTestId("first-difference")).toContainText(twin.failingSpanName);
    await snap("compare/from-compare-with");

    // The failing span of B, opened on its own trace page: that trace, that span selected and in view.
    await page.getByTestId("first-difference").click();
    await page.getByTestId("open-span-b").click();
    await expect(page.getByTestId("trace-title")).toHaveText(twin.failingTraceId);
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", twin.failingSpanId);
    await expect(page.locator(`[data-testid="span-row"][data-span-id=${JSON.stringify(twin.failingSpanId)}]`)).toBeInViewport();
    await expect(page.getByTestId("span-detail")).toContainText(twin.failingError);
    // Back: the comparison as it was left, the same row selected.
    await page.goBack();
    await expect(page.locator('[data-testid="compare-row"].selected')).toHaveAttribute("data-b", twin.failingSpanId);
    await page.getByTestId("open-span-a").click();
    await expect(page.getByTestId("trace-title")).toHaveText(twin.baselineTraceId);
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", twin.failingSpanId);
    await page.goBack();

    // A trace as a whole, and "Compare with…" again from there, the other way round.
    await page.getByTestId("open-b").click();
    await expect(page.getByTestId("trace-title")).toHaveText(twin.failingTraceId);
    await page.getByTestId("compare-with").click();
    await page.getByTestId("compare-picker").getByTestId("compare-input").fill(twin.retryTraceId);
    await page.keyboard.press("Enter");
    await expect(page.getByTestId("open-a")).toHaveText(twin.failingTraceId);
    await expect(page.getByTestId("open-b")).toHaveText(twin.retryTraceId);
    await expect(firstRow(page)).toBeInViewport({ ratio: 1 });

    // "Results" leads back to the results the first trace was opened from.
    await page.getByTestId("back-to-results").click();
    await expect(page.getByTestId("search-page")).toBeVisible();
    expect(param(page, "q")).toBe(twin.failingSpanName);
    expect(param(page, "from")).toBe(from);
    await expect(page.locator(`[data-testid="result-row"][data-trace-id=${JSON.stringify(twin.baselineTraceId)}]`)).toBeVisible();
  });

  test("a trace id that looks like a number arrives as the same text", async ({ page, request }) => {
    // Two traces whose ids read as numbers (1795555000937 and 1795555000937e0): the router quotes such ids in the address.
    const stamp = Date.now();
    const other = `${stamp}e0`;
    const ids = [`${stamp}`, other];
    await post(request, ids.flatMap((id) => [span(id, "root", null, "numbered", 0, 100), span(id, "step", "root", id === other ? "other-step" : "step", 10, 20)]));
    await page.goto(`/ui/t/acme/${CRAFTED_NAMESPACE}/trace/${stamp}`);
    await expect(page.getByTestId("trace-title")).toHaveText(String(stamp));
    await page.getByTestId("compare-with").click();
    await page.getByTestId("compare-picker").getByTestId("compare-input").fill(other);
    await page.getByTestId("compare-picker").getByTestId("compare-go").click();
    await expect(page.getByTestId("open-a")).toHaveText(String(stamp));
    await expect(page.getByTestId("open-b")).toHaveText(other);
    await expect(page.getByTestId("count-only-a")).toHaveAttribute("data-count", "1");
    await expect(page.getByTestId("count-only-b")).toHaveAttribute("data-count", "1");
    await page.reload();
    await expect(page.getByTestId("open-b")).toHaveText(other);
    expect(JSON.parse(param(page, "a") ?? "null")).toBe(String(stamp));
    await page.getByTestId("open-a").click();
    await expect(page.getByTestId("trace-title")).toHaveText(String(stamp));
    await remove(request, ids);
  });
});

test.describe("large traces", () => {
  test("two traces of 2,001 spans: quick to show, opened at a first difference 1,600 rows down, smooth to scroll", async ({ page, request, snap }, testInfo) => {
    test.setTimeout(180_000);
    const stamp = Date.now();
    const a = `large-${stamp}-a`;
    const b = `large-${stamp}-b`;
    const first = largeTrace(a);
    // B: one call far down fails, its agent and the root with it; the calls after it in that agent never happen; one agent has an extra call.
    const second = largeTrace(b, (id, value) => {
      if (id === LARGE_FAILED) return { ...value, status: "error", error: "fetch-page: HTTP 503", output: null, end_time: new Date(Date.parse(value.start_time) + 40).toISOString() };
      if (id.startsWith("agent-31-call-") && id > LARGE_FAILED) return null;
      if (id === "agent-31") return { ...value, status: "error", error: `child span ${LARGE_FAILED} failed` };
      if (id === "root") return { ...value, status: "error", error: "fetch-page: HTTP 503" };
      return value;
    });
    second.push(span(b, "agent-35-extra", "agent-35", "fetch-page", 350_000 + 9_850, 350_000 + 9_890, { input: { shard: 35, page: 49 }, output: { ok: true, bytes: 1 } }));
    expect(first).toHaveLength(2001);
    await post(request, [...first, ...second]);
    const want = await expected(request, "acme", CRAFTED_NAMESPACE, a, b);
    expect(want.rows[want.first]?.b?.span.span_id).toBe(LARGE_FAILED);
    expect(want.first).toBeGreaterThan(1500);

    // From the start of navigation to the rows being drawn, three times, as the page reports it.
    await page.addInitScript(() => {
      const seen = () => {
        const view = window as unknown as { rowsDrawnAt?: number };
        if (view.rowsDrawnAt === undefined && document.querySelector('[data-testid="compare-row"]')) view.rowsDrawnAt = performance.now();
      };
      new MutationObserver(seen).observe(document, { childList: true, subtree: true });
    });
    const times: number[] = [];
    for (let round = 0; round < 3; round += 1) {
      await page.goto(compareUrl("acme", CRAFTED_NAMESPACE, { a, b }));
      await expect(firstRow(page)).toBeInViewport({ ratio: 1 });
      times.push(Math.round(await page.evaluate(() => (window as unknown as { rowsDrawnAt: number }).rowsDrawnAt)));
    }
    // In this process, for the record: the comparison alone.
    const started = performance.now();
    compareTraces(await spansOf(request, "acme", CRAFTED_NAMESPACE, a), await spansOf(request, "acme", CRAFTED_NAMESPACE, b));
    testInfo.annotations.push({ type: "timing", description: `two 2,001-span traces, navigation start to rows drawn: ${times.join(", ")} ms; fetching both and comparing them outside the browser: ${Math.round(performance.now() - started)} ms` });
    console.log(`[compare] two 2,001-span traces, navigation start to rows drawn: ${times.join(", ")} ms`);
    // Generous for a busy machine; the measured times are in the README.
    expect(Math.min(...times)).toBeLessThan(3000);

    // It opened at the first difference, far down, with only the rows near it in the page.
    await expect(firstRow(page)).toHaveAttribute("data-b", LARGE_FAILED);
    expect(Number(await firstRow(page).getAttribute("data-line"))).toBe(want.first);
    expect(await page.getByTestId("compare-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    await expect(page.getByTestId("count-only-a")).toHaveAttribute("data-count", "28");
    await expect(page.getByTestId("count-only-b")).toHaveAttribute("data-count", "1");
    await expect(page.getByTestId("count-different")).toHaveAttribute("data-count", "3");
    await snap("compare/large-first-difference");

    // Interactive: a click selects, and the position is in the address.
    await firstRow(page).click();
    await expect(page.getByTestId("pair-kind")).toHaveText("differs: status, error, output");
    await page.getByTestId("pair-close").click();
    const scroller = page.getByTestId("compare-scroll");
    const measured = await expectSmoothScroll(scroller, async () => {
      expect(await page.getByTestId("compare-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    });
    testInfo.annotations.push({ type: "scrolling", description: measured });
    await scroller.evaluate((element) => element.scrollTo(0, 700 * 30));
    await expect.poll(() => param(page, "scroll")).toBe("700");
    await page.reload();
    await expect(page.locator('[data-testid="compare-row"][data-line="700"]')).toBeInViewport();
    await expect(firstRow(page)).toHaveCount(0);
    // Only differences: the 32 rows that differ and the one unchanged agent above the extra call, out of 2,002.
    await page.setViewportSize({ width: 1440, height: 1500 });
    await page.getByTestId("show-diff").click();
    expect(differenceRows(want.rows)).toHaveLength(want.counts.different + want.counts.onlyA + want.counts.onlyB + 1);
    await expect(page.getByTestId("compare-row")).toHaveCount(differenceRows(want.rows).length);
    expect(param(page, "scroll")).toBeNull();
    await remove(request, [a, b]);
  });

  test("the 5,000-span trace against itself", async ({ page, state }, testInfo) => {
    test.setTimeout(120_000);
    const { tenant, namespace, big } = state.corpora.edge;
    await page.addInitScript(() => {
      const seen = () => {
        const view = window as unknown as { rowsDrawnAt?: number };
        if (view.rowsDrawnAt === undefined && document.querySelector('[data-testid="compare-row"]')) view.rowsDrawnAt = performance.now();
      };
      new MutationObserver(seen).observe(document, { childList: true, subtree: true });
    });
    const times: number[] = [];
    for (let round = 0; round < 3; round += 1) {
      await page.goto(compareUrl(tenant, namespace, { a: big.traceId, b: big.traceId }));
      await expect(page.getByTestId("count-same")).toHaveAttribute("data-count", String(big.spans));
      times.push(Math.round(await page.evaluate(() => (window as unknown as { rowsDrawnAt: number }).rowsDrawnAt)));
    }
    testInfo.annotations.push({ type: "timing", description: `5,000-span trace against itself, navigation start to rows drawn: ${times.join(", ")} ms` });
    console.log(`[compare] 5,000-span trace against itself, navigation start to rows drawn: ${times.join(", ")} ms`);
    expect(Math.min(...times)).toBeLessThan(4000);
    expect(await page.getByTestId("compare-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    await expect(page.locator('[data-testid="compare-row"][data-line="0"]')).toBeInViewport();
    const measured = await expectSmoothScroll(page.getByTestId("compare-scroll"), async () => {
      expect(await page.getByTestId("compare-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    });
    testInfo.annotations.push({ type: "scrolling", description: measured });
  });
});

test.describe("awkward traces", () => {
  test("ids made of URL syntax: ticked, compared, a row selected, reloaded", async ({ page, state, snap }) => {
    // The odd corpus has a server of its own: full addresses.
    const odd = state.odd;
    const { tenant, namespace, traceId } = odd.urlSyntax.plainCopy;
    await page.goto(odd.baseUrl + searchUrl(tenant, namespace));
    await resultCount(page);
    const box = (id: string) => page.locator(`[data-testid="row-tick"][data-trace-id=${JSON.stringify(id)}] input`);
    await box(traceId).scrollIntoViewIfNeeded();
    await box(traceId).check();
    await box(odd.deep.traceId).scrollIntoViewIfNeeded();
    await box(odd.deep.traceId).check();
    await page.getByTestId("compare-go").click();
    await expect(page.getByTestId("open-a")).toHaveText(traceId);
    await expect(page.getByTestId("open-b")).toHaveText(odd.deep.traceId);
    expect(param(page, "a")).toBe(traceId);
    await expect(page.getByTestId("compare-row").first()).toBeVisible();
    // Nothing of the two is alike: every span is on one side only.
    await expect(page.getByTestId("count-same")).toHaveAttribute("data-count", "0");
    await expect(page.getByTestId("count-only-a")).toHaveAttribute("data-count", String(odd.urlSyntax.spans));
    await expect(page.getByTestId("count-only-b")).toHaveAttribute("data-count", String(odd.deep.spans));

    // Every awkward span id can be selected, and its link brings it back.
    await page.goto(compareUrl(tenant, namespace, { a: traceId, b: traceId }, odd.baseUrl));
    for (const one of odd.urlSyntax.spanIds.slice(0, 8)) {
      const line = page.locator(`[data-testid="compare-row"][data-a=${JSON.stringify(one.id)}]`);
      await line.scrollIntoViewIfNeeded();
      await line.click();
      await expect(page.getByTestId("field-span-id").locator("td").nth(0).locator("code")).toHaveText(one.id);
      expect(param(page, "row")).toBe(`a:${one.id}`);
      await page.reload();
      await expect(page.getByTestId("field-span-id").locator("td").nth(0).locator("code"), `reloaded with span ${one.id}`).toHaveText(one.id);
    }
    await snap("compare/awkward-ids");
  });

  test("names that look like markup are drawn as text; a chain 80 levels deep keeps its names readable", async ({ page, browser, state, snap }) => {
    const { tenant, namespace, html } = state.corpora.edge;
    await page.goto(compareUrl(tenant, namespace, { a: html.traceId, b: html.traceId }));
    await expect(page.locator(`[data-testid="compare-row"][data-a=${JSON.stringify(html.spanId)}] .name-text`)).toHaveText(html.spanName);
    expect(await page.evaluate((name) => (window as unknown as Record<string, unknown>)[name], html.xssGlobal)).toBeUndefined();
    await expect(page.locator(".compare-rows b")).toHaveCount(0);

    const odd = state.odd;
    const context = await browser.newContext({ baseURL: odd.baseUrl });
    const deep = await context.newPage();
    await deep.goto(compareUrl(odd.main.tenant, odd.main.namespace, { a: odd.deep.traceId, b: odd.deep.traceId, row: `a:${odd.deep.deepestSpanId}` }));
    const last = deep.locator('[data-testid="compare-row"].selected');
    await expect(last).toBeInViewport({ ratio: 1 });
    await expect(last.locator(".depth-mark")).toHaveText(String(odd.deep.depth - 1));
    // The name is still readable at that depth.
    expect((await last.locator(".name-text").boundingBox())?.width ?? 0).toBeGreaterThan(30);
    await context.close();
    await snap("compare/markup-names");
  });

  test("a narrow window scrolls the columns sideways instead of squeezing them", async ({ page, state, snap }) => {
    const corpus = state.corpora.twins;
    const twin = someTwins(state)[0] as TwinGroup;
    await page.setViewportSize({ width: 1000, height: 800 });
    await page.goto(compareUrl(corpus.tenant, corpus.namespace, { a: twin.baselineTraceId, b: twin.failingTraceId }));
    await firstRow(page).click();
    await expect(page.getByTestId("pair-detail")).toBeVisible();
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
    expect(overflow).toBeLessThanOrEqual(0);
    const rows = page.getByTestId("compare-rows");
    expect(await rows.evaluate((element) => element.scrollWidth > element.clientWidth)).toBe(true);
    // Without scrolling sideways: the span's name and what differs.
    await expect(firstRow(page).locator(".name-text")).toBeInViewport({ ratio: 1 });
    await expect(firstRow(page).getByTestId("first-mark")).toBeInViewport({ ratio: 1 });
    await expect(firstRow(page).getByTestId("difference")).toBeInViewport({ ratio: 1 });
    await snap("compare/narrow-window");
  });
});
