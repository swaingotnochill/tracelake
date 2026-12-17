// The results table: sorting by each column both ways, loading further pages
// by cursor while scrolling, the total ("10,000+" past the server's count
// limit), free text with AND, OR and quotes, and highlighted matches. Orders
// and totals are checked against the oracle (the corpus's own spans).
import type { Page, Response } from "@playwright/test";
import { expect, holdApi, test } from "./fixtures";
import { expectedSearch } from "./harness/expected";
import type { SearchBody } from "./harness/oracle";
import { SEARCH_TIMEOUT_MS, expectResultCount, expectSmoothScroll, exact, firstTraceIds, resultTotal, scrollToEnd, searchBodies, searchUrl } from "./ui-helpers";

const FIRST_ROWS = 15;
/** Rows that can be in the page at once: what fits on screen plus the overscan. */
const MAX_RENDERED_ROWS = 70;
/** Traces per request, as the viewer asks for them. */
const PAGE_SIZE = 200;

type SortBy = "date" | "duration" | "cost" | "tokens" | "errors" | "score";

async function expectOrder(page: Page, body: SearchBody): Promise<void> {
  const expected = expectedSearch("prod", body);
  await expect(async () => expect(await firstTraceIds(page, FIRST_ROWS)).toEqual(expected.ids.slice(0, FIRST_ROWS))).toPass({ timeout: SEARCH_TIMEOUT_MS });
}

test.describe("sorting", () => {
  const COLUMNS: { by: SortBy; cell?: string }[] = [{ by: "date" }, { by: "duration", cell: "cell-duration" }, { by: "cost", cell: "cell-cost" }, { by: "tokens", cell: "cell-tokens" }, { by: "errors", cell: "cell-errors" }, { by: "score", cell: "cell-score" }];

  for (const { by, cell } of COLUMNS) {
    test(`clicking ${by} sorts by it, and clicking again flips the order`, async ({ page, state, snap }) => {
      const corpus = state.corpora.prod;
      const bodies = searchBodies(page);
      await page.goto(searchUrl(corpus.tenant, corpus.namespace));
      await expectResultCount(page, corpus.traces);
      const header = page.getByTestId(`sort-${by}`);
      const cellOf = page.getByRole("columnheader").filter({ has: header });
      // Date is the default: newest first. Any other column starts with the largest value.
      const first = by === "date" ? "asc" : "desc";
      const second = first === "asc" ? "desc" : "asc";
      for (const order of [first, second] as const) {
        await header.click();
        await expect(header).toHaveAttribute("data-sorted", order);
        await expect(cellOf).toHaveAttribute("aria-sort", order === "asc" ? "ascending" : "descending");
        const params = new URL(page.url()).searchParams;
        expect(params.get("sort")).toBe(by === "date" ? null : by);
        expect(params.get("order")).toBe(order === "asc" ? "asc" : null);
        await expectOrder(page, { sort: { by, order } });
        // The request carried the sort (an order seen before comes from the cache).
        expect(bodies.some((body) => JSON.stringify(body.sort) === JSON.stringify({ by, order }))).toBe(true);
        if (cell) {
          // The column's own values are in order on screen, empty ones last.
          const values = await page.getByTestId(cell).evaluateAll((cells) => cells.map((item) => item.getAttribute("data-value") ?? ""));
          const present = values.filter((value) => value !== "").map(Number);
          const sorted = [...present].sort((left, right) => (order === "asc" ? left - right : right - left));
          expect(present).toEqual(sorted);
        }
        await snap(`search/sort-${by}-${order}`);
      }
      // Only one column is sorted at a time.
      await expect(page.locator('[role="columnheader"][aria-sort="ascending"], [role="columnheader"][aria-sort="descending"]')).toHaveCount(1);
    });
  }

  test("the score column shows, and sorts by, one chosen score name", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    await page.getByTestId("sort-score-name").selectOption("helpfulness");
    await expect(page).toHaveURL(/sort=score&sname=helpfulness/);
    await expectOrder(page, { sort: { by: "score", order: "desc", score_name: "helpfulness" } });
    const expected = expectedSearch("prod", { sort: { by: "score", order: "desc", score_name: "helpfulness" } });
    const shown = await page.getByTestId("cell-score").evaluateAll((cells) => cells.slice(0, 10).map((item) => Number(item.getAttribute("data-value"))));
    const wanted = expected.traces.slice(0, 10).map((trace) => Math.max(...trace.row.scores.filter((score) => score.name === "helpfulness").map((score) => score.max)));
    expect(shown).toEqual(wanted);
    await snap("search/sort-score-helpfulness");
    await page.getByTestId("sort-score").click();
    await expect(page).toHaveURL(/order=asc/);
    await expectOrder(page, { sort: { by: "score", order: "asc", score_name: "helpfulness" } });
    await page.reload();
    await expect(page.getByTestId("sort-score-name")).toHaveValue("helpfulness");
    await expectOrder(page, { sort: { by: "score", order: "asc", score_name: "helpfulness" } });
  });

  test("traces without a value come last in both orders", async ({ page, state }) => {
    const corpus = state.corpora.prod;
    for (const order of ["desc", "asc"] as const) {
      await page.goto(searchUrl(corpus.tenant, corpus.namespace, { sort: "cost", ...(order === "asc" ? { order } : {}) }));
      const expected = expectedSearch("prod", { sort: { by: "cost", order } });
      const withoutCost = expected.traces.filter((trace) => trace.row.cost_usd === null).length;
      expect(withoutCost).toBeGreaterThan(0);
      await expectResultCount(page, corpus.traces);
      const ids = await scrollToEnd(page);
      expect(ids).toEqual(expected.ids);
      expect(ids.slice(-withoutCost)).toEqual(expected.traces.filter((trace) => trace.row.cost_usd === null).map((trace) => trace.row.trace_id));
    }
  });
});

test.describe("infinite scroll", () => {
  test("pages load by cursor while scrolling, without repeats or gaps, to the very end", async ({ page, state, snap }) => {
    // Scrolling through 10,060 rows a screen at a time; minutes on a machine busy with other work.
    test.setTimeout(480_000);
    const corpus = state.corpora.synthetic;
    const expected = expectedSearch("synthetic", {});
    expect(expected.capped).toBe(true);
    const sent = searchBodies(page);
    const answers: { cursor: unknown; next: string | null; count: number }[] = [];
    page.on("response", (response: Response) => {
      if (new URL(response.url()).pathname !== "/v1/traces/search") return;
      void response.json().then((body: { next_cursor: string | null; traces: unknown[] }) => {
        const request = response.request().postDataJSON() as { cursor?: string };
        answers.push({ cursor: request.cursor, next: body.next_cursor, count: body.traces.length });
      });
    });
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);
    await expect(page.getByTestId("results-count")).toHaveText("10,000+");
    await expect(page.getByTestId("results-loaded")).toContainText(`${PAGE_SIZE} loaded`);

    // A page on its way: the rows loaded so far stay, with "Loading more…" under them,
    // also once the scrolled position has reached the address.
    const hold = await holdApi(page, { match: "**/v1/traces/search" });
    await page.getByTestId("results-scroll").evaluate((element) => element.scrollTo(0, element.scrollHeight));
    await expect(page.getByTestId("results-more")).toBeVisible();
    await expect.poll(() => Number(new URL(page.url()).searchParams.get("top"))).toBeGreaterThan(PAGE_SIZE - 30);
    await page.waitForTimeout(500);
    await expect(page.getByTestId("results-more")).toBeVisible();
    await expect(page.locator(`[data-testid="result-row"][data-index="${PAGE_SIZE - 1}"]`)).toBeVisible();
    await expect(page.getByTestId("results-loading")).toHaveCount(0);
    await snap("search/infinite-scroll-loading-more");
    hold.release();
    await expect(page.locator(`[data-testid="result-row"][data-index="${PAGE_SIZE}"]`)).toBeAttached();

    const started = Date.now();
    const ids = await scrollToEnd(page, 400_000);
    test.info().annotations.push({ type: "timing", description: `scrolled through ${exact(ids.length)} rows in ${((Date.now() - started) / 1000).toFixed(0)} s` });
    expect(ids.length).toBe(corpus.traces);
    expect(new Set(ids).size, "no trace is listed twice").toBe(ids.length);
    expect(ids).toEqual(expected.ids);
    expect(await page.getByTestId("result-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    await expect(page.getByTestId("results-end")).toContainText(`${exact(corpus.traces)} traces`);
    await expect(page.getByTestId("results-loaded")).toHaveText(`· all ${exact(corpus.traces)} loaded`);
    await snap("search/infinite-scroll-end");

    // Every page after the first asked with the cursor the page before it handed out; the last one hands out none.
    await expect.poll(() => answers.length).toBe(Math.ceil(corpus.traces / PAGE_SIZE));
    const byCursor = new Map(answers.map((answer) => [answer.cursor ?? null, answer]));
    let cursor: string | null = null;
    let pages = 0;
    do {
      const answer = byCursor.get(cursor);
      if (!answer) throw new Error(`no page was asked for with cursor ${String(cursor)}`);
      pages += 1;
      cursor = answer.next;
    } while (cursor !== null);
    expect(pages).toBe(answers.length);
    expect(sent.every((body) => body.limit === PAGE_SIZE)).toBe(true);

    // All rows loaded: scrolling the whole list stays smooth and keeps only a screenful in the page.
    const measured = await expectSmoothScroll(page.getByTestId("results-scroll"), async () => expect(await page.getByTestId("result-row").count()).toBeLessThan(MAX_RENDERED_ROWS));
    test.info().annotations.push({ type: "timing", description: `scroll runs over ${exact(corpus.traces)} rows: ${measured}` });
  });

  test("a failed page can be retried where the list ends", async ({ page, pageIssues, state }) => {
    const corpus = state.corpora.prod;
    pageIssues.allow("503 (Service Unavailable)");
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    await page.route("**/v1/traces/search", async (route) => {
      const body = route.request().postDataJSON() as { cursor?: string };
      if (body.cursor) await route.fulfill({ status: 503, contentType: "application/json", body: JSON.stringify({ error: "service unavailable" }) });
      else await route.fallback();
    });
    await page.getByTestId("results-scroll").evaluate((element) => element.scrollTo(0, element.scrollHeight));
    await expect(page.getByTestId("results-more-failed")).toBeVisible();
    await expect(page.getByTestId("result-row").first()).toBeVisible();
    await page.unroute("**/v1/traces/search");
    await page.getByTestId("results-more-retry").click();
    const ids = await scrollToEnd(page);
    expect(ids).toEqual(expectedSearch("prod", {}).ids);
  });
});

test.describe("totals", () => {
  test("exact up to 10,000, and 10,000+ past it", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    const capped = await resultTotal(page);
    expect(capped).toEqual({ total: 10_000, capped: true, text: "10,000+" });
    await expect(page.getByTestId("results-summary")).toContainText("10,000+ traces");
    await snap("search/total-10000-plus");

    const body: SearchBody = { status: ["error"] };
    const expected = expectedSearch("synthetic", body);
    expect(expected.capped).toBe(false);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error" }));
    await expectResultCount(page, expected.total);
    await expect(page.getByTestId("results-summary")).toContainText(`${exact(expected.total)} traces`);
    await snap("search/total-exact");
  });
});

test.describe("free text", () => {
  const CASES: { typed: string; query: string }[] = [
    { typed: "refund policy", query: "refund AND policy" },
    { typed: "refund AND billing", query: "refund AND billing" },
    { typed: "refund OR invoice", query: "refund OR invoice" },
    { typed: "refund billing OR warranty", query: "(refund AND billing) OR warranty" },
    { typed: "refund (billing OR warranty)", query: "refund AND (billing OR warranty)" },
    { typed: "refund -policy", query: "refund AND NOT policy" },
    { typed: "refund NOT (policy OR billing)", query: "refund AND NOT (policy OR billing)" },
    { typed: '-"order status"', query: '* AND NOT "order status"' },
    { typed: "(refund policy", query: "refund AND policy" },
    { typed: '"order status"', query: '"order status"' },
    { typed: '"status order"', query: '"status order"' },
  ];

  test("words are AND-ed, OR, AND, NOT, -word and brackets are honoured, quotes keep words together", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    const bodies = searchBodies(page);
    const totals: Record<string, number> = {};
    for (const item of CASES) {
      await page.getByTestId("filter-text").fill(item.typed);
      await expect.poll(() => bodies.at(-1)?.text_query).toBe(item.query);
      const expected = expectedSearch("prod", { text_query: item.query });
      await expectResultCount(page, expected.total);
      expect(await firstTraceIds(page, FIRST_ROWS)).toEqual(expected.ids.slice(0, FIRST_ROWS));
      totals[item.typed] = expected.total;
    }
    // The operators change the answer the way they should.
    expect(totals["refund OR invoice"]).toBeGreaterThanOrEqual(totals["refund policy"] ?? 0);
    expect(totals['"order status"']).toBeGreaterThan(0);
    expect((totals["refund policy"] ?? 0) + (totals["refund -policy"] ?? 0)).toBeGreaterThanOrEqual(expectedSearch("prod", { text_query: "refund" }).total);
    expect(totals["refund -policy"]).toBeLessThan(expectedSearch("prod", { text_query: "refund" }).total);
    await snap("search/text-operators");
  });

  test("matching words are highlighted in the root name and the previews", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "refund OR invoice" }));
    await expectResultCount(page, expectedSearch("prod", { text_query: "refund OR invoice" }).total);
    const hits = page.locator('[data-testid="preview-input"] mark.hit, [data-testid="preview-output"] mark.hit');
    await expect(hits.first()).toBeVisible();
    const words = new Set((await hits.allInnerTexts()).map((text) => text.toLowerCase()));
    for (const word of words) expect(["refund", "invoice"]).toContain(word);
    await snap("search/highlight-or");

    // An excluded word is not marked.
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "refund -policy" }));
    await expectResultCount(page, expectedSearch("prod", { text_query: "refund AND NOT policy" }).total);
    const marked = new Set((await page.locator("mark.hit").allInnerTexts()).map((text) => text.toLowerCase()));
    expect([...marked]).toEqual(["refund"]);

    // A phrase is marked as a whole, wherever its words stand together.
    // The address holds text that reads as JSON in quotes, as the page itself writes it.
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: JSON.stringify('"order status"') }));
    await expectResultCount(page, expectedSearch("prod", { text_query: '"order status"' }).total);
    const phrase = page.locator('[data-testid="preview-output"] mark.hit').first();
    await expect(phrase).toBeVisible();
    expect((await phrase.innerText()).toLowerCase().split(/[^a-z]+/)).toEqual(["order", "status"]);
    await snap("search/highlight-phrase");

    // The root name too.
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "pipeline" }));
    await expectResultCount(page, expectedSearch("prod", { text_query: "pipeline" }).total);
    const name = page.getByTestId("root-name").first();
    await expect(name.locator("mark.hit")).toHaveText("pipeline");
    await expect(name).toHaveText("rag-pipeline");
    await snap("search/highlight-name");
  });

  test("previews are the first 512 bytes of the root's input and output, and a cut one says so", async ({ page, request, snap }) => {
    // Its own namespace, so the counts the other tests rely on never change.
    const namespace = "e2e-previews";
    const stamp = Date.now();
    const traceId = `previews-${stamp}`;
    // Two-byte letters: a cut at 512 bytes has to fall between letters, never inside one.
    const long = `refund ${"é".repeat(400)} tail`;
    const span = {
      tenant_id: "acme",
      namespace,
      trace_id: traceId,
      span_id: "root",
      parent_span_id: null,
      span_type: "agent",
      name: "preview-check",
      start_time: new Date(stamp).toISOString(),
      end_time: new Date(stamp + 1500).toISOString(),
      status: "ok",
      input: long,
      output: { answer: "refund issued", items: [1, 2] },
      tokens: null,
      cost_usd: null,
      model: null,
      provider: null,
      error: null,
    };
    expect((await request.post("/v1/spans", { data: { spans: [span] } })).ok()).toBeTruthy();
    await page.goto(searchUrl("acme", namespace, { q: "refund" }));
    const row = page.locator(`[data-testid="result-row"][data-trace-id="${traceId}"]`);
    await expect(row).toBeVisible({ timeout: SEARCH_TIMEOUT_MS });
    const input = row.getByTestId("preview-input");
    await expect(input).toHaveAttribute("data-truncated", "true");
    await expect(input.getByTestId("truncated")).toBeVisible();
    const shown = (await input.getAttribute("title")) ?? "";
    const text = shown.slice(0, shown.indexOf("… (the first 512 bytes"));
    // "refund " and 252 two-byte letters: 511 bytes; a 257th letter would make 513.
    expect(new TextEncoder().encode(text).length).toBe(511);
    expect(long.startsWith(text)).toBe(true);
    const output = row.getByTestId("preview-output");
    await expect(output).toHaveAttribute("data-truncated", "false");
    // Not a string: compact JSON.
    await expect(output).toContainText('{"answer":"refund issued","items":[1,2]}');
    await expect(output.locator("mark.hit")).toHaveText("refund");
    await snap("search/preview-truncated");
  });
});
