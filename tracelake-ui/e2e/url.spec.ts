// The URL is the view: a pasted link or a reload opens exactly what was on screen.
import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { applyFilter, chip, exact, expectResultCount, openAddFilter, renderedSpanIds, resultCount, searchUrl, spanRow, traceUrl } from "./ui-helpers";

/**
 * The link carries each of these parameters. Every test that pastes a link
 * names the parameters it is about, so each one the viewer has is covered:
 *   status, model, from, to, q, sort     "a search link opens the same filters…"
 *   every filter kind, order, sname      search-filters.spec.ts and search-sort.spec.ts
 *   view, x, span, tab (and q)           "a trace link opens the same view…"
 *   find                                 "a link with a find text opens the same matches"
 *   fold, x, span, tab, find, view       "a link into a 5,000-span trace…"
 *   zoom, critical, view                 "a link with a zoom opens the waterfall zoomed…"
 */
function expectParams(link: string, names: string[]): void {
  const carried = [...new URL(link).searchParams.keys()];
  for (const name of names) expect(carried, `the link ${link} carries "${name}"`).toContain(name);
}

/** What a search page shows, for comparing two pages. */
async function searchView(page: Page) {
  const count = await resultCount(page);
  return {
    count,
    text: await page.getByTestId("filter-text").inputValue(),
    chips: await page.getByTestId("filter-chip").allInnerTexts(),
    sorted: await page.locator('[role="columnheader"][aria-sort="ascending"], [role="columnheader"][aria-sort="descending"]').evaluateAll((cells) => cells.map((cell) => `${cell.textContent} ${cell.getAttribute("aria-sort")}`)),
    firstRows: await page.getByTestId("result-row").evaluateAll((rows) => rows.slice(0, 15).map((row) => row.getAttribute("data-trace-id"))),
  };
}

/** What a trace page shows, for comparing two pages. */
async function traceView(page: Page) {
  await expect(page.getByTestId("span-row").first()).toBeVisible();
  const detail = page.getByTestId("span-detail");
  const selected = page.locator('[data-testid="span-row"][aria-selected="true"]');
  return {
    title: await page.getByTestId("trace-title").innerText(),
    view: await page.getByTestId("span-rows").getAttribute("data-view"),
    rowCount: await page.getByTestId("row-count").innerText(),
    rows: await renderedSpanIds(page),
    collapsed: await page.locator('[data-testid="span-row"][aria-expanded="false"]').evaluateAll((rows) => rows.map((row) => row.getAttribute("data-span-id")).sort()),
    selectedRow: (await selected.count()) > 0 ? await selected.getAttribute("data-span-id") : null,
    selectedInView: (await selected.count()) > 0 ? await selected.evaluate((row) => {
      const box = row.getBoundingClientRect();
      const scroller = row.closest('[data-testid="rows-scroll"]')?.getBoundingClientRect();
      return scroller !== undefined && box.top >= scroller.top - 1 && box.bottom <= scroller.bottom + 1;
    }) : null,
    detailSpan: (await detail.count()) > 0 ? await detail.getAttribute("data-span-id") : null,
    activeTab: (await detail.count()) > 0 ? await detail.locator(".tab.active").innerText() : null,
    detailText: (await detail.count()) > 0 ? await detail.locator(".detail-body").innerText() : null,
    find: await page.getByTestId("find-input").inputValue(),
    matches: await page.locator('[data-testid="span-row"].match').evaluateAll((rows) => rows.map((row) => row.getAttribute("data-span-id")).sort()),
  };
}

test.describe("pasted links", () => {
  test("a search link opens the same filters and the same results in a fresh browser", async ({ page, browser, state }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);
    // Build the view by hand, as a user would.
    await openAddFilter(page, "status");
    await page.getByTestId("filter-editor").getByLabel("error").check();
    await applyFilter(page);
    const models = await openAddFilter(page, "model");
    await models.getByLabel(state.search.model.name, { exact: true }).check();
    await applyFilter(page);
    await page.getByTestId("filter-text").fill(state.search.text.term);
    await expect(page).toHaveURL(/q=/);
    await page.getByTestId("sort-tokens").click();
    await expect(page).toHaveURL(/sort=tokens/);
    const date = await openAddFilter(page, "date");
    await date.getByTestId("filter-from").fill(state.search.timeRange.start.slice(0, 16));
    await applyFilter(page);
    // The upper time bound goes in last, and must leave fewer traces: then it shows in the results too.
    const unbounded = await resultCount(page);
    await chip(page, "date").getByTestId("chip-open").click();
    await page.getByTestId("filter-to").fill(corpus.firstSpanStart.slice(0, 11) + "12:00");
    await applyFilter(page);
    await expect(page).toHaveURL(/to=/);
    const original = await searchView(page);
    expect(original.count).toBeGreaterThan(0);
    expect(original.count).toBeLessThan(unbounded);
    expect(original.chips).toHaveLength(4);
    expect(original.sorted).toEqual(["Tokens descending"]);
    const link = page.url();
    expect(link).toContain("status=error");
    expectParams(link, ["status", "model", "q", "from", "to", "sort"]);

    // "Paste" the link into a browser that has never seen the app.
    const context = await browser.newContext();
    const pasted = await context.newPage();
    await pasted.goto(link);
    expect(await searchView(pasted)).toEqual(original);
    expect(pasted.url()).toBe(link);
    await context.close();

    // A reload keeps it too.
    await page.reload();
    expect(await searchView(page)).toEqual(original);
  });

  test("a trace link opens the same view: waterfall, folded spans, selected span, detail tab", async ({ page, browser, state, snap, request }) => {
    // A failing twin that got far enough to have a group of spans to fold.
    let traceId = "";
    for (const twin of state.corpora.synthetic.twins) {
      const trace = await (await request.get(`/v1/traces/acme/synthetic/${twin.failingTraceId}`)).json();
      const spans: { span_id: string; parent_span_id: string | null }[] = trace.spans;
      const root = spans.find((span) => span.parent_span_id === null);
      const children = spans.filter((span) => span.parent_span_id === root?.span_id);
      const hasGroup = children.some((child) => spans.some((span) => span.parent_span_id === child.span_id));
      const hasLeaf = children.some((child) => !spans.some((span) => span.parent_span_id === child.span_id));
      if (hasGroup && hasLeaf) {
        traceId = twin.failingTraceId;
        break;
      }
    }
    expect(traceId, "a failing twin with a foldable group").not.toBe("");

    await page.goto(searchUrl("acme", "synthetic", { q: "injected" }));
    await page.locator(`[data-testid="result-row"][data-trace-id="${traceId}"]`).click();
    await expect(page.getByTestId("trace-title")).toHaveText(traceId);

    // Build the view by hand: waterfall, fold a group, select a span, open its raw JSON.
    await page.getByTestId("view-waterfall").click();
    const children = page.locator('[data-testid="span-row"][data-depth="1"]');
    await children.filter({ has: page.getByTestId("twisty") }).first().getByTestId("twisty").click();
    const leaf = children.filter({ hasNot: page.getByTestId("twisty") }).first();
    const leafId = (await leaf.getAttribute("data-span-id")) ?? "";
    await leaf.click();
    await page.getByTestId("tab-raw").click();
    await expect(page).toHaveURL(/view=waterfall/);
    await expect(page).toHaveURL(/tab=raw/);
    await expect(page).toHaveURL(/x=/);
    const original = await traceView(page);
    expect(original.view).toBe("waterfall");
    expect(original.detailSpan).toBe(leafId);
    expect(original.selectedRow).toBe(leafId);
    expect(original.activeTab).toBe("Raw");
    expect(original.collapsed.length).toBe(1);
    const link = page.url();
    expectParams(link, ["view", "x", "span", "tab", "q"]);
    await snap("url/trace-view-original");

    const context = await browser.newContext();
    const pasted = await context.newPage();
    await pasted.goto(link);
    expect(await traceView(pasted)).toEqual(original);
    expect(pasted.url()).toBe(link);
    await pasted.screenshot({ path: test.info().outputPath("pasted.png"), fullPage: true });
    // The link back to the results still carries the search that led here.
    await pasted.getByTestId("back-to-results").click();
    await expect(pasted.getByTestId("filter-text")).toHaveValue("injected");
    await context.close();

    await page.reload();
    expect(await traceView(page)).toEqual(original);
  });

  test("a link with a find text opens the same matches", async ({ page, browser, state }) => {
    const twin = state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    const text = "injected twin failure";
    await page.goto(traceUrl("acme", "synthetic", twin.failingTraceId));
    const everything = await traceView(page);
    expect(everything.find).toBe("");
    expect(everything.matches).toEqual([]);

    // Type into the box, as a user would; the address follows.
    await page.getByTestId("find-input").fill(text);
    await expect(page).toHaveURL(/find=/);
    await expect(page.getByTestId("row-count")).toHaveText(/^2 of \d+ spans match$/);
    const original = await traceView(page);
    expect(original.find).toBe(text);
    expect(original.matches).toHaveLength(2);
    expect(original.matches).toContain(twin.failingSpanId);
    expect(original.rows.length).toBeLessThan(everything.rows.length);
    const link = page.url();
    expectParams(link, ["find"]);

    const context = await browser.newContext();
    const pasted = await context.newPage();
    await pasted.goto(link);
    await expect(pasted.getByTestId("find-input")).toHaveValue(text);
    await expect(pasted.getByTestId("row-count")).toHaveText(original.rowCount);
    expect(await traceView(pasted)).toEqual(original);
    expect(pasted.url()).toBe(link);
    await context.close();

    await page.reload();
    expect(await traceView(page)).toEqual(original);
  });

  test("a link into a 5,000-span trace lands on the selected span, with collapse-all and find kept", async ({ page, browser, state, snap }) => {
    const big = state.corpora.edge.big;
    await page.goto(traceUrl("acme", "edge", big.traceId));
    await expect(page.getByTestId("stat-spans")).toBeVisible();
    await page.getByTestId("collapse-all").click();
    await expect(page.getByTestId("span-row")).toHaveCount(1);
    // Open the root and the first child that has children; select a grandchild.
    await page.getByTestId("span-row").first().getByTestId("twisty").click();
    const child = page.locator('[data-testid="span-row"][data-depth="1"]').filter({ has: page.getByTestId("twisty") }).first();
    await child.getByTestId("twisty").click();
    await page.locator('[data-testid="span-row"][data-depth="2"]').first().click();
    await page.getByTestId("tab-input").click();
    const folded = await traceView(page);
    expect(folded.selectedRow).not.toBeNull();
    const foldedLink = page.url();
    expect(foldedLink).toContain("fold=all");
    expectParams(foldedLink, ["fold", "x", "span", "tab"]);
    // The link stays short however large the trace is.
    expect(foldedLink.length).toBeLessThan(400);

    const context = await browser.newContext();
    const pasted = await context.newPage();
    await pasted.goto(foldedLink);
    expect(await traceView(pasted)).toEqual(folded);

    // On top of that a find text, in the waterfall, with one of the matches selected:
    // the link then carries every parameter a trace page has.
    await page.getByTestId("find-input").fill("timeout");
    await expect(page.getByTestId("row-count")).toHaveText(`${exact(big.spansByStatus.timeout ?? 0)} of ${exact(big.spans)} spans match`);
    await page.getByTestId("view-waterfall").click();
    await spanRow(page, big.timeoutToolSpanId).click();
    await expect(page).toHaveURL(/find=timeout/);
    const found = await traceView(page);
    expect(found.find).toBe("timeout");
    expect(found.view).toBe("waterfall");
    expect(found.selectedRow).toBe(big.timeoutToolSpanId);
    expect(found.matches).toContain(big.timeoutToolSpanId);
    expect(found.rows.length).toBeLessThan(big.spansByStatus.timeout ? 80 : 0);
    const foundLink = page.url();
    expectParams(foundLink, ["fold", "x", "span", "tab", "find", "view"]);
    expect(foundLink.length).toBeLessThan(500);
    await pasted.goto(foundLink);
    await expect(pasted.getByTestId("find-input")).toHaveValue("timeout");
    expect(await traceView(pasted)).toEqual(found);

    // A deep selection far down the list: scrolled into view on arrival.
    const deepLink = traceUrl("acme", "edge", big.traceId, { span: big.deepSpanId, view: "waterfall" });
    await pasted.goto(deepLink);
    const deep = await traceView(pasted);
    expect(deep.selectedRow).toBe(big.deepSpanId);
    expect(deep.selectedInView).toBe(true);
    await pasted.screenshot({ path: test.info().outputPath("deep.png") });
    await context.close();
    await snap("url/folded-big-trace");
  });

  test("browser back and forward move between results and trace without losing the filters", async ({ page, state }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "timeout", sort: "duration", order: "asc" }));
    const list = await searchView(page);
    await page.getByTestId("result-row").nth(2).click();
    await expect(page.getByTestId("span-row").first()).toBeVisible();
    // Changing the view inside the trace does not pile up history entries.
    await page.getByTestId("view-waterfall").click();
    await page.getByTestId("span-row").nth(1).click();
    const trace = await traceView(page);
    await page.goBack();
    expect(await searchView(page)).toEqual(list);
    await page.goForward();
    expect(await traceView(page)).toEqual(trace);
  });

  test("a link with a zoom opens the waterfall zoomed, in a fresh browser and after a reload; the tree view ignores it; critical=off is kept", async ({ page, browser, state, snap }) => {
    const twin = state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    await page.goto(traceUrl("acme", "synthetic", twin.retryTraceId, { view: "waterfall", zoom: "1500..4500", critical: "off" }));
    await expect(page.getByTestId("zoom-out")).toBeVisible();
    const link = page.url();
    expectParams(link, ["view", "zoom", "critical"]);
    const ticks = page.getByTestId("ruler-tick");
    await expect(ticks.first()).toHaveText("1.50 s");
    await expect(ticks.last()).toHaveText("4.50 s");
    await expect(page.getByTestId("critical-toggle")).toHaveAttribute("aria-pressed", "false");
    await expect(page.getByTestId("critical-mark")).toHaveCount(0);
    await snap("url/zoomed-waterfall");

    const fresh = await browser.newContext({ baseURL: state.main.baseUrl });
    const other = await fresh.newPage();
    await other.goto(link);
    await expect(other.getByTestId("zoom-range")).toHaveText(await page.getByTestId("zoom-range").innerText());
    await expect(other.getByTestId("ruler-tick").first()).toHaveText("1.50 s");
    await expect(other.getByTestId("critical-mark")).toHaveCount(0);
    await fresh.close();
    await page.reload();
    await expect(ticks.first()).toHaveText("1.50 s");

    // The tree has no time axis: no zoom there, and its rows are the whole trace's. Back in the waterfall, the zoom is still on.
    await page.getByTestId("view-tree").click();
    await expect(page.getByTestId("span-rows")).toHaveAttribute("data-view", "tree");
    await expect(page.getByTestId("zoom-out")).toHaveCount(0);
    expect(new URL(page.url()).searchParams.get("zoom")).toBe("1500..4500");
    await page.keyboard.press("0");
    expect(new URL(page.url()).searchParams.get("zoom")).toBe("1500..4500");
    await page.getByTestId("view-waterfall").click();
    await expect(ticks.first()).toHaveText("1.50 s");

    // A zoom that makes no sense is left out; one past the end of the trace is cut to it.
    for (const bad of ["4500..1500", "abc", "10..10", "..300"]) {
      await page.goto(traceUrl("acme", "synthetic", twin.retryTraceId, { view: "waterfall", zoom: bad }));
      await expect(page.getByTestId("bar").first()).toBeVisible();
      await expect(page.getByTestId("zoom-out"), bad).toHaveCount(0);
      await expect(ticks.first()).toHaveText("0 ms");
    }
    await page.goto(traceUrl("acme", "synthetic", twin.retryTraceId, { view: "waterfall", zoom: "2000..99999999" }));
    await expect(ticks.first()).toHaveText("2.00 s");
    await expect(ticks.last()).toHaveText(await page.getByTestId("stat-duration").innerText());
  });

  test("unknown values in a link are ignored instead of breaking the page", async ({ page, state }) => {
    const corpus = state.corpora.small;
    const nonsense = ["status=bogus", "from=yesterday", "limit=-3", "view=sideways", "x=oops", "sort=size", "order=up", "slat=fast", "tcost=..", "score=%7B%7D", "where=%5B%7B%22path%22%3A%22input.x%22%7D%5D", "type=%5B%5D"];
    await page.goto(`${searchUrl(corpus.tenant, corpus.namespace)}?${nonsense.join("&")}`);
    await expectResultCount(page, corpus.traces);
    await expect(page.getByTestId("filter-chip")).toHaveCount(0);
    await expect(page.getByTestId("sort-date")).toHaveAttribute("data-sorted", "desc");
    // An old link with the former result limit still opens, with its filters.
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error", limit: 5000 }));
    await expect(chip(page, "status")).toContainText("error");
    await resultCount(page);
    const traceId = state.corpora.small.sampleTraceIds.support?.[0] ?? "";
    await page.goto(`${traceUrl(corpus.tenant, corpus.namespace, traceId)}?span=not-a-span&view=sideways&tab=nope&fold=maybe&x=7`);
    await expect(page.getByTestId("span-rows")).toHaveAttribute("data-view", "tree");
    await expect(page.getByTestId("detail-placeholder")).toContainText("not-a-span is not in this trace");
  });
});
