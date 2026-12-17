// The address also remembers how far the lists are scrolled and whether a
// large payload is shown whole, so a reload, Back, or a pasted link shows the same rows.
import path from "node:path";
import type { Locator, Page } from "@playwright/test";
import { expect, failApi, restoreApi, test } from "./fixtures";
import { expectedSearch } from "./harness/expected";
import { screenshotsDir } from "./harness/paths";
import { applyFilter, expectResultCount, openAddFilter, searchUrl, spanRow, traceUrl } from "./ui-helpers";

/** Scrolls to the bottom of the results until the row with this index has been loaded. */
async function loadRows(page: Page, index: number): Promise<void> {
  const scroller = page.getByTestId("results-scroll");
  await expect(async () => {
    await scroller.evaluate((element) => element.scrollTo(0, element.scrollHeight));
    const loaded = await page.getByTestId("result-row").evaluateAll((rows) => Math.max(...rows.map((row) => Number(row.getAttribute("data-index")))));
    expect(loaded).toBeGreaterThanOrEqual(index);
  }).toPass({ timeout: 120_000 });
}

/** The id (or index) of the first row whose top edge is at or below the top of the list. */
async function firstRowShown(scroller: Locator, rowTestId: string, attribute: string): Promise<string> {
  return scroller.evaluate(
    (element, [testId, name]) => {
      const top = element.getBoundingClientRect().top;
      const rows = [...element.querySelectorAll(`[data-testid="${testId}"]`)]
        .map((row) => ({ value: row.getAttribute(name ?? "") ?? "", offset: row.getBoundingClientRect().top - top }))
        .filter((row) => row.offset > -1)
        .sort((left, right) => left.offset - right.offset);
      return rows[0]?.value ?? "";
    },
    [rowTestId, attribute],
  );
}

async function scrollToRow(scroller: Locator, index: number): Promise<void> {
  await scroller.evaluate((element, row) => {
    const height = element.querySelector("[data-testid='result-row'], [data-testid='span-row']")?.getBoundingClientRect().height ?? 0;
    element.scrollTop = row * height;
  }, index);
}

const param = (page: Page, name: string) => new URL(page.url()).searchParams.get(name);

test.describe("list positions are part of the address", () => {
  test("the results list comes back where it was: reload, pasted link, Results, and Back", async ({ page, browser, state, snap }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);
    const scroller = page.getByTestId("results-scroll");
    expect(param(page, "top")).toBeNull();

    // More than 4,000 rows are loaded page by page while scrolling; then the list is put at row 4,000.
    await loadRows(page, 4040);
    await scrollToRow(scroller, 4000);
    await expect.poll(() => param(page, "top")).toBe("4000");
    expect(await firstRowShown(scroller, "result-row", "data-index")).toBe("4000");
    const topTrace = await page.locator('[data-testid="result-row"][data-index="4000"]').getAttribute("data-trace-id");
    await snap("url/results-scrolled");

    await page.reload();
    await expectResultCount(page, 10_000, true);
    await expect.poll(() => firstRowShown(scroller, "result-row", "data-index")).toBe("4000");
    await expect(page.locator('[data-testid="result-row"][data-index="4000"]')).toHaveAttribute("data-trace-id", topTrace ?? "");

    // Pasted into a browser that has never seen the page. The pages above row 4,000 are loaded
    // first; meanwhile the first rows are on screen and the page says where it is going.
    const context = await browser.newContext();
    const pasted = await context.newPage();
    let letGo: () => void = () => {};
    const gate = new Promise<void>((resolve) => (letGo = resolve));
    await pasted.route("**/v1/traces/search", async (route) => {
      const body = route.request().postDataJSON() as { cursor?: string };
      if (body.cursor) await gate;
      await route.fallback();
    });
    await pasted.goto(page.url());
    await expect(pasted.getByTestId("results-restoring")).toContainText("up to row 4,001");
    await expect(pasted.locator('[data-testid="result-row"][data-index="0"]')).toBeVisible();
    // Another browser context than the fixture's page, so saved by hand next to snap()'s pictures.
    await pasted.screenshot({ path: path.join(screenshotsDir, "url", "results-restoring.png"), fullPage: true });
    letGo();
    await expect(pasted.getByTestId("results-restoring")).toHaveCount(0, { timeout: 60_000 });
    // The rows above it are loaded first, by cursor; then the list opens at row 4,000.
    await expectResultCount(pasted, 10_000, true);
    await expect.poll(() => firstRowShown(pasted.getByTestId("results-scroll"), "result-row", "data-index")).toBe("4000");
    await expect(pasted.locator('[data-testid="result-row"][data-index="4000"]')).toHaveAttribute("data-trace-id", topTrace ?? "");
    await context.close();

    // Into a trace and back, both ways.
    const clicked = page.locator('[data-testid="result-row"][data-index="4003"]');
    const clickedTrace = (await clicked.getAttribute("data-trace-id")) ?? "";
    await clicked.click();
    await expect(page.getByTestId("trace-title")).toHaveText(clickedTrace);
    expect(param(page, "top")).toBe("4000");
    await page.getByTestId("back-to-results").click();
    await expectResultCount(page, 10_000, true);
    await expect.poll(() => firstRowShown(scroller, "result-row", "data-index")).toBe("4000");
    await expect(page.locator(`[data-testid="result-row"][data-trace-id="${clickedTrace}"]`)).toBeVisible();

    await page.locator('[data-testid="result-row"][data-index="4003"]').click();
    await expect(page.getByTestId("trace-title")).toHaveText(clickedTrace);
    await page.goBack();
    await expectResultCount(page, 10_000, true);
    await expect.poll(() => firstRowShown(scroller, "result-row", "data-index")).toBe("4000");

    // New filters start a new list from its top.
    await openAddFilter(page, "status");
    await page.getByTestId("filter-editor").getByLabel("error").check();
    await applyFilter(page);
    await expectResultCount(page, expectedSearch("synthetic", { status: ["error"] }).total);
    expect(param(page, "top")).toBeNull();
    expect(await firstRowShown(scroller, "result-row", "data-index")).toBe("0");

    // Scrolling back to the top takes the position out of the address again.
    await scrollToRow(scroller, 50);
    await expect.poll(() => param(page, "top")).toBe("50");
    await scrollToRow(scroller, 0);
    await expect.poll(() => param(page, "top")).toBeNull();
  });

  test("after a failed Refresh and a Retry, the list is where it was and goes on remembering", async ({ page, state }) => {
    const corpus = state.corpora.small;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    const scroller = page.getByTestId("results-scroll");
    await scrollToRow(scroller, 50);
    await expect.poll(() => param(page, "top")).toBe("50");

    await failApi(page, { match: "**/v1/traces/search", status: 500 });
    await page.getByTestId("results-refresh").click();
    const panel = page.locator("main").getByTestId("error-panel");
    await expect(panel).toContainText("Server error (500)");
    await restoreApi(page);
    await panel.getByTestId("retry").click();
    await expectResultCount(page, corpus.traces);
    // The list that comes back is a new one: it is put where the address says, and its scrolling is followed again.
    await expect.poll(() => firstRowShown(scroller, "result-row", "data-index")).toBe("50");
    await scrollToRow(scroller, 100);
    await expect.poll(() => param(page, "top")).toBe("100");
    await page.reload();
    await expectResultCount(page, corpus.traces);
    await expect.poll(() => firstRowShown(scroller, "result-row", "data-index")).toBe("100");
  });

  test("a 5,000-span trace comes back at the same rows, even with a span selected elsewhere", async ({ page, browser, state, snap }) => {
    const big = state.corpora.edge.big;
    await page.goto(traceUrl("acme", "edge", big.traceId));
    await expect(page.getByTestId("stat-spans")).toHaveText("5,000");
    const scroller = page.getByTestId("rows-scroll");

    await scrollToRow(scroller, 3000);
    await expect.poll(() => param(page, "scroll")).toBe("3000");
    const shown = await firstRowShown(scroller, "span-row", "data-span-id");
    expect(shown).not.toBe("");

    await page.reload();
    await expect.poll(() => firstRowShown(scroller, "span-row", "data-span-id")).toBe(shown);

    // Select the root (far above), then scroll away from it again: the link keeps both.
    await page.goto(traceUrl("acme", "edge", big.traceId, { span: big.rootSpanId }));
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", big.rootSpanId);
    await scrollToRow(scroller, 3000);
    await expect.poll(() => param(page, "scroll")).toBe("3000");
    await snap("url/trace-scrolled-away-from-selection");

    const context = await browser.newContext();
    const pasted = await context.newPage();
    await pasted.goto(page.url());
    await expect(pasted.getByTestId("span-detail")).toHaveAttribute("data-span-id", big.rootSpanId);
    await expect.poll(() => firstRowShown(pasted.getByTestId("rows-scroll"), "span-row", "data-span-id")).toBe(shown);
    // Long enough for a late jump to the selected span to show itself.
    await pasted.waitForTimeout(500);
    expect(await firstRowShown(pasted.getByTestId("rows-scroll"), "span-row", "data-span-id")).toBe(shown);
    await expect(spanRow(pasted, big.rootSpanId)).toHaveCount(0);

    // Selecting a span in the pasted view still brings it into view.
    await pasted.getByTestId("rows-scroll").focus();
    await pasted.keyboard.press("ArrowDown");
    await expect(pasted.locator('[data-testid="span-row"].selected')).toBeVisible();
    await context.close();
  });

  test("'Show all' of a large output is kept by a reload and belongs to its span", async ({ page, state }) => {
    const huge = state.corpora.edge.hugePayload;
    await page.goto(traceUrl("acme", "edge", huge.traceId, { span: huge.spanId, tab: "output" }));
    const panel = page.getByTestId("panel-output");
    await panel.getByTestId("json-show-all").click();
    await expect.poll(() => param(page, "full")).toBe("true");
    const shown = async () => (await panel.locator("pre").innerText()).length;
    expect(await shown()).toBeGreaterThanOrEqual(huge.outputChars);

    await page.reload();
    await expect(panel.locator("pre")).toBeVisible();
    await expect(panel.getByTestId("json-show-all")).toHaveCount(0);
    expect(await shown()).toBeGreaterThanOrEqual(huge.outputChars);

    // Another span starts truncated again.
    const other = page.getByTestId("span-row").first();
    await other.click();
    await expect.poll(() => param(page, "full")).toBeNull();
    await spanRow(page, huge.spanId).click();
    await expect(panel.getByTestId("json-show-all")).toBeVisible();
  });
});
