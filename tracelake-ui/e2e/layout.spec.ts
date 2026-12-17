// The pages at window sizes other than the 1440 x 900 the other specs use.
import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { expectResultCount, resultCount, searchUrl, spanRow, traceUrl } from "./ui-helpers";

/** Nothing sticks out of the window sideways. */
async function expectNoSidewaysOverflow(page: Page): Promise<void> {
  const { content, windowWidth } = await page.evaluate(() => ({ content: document.documentElement.scrollWidth, windowWidth: window.innerWidth }));
  expect(content).toBeLessThanOrEqual(windowWidth);
}

/** The element's box lies inside the window, left to right. */
async function expectOnScreen(page: Page, testIdOrSelector: string): Promise<{ left: number; right: number; width: number }> {
  const target = testIdOrSelector.startsWith(".") ? page.locator(testIdOrSelector).first() : page.getByTestId(testIdOrSelector).first();
  const box = await target.boundingBox();
  const width = page.viewportSize()?.width ?? 0;
  expect(box, testIdOrSelector).not.toBeNull();
  expect(box?.x ?? -1).toBeGreaterThanOrEqual(0);
  expect((box?.x ?? 0) + (box?.width ?? 0)).toBeLessThanOrEqual(width);
  return { left: box?.x ?? 0, right: (box?.x ?? 0) + (box?.width ?? 0), width: box?.width ?? 0 };
}

for (const size of [
  { width: 1024, height: 700 },
  { width: 1920, height: 1080 },
]) {
  test.describe(`in a ${size.width} x ${size.height} window`, () => {
    test.use({ viewport: size });

    test("the results show every column, the error text and the previews included", async ({ page, state, snap }) => {
      const corpus = state.corpora.synthetic;
      await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error" }));
      await resultCount(page);
      await expectNoSidewaysOverflow(page);
      await expectOnScreen(page, "filter-clear");
      await expectOnScreen(page, "add-filter");
      await expectOnScreen(page, "results-refresh");
      if (size.width >= 1440) {
        const error = await expectOnScreen(page, ".result-row .error-text");
        expect(error.width).toBeGreaterThan(60);
        const preview = await expectOnScreen(page, ".result-row .preview-cell");
        expect(preview.width).toBeGreaterThan(250);
      } else {
        // Narrower: the table scrolls sideways inside its own box, header and rows together.
        const table = page.getByTestId("results-table");
        expect(await table.evaluate((element) => element.scrollWidth > element.clientWidth)).toBe(true);
        await table.evaluate((element) => element.scrollTo({ left: element.scrollWidth }));
        await expectOnScreen(page, ".result-row .preview-cell");
        // The total and Refresh stay where they are.
        await expectOnScreen(page, "results-count");
        await expectOnScreen(page, "results-refresh");
        // A row is its tick box and, right of it, the link: together as wide as the header.
        const head = await page.getByTestId("results-head").boundingBox();
        const tick = await page.getByTestId("row-tick").first().boundingBox();
        const row = await page.getByTestId("result-row").first().boundingBox();
        expect(Math.abs((head?.x ?? 0) - (tick?.x ?? 1))).toBeLessThan(2);
        expect(Math.abs((tick?.x ?? 0) + (tick?.width ?? 0) - (row?.x ?? 1))).toBeLessThan(2);
        expect(Math.abs((head?.x ?? 0) + (head?.width ?? 0) - (row?.x ?? 0) - (row?.width ?? 1))).toBeLessThan(2);
      }
      await snap(`layout/results-${size.width}`, { fullPage: false });
    });

    test("the trace view keeps names readable and gives the waterfall room, with a span selected", async ({ page, state, snap }) => {
      const big = state.corpora.edge.big;
      await page.goto(traceUrl("acme", "edge", big.traceId, { span: big.deepSpanId }));
      await expect(spanRow(page, big.deepSpanId)).toBeVisible();
      await expectNoSidewaysOverflow(page);
      await expect(page.getByTestId("span-detail")).toBeVisible();
      await expectOnScreen(page, "span-detail");
      // The deepest span's name has room for more than an ellipsis.
      const name = await spanRow(page, big.deepSpanId).locator(".name-text").boundingBox();
      expect(name?.width ?? 0).toBeGreaterThan(60);
      await snap(`layout/trace-tree-${size.width}`, { fullPage: false });

      await page.getByTestId("view-waterfall").click();
      const timeline = await spanRow(page, big.deepSpanId).locator(".timeline").boundingBox();
      expect(timeline?.width ?? 0).toBeGreaterThan(size.width >= 1440 ? 500 : 300);
      // The ruler's labels do not run into each other.
      const ticks = await page.locator('[data-testid="waterfall-ruler"] .tick').evaluateAll((items) => items.map((item) => item.getBoundingClientRect()).map((box) => ({ left: box.left, right: box.right })));
      for (let index = 1; index < ticks.length; index += 1) expect(ticks[index]?.left ?? 0).toBeGreaterThanOrEqual((ticks[index - 1]?.right ?? 0) - 1);
      await expectNoSidewaysOverflow(page);
      await snap(`layout/trace-waterfall-${size.width}`, { fullPage: false });
    });
  });
}

test.describe("in an 800 x 700 window", () => {
  test.use({ viewport: { width: 800, height: 700 } });

  test("nothing sticks out sideways; the results scroll inside their own box", async ({ page, state, snap }) => {
    const corpus = state.corpora.small;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    await expectNoSidewaysOverflow(page);
    await snap("layout/results-800", { fullPage: false });

    const traceId = corpus.sampleTraceIds.support?.[0] ?? "";
    await page.goto(traceUrl(corpus.tenant, corpus.namespace, traceId));
    await page.getByTestId("span-row").first().click();
    await expect(page.getByTestId("span-detail")).toBeVisible();
    await expectNoSidewaysOverflow(page);
    await expectOnScreen(page, "span-detail");
    await snap("layout/trace-800", { fullPage: false });
  });
});
