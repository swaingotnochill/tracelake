// The drag handles between the sidebar, the span list and the detail panel.
import type { Locator, Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { searchUrl, spanRow, traceUrl } from "./ui-helpers";

const widthOf = (locator: Locator) => locator.evaluate((element) => element.getBoundingClientRect().width);
const heightOf = (locator: Locator) => locator.evaluate((element) => element.getBoundingClientRect().height);

/** Drags a handle by (dx, dy) pixels with the mouse. */
async function drag(page: Page, handle: Locator, dx: number, dy: number): Promise<void> {
  const box = await handle.boundingBox();
  if (!box) throw new Error("the handle is not on screen");
  const x = box.x + box.width / 2;
  const y = box.y + Math.min(box.height / 2, 200);
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + dx / 2, y + dy / 2, { steps: 5 });
  await page.mouse.move(x + dx, y + dy, { steps: 5 });
  await page.mouse.up();
}

test.describe("draggable panes", () => {
  test("the sidebar can be made wider or narrower, within limits, and stays so after a reload", async ({ page, state, snap }) => {
    const corpus = state.corpora.small;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expect(page.getByTestId("result-row").first()).toBeVisible();
    const sidebar = page.getByTestId("sidebar");
    const handle = page.getByTestId("splitter-sidebar");
    const before = await widthOf(sidebar);
    expect(before).toBe(270);

    await drag(page, handle, 150, 0);
    expect(await widthOf(sidebar)).toBe(420);
    // The results list gave the room and still works.
    await expect(page.getByTestId("result-row").first()).toBeVisible();
    await snap("layout/sidebar-dragged-wider");

    await page.reload();
    await expect(page.getByTestId("result-row").first()).toBeVisible();
    expect(await widthOf(sidebar)).toBe(420);

    // Not narrower than 160 px, not wider than half the window.
    await drag(page, handle, -600, 0);
    expect(await widthOf(sidebar)).toBe(160);
    await drag(page, handle, 2000, 0);
    expect(await widthOf(sidebar)).toBe(720);

    // The keyboard moves it too, and a double-click restores the default.
    await handle.focus();
    await page.keyboard.press("ArrowLeft");
    expect(await widthOf(sidebar)).toBe(696);
    await page.keyboard.press("Home");
    expect(await widthOf(sidebar)).toBe(160);
    await handle.dblclick();
    expect(await widthOf(sidebar)).toBe(before);
    await expect(handle).toHaveAttribute("role", "separator");
  });

  test("the span details can be made wider or narrower next to the span list", async ({ page, state, snap }) => {
    const corpus = state.corpora.small;
    const traceId = corpus.sampleTraceIds.support?.[0] ?? "";
    await page.goto(traceUrl(corpus.tenant, corpus.namespace, traceId));
    await page.getByTestId("span-row").first().click();
    const detail = page.getByTestId("span-detail");
    await expect(detail).toBeVisible();
    const rows = page.getByTestId("span-rows");
    const handle = page.getByTestId("splitter-detail");
    const detailBefore = await widthOf(detail);
    const rowsBefore = await widthOf(rows);

    await drag(page, handle, -200, 0);
    expect(await widthOf(detail)).toBe(detailBefore + 200);
    expect(await widthOf(rows)).toBeLessThan(rowsBefore - 150);
    // The waterfall follows the new width.
    await page.getByTestId("view-waterfall").click();
    await expect(page.getByTestId("bar").first()).toBeVisible();
    await snap("layout/details-dragged-wider");

    await page.reload();
    await expect(detail).toBeVisible();
    expect(await widthOf(detail)).toBe(detailBefore + 200);
    await handle.dblclick();
    expect(await widthOf(detail)).toBe(detailBefore);
    // A closed panel and a newly opened one keep the size.
    await drag(page, handle, -100, 0);
    await page.getByTestId("detail-close").click();
    await spanRow(page, (await page.getByTestId("span-row").nth(1).getAttribute("data-span-id")) ?? "").click();
    expect(await widthOf(detail)).toBe(detailBefore + 100);
  });

  test.describe("in a narrow window", () => {
    test.use({ viewport: { width: 1000, height: 700 } });

    test("the details sit under the span list and the handle moves up and down", async ({ page, state, snap }) => {
      const corpus = state.corpora.small;
      const traceId = corpus.sampleTraceIds.support?.[0] ?? "";
      await page.goto(traceUrl(corpus.tenant, corpus.namespace, traceId));
      await page.getByTestId("span-row").first().click();
      const detail = page.getByTestId("span-detail");
      await expect(detail).toBeVisible();
      await expect(page.getByTestId("splitter-detail")).toHaveCount(0);
      const handle = page.getByTestId("splitter-detail-stacked");
      await expect(handle).toHaveAttribute("aria-orientation", "horizontal");
      const before = await heightOf(detail);
      await drag(page, handle, 0, -120);
      expect(await heightOf(detail)).toBe(before + 120);
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await snap("layout/details-dragged-taller-1000", { fullPage: false });
      await drag(page, handle, 0, 2000);
      expect(await heightOf(detail)).toBe(120);
    });
  });
});
