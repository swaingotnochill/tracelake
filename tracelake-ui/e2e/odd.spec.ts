// The odd corpus (harness/odd-corpus.ts) on its own server: ids made of URL
// syntax, a very deep chain, very long names, status corner cases, many namespaces.
import type { Page } from "@playwright/test";
import { expect, test, type E2EState } from "./fixtures";
import { exact, expectResultCount, resultCount, spanRow } from "./ui-helpers";

const enc = encodeURIComponent;
const searchAt = (state: E2EState, tenant: string, namespace: string, query = "") => `${state.odd.baseUrl}/ui/t/${enc(tenant)}/${enc(namespace)}${query}`;
const traceAt = (state: E2EState, tenant: string, namespace: string, traceId: string, query = "") =>
  `${state.odd.baseUrl}/ui/t/${enc(tenant)}/${enc(namespace)}/trace/${enc(traceId)}${query}`;
const resultRow = (page: Page, traceId: string) => page.getByTestId("result-row").filter({ has: page.locator(`.trace-id[title=${JSON.stringify(traceId)}]`) });

async function expectNoSidewaysOverflow(page: Page): Promise<void> {
  const { content, windowWidth } = await page.evaluate(() => ({ content: document.documentElement.scrollWidth, windowWidth: window.innerWidth }));
  expect(content).toBeLessThanOrEqual(windowWidth);
}

test.describe("ids made of URL syntax", () => {
  test("a tenant, namespace, trace and spans full of # ? % & + work by clicking, reloading and pasting", async ({ page, browser, state, snap }) => {
    test.setTimeout(120_000);
    const odd = state.odd.urlSyntax;
    await page.goto(`${state.odd.baseUrl}/ui`);
    await expect(page.getByTestId("tenant-row").first()).toBeVisible();
    // The sidebar only holds the rows near its window: scroll through it to see every tenant.
    const sidebar = page.locator(".sidebar-scroll");
    const tenants = new Set<string>();
    const height = await sidebar.evaluate((element) => element.scrollHeight);
    for (let top = 0; top <= height; top += 300) {
      await sidebar.evaluate((element, to) => (element.scrollTop = to), top);
      await page.waitForTimeout(30);
      for (const name of await page.locator(".tenant-name").allInnerTexts()) tenants.add(name);
    }
    expect([...tenants].sort()).toEqual([...state.odd.tenants].sort());

    // From the sidebar to the namespace, to the trace.
    const namespaceRow = page.locator('[data-testid="namespace-row"]').filter({ hasText: odd.namespace });
    await namespaceRow.scrollIntoViewIfNeeded();
    await namespaceRow.click();
    await expect(page.getByTestId("namespace-title")).toHaveText(odd.namespace);
    await expectResultCount(page, 1);
    await page.getByTestId("result-row").first().click();
    await expect(page.getByTestId("trace-title")).toHaveText(odd.traceId);
    await expect(page.getByTestId("stat-spans")).toHaveText(String(odd.spans));
    await expect(page.getByTestId("span-row")).toHaveCount(odd.spans);
    await snap("awkward/url-syntax-ids");

    // Every span: select by click, and the link alone brings the same span back.
    const pasted = await (await browser.newContext()).newPage();
    for (const span of odd.spanIds) {
      await page.locator(`[data-testid="span-row"][data-span-id=${JSON.stringify(span.id)}]`).click();
      const detail = page.getByTestId("span-detail");
      await expect(detail).toHaveAttribute("data-span-id", span.id);
      await expect(page.getByTestId("detail-name")).toHaveText(span.name);
      await pasted.goto(page.url());
      await expect(pasted.getByTestId("span-detail"), `pasted link for span ${span.id}`).toHaveAttribute("data-span-id", span.id);
      await expect(pasted.getByTestId("detail-span-id")).toHaveText(span.id);
      await expect(pasted.locator('[data-testid="span-row"].selected')).toHaveAttribute("data-span-id", span.id);
    }
    await pasted.context().close();

    // Folding a span with an odd id survives a reload too.
    const parent = odd.spanIds.find((span) => odd.spanIds.some((child) => child.parentId === span.id));
    expect(parent).toBeDefined();
    await page.locator(`[data-testid="span-row"][data-span-id=${JSON.stringify(parent?.id)}]`).getByTestId("twisty").click();
    const folded = await page.getByTestId("span-row").count();
    expect(folded).toBeLessThan(odd.spans);
    await page.reload();
    await expect(page.getByTestId("span-row")).toHaveCount(folded);

    // And back to the namespace it came from.
    await page.getByTestId("back-to-results").click();
    await expect(page.getByTestId("namespace-title")).toHaveText(odd.namespace);
    await expectResultCount(page, 1);
  });

  test("names that look like files or like the app's own paths open as pages, also after a reload", async ({ page, state }) => {
    const { fileNames, dotsTraceId, assetsTraceId, main, otherScripts, longTraceId } = state.odd;
    const pages: { url: string; title: string }[] = [
      { url: traceAt(state, fileNames.tenant, fileNames.namespace, fileNames.traceId), title: fileNames.traceId },
      { url: traceAt(state, main.tenant, main.namespace, dotsTraceId), title: dotsTraceId },
      { url: traceAt(state, main.tenant, main.namespace, assetsTraceId), title: assetsTraceId },
      { url: traceAt(state, otherScripts.tenant, otherScripts.namespace, otherScripts.traceId), title: otherScripts.traceId },
      { url: traceAt(state, main.tenant, main.namespace, longTraceId), title: longTraceId },
    ];
    for (const target of pages) {
      await page.goto(target.url);
      await expect(page.getByTestId("trace-title"), target.url).toHaveText(target.title);
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await page.reload();
      await expect(page.getByTestId("trace-title"), `${target.url} after a reload`).toHaveText(target.title);
      await expectNoSidewaysOverflow(page);
    }
    // The namespace called index.html under the tenant called assets.
    await page.goto(searchAt(state, fileNames.tenant, fileNames.namespace));
    await expectResultCount(page, 1);
    await page.reload();
    await expect(page.getByTestId("namespace-title")).toHaveText(fileNames.namespace);
    await expectResultCount(page, 1);
  });
});

test.describe("many namespaces and long names", () => {
  test("a pasted link scrolls the sidebar to its namespace", async ({ page, state, snap }) => {
    const { many } = state.odd;
    const namespace = many.namespaces[40] ?? "";
    await page.goto(searchAt(state, many.tenant, namespace));
    await expectResultCount(page, 1);
    const active = page.locator('[data-testid="namespace-row"].active');
    await expect(active).toHaveAttribute("data-namespace", namespace);
    await expect(active).toBeInViewport({ ratio: 1 });
    // One span is "1 span", not "1 spans".
    await expect(active.getByTestId("namespace-spans")).toHaveText("1 span");
    await expect(active.getByTestId("namespace-spans")).toHaveAttribute("title", "1 span");
    await snap("sidebar/scrolled-to-the-open-namespace");

    // Only the rows near the window are in the page.
    expect(await page.getByTestId("namespace-row").count()).toBeLessThan(state.odd.namespaces.length);
    // The list stays where the reader put it when it refreshes.
    await page.locator(".sidebar-scroll").evaluate((element) => (element.scrollTop = 0));
    await page.getByRole("button", { name: "Refresh the list" }).click();
    await page.waitForTimeout(500);
    expect(await page.locator(".sidebar-scroll").evaluate((element) => element.scrollTop)).toBe(0);
  });

  test("70-character tenant and namespace names are cut with an ellipsis, not pushed off the page", async ({ page, state, snap }) => {
    const { longNames } = state.odd;
    await page.goto(searchAt(state, longNames.tenant, longNames.namespace));
    await expectResultCount(page, 1);
    await expectNoSidewaysOverflow(page);
    const tenantRow = page.getByTestId("tenant-row").filter({ hasText: longNames.tenant.slice(0, 12) });
    await expect(tenantRow).toHaveAttribute("title", `Tenant ${longNames.tenant}`);
    const fits = await tenantRow.evaluate((row) => row.scrollWidth <= row.clientWidth + 1);
    expect(fits).toBe(true);
    // The tenant's figures are still readable next to the long name.
    await expect(tenantRow.getByTestId("tenant-spans")).toBeVisible();
    await expect(page.locator(".page-header h1")).toHaveCSS("text-overflow", "ellipsis");
    await snap("sidebar/long-names");
  });
});

test.describe("status corner cases in the results", () => {
  test("a timeout is not an error, a failed span without text is still a failure, and an ok span with error text is ok", async ({ page, state, snap }) => {
    const { main, statusCases } = state.odd;
    await page.goto(searchAt(state, main.tenant, main.namespace));
    await expectResultCount(page, main.traces);
    const colours = new Map<string, string>();
    for (const item of statusCases) {
      const row = resultRow(page, item.traceId);
      const icon = row.locator("[data-status]");
      await expect(icon, item.traceId).toHaveAttribute("data-status", item.status);
      colours.set(item.status, await icon.evaluate((element) => getComputedStyle(element).color));
      if (item.errorText === null) await expect(row.locator(".error-text")).toHaveText("");
      else await expect(row.locator(".error-text")).toHaveText(item.errorText);
    }
    expect(new Set(colours.keys())).toEqual(new Set(["ok", "error", "timeout"]));
    expect(new Set(colours.values()).size).toBe(3);
    await snap("search/status-corner-cases");

    // Filtering by "timeout" lists the traces whose status is timeout: a trace that also failed is a failed trace, not listed.
    await page.getByTestId("add-filter").click();
    await page.getByTestId("add-filter-status").click();
    await page.getByTestId("filter-editor").getByLabel("timeout").check();
    await page.getByTestId("filter-apply").click();
    await expect(page).toHaveURL(/status=timeout/);
    await resultCount(page);
    await expect(resultRow(page, "only-timeout").locator("[data-status]")).toHaveAttribute("data-status", "timeout");
    await expect(resultRow(page, state.odd.wide.traceId)).toHaveCount(0);
    const icons = await page.getByTestId("result-row").evaluateAll((rows) => rows.map((row) => row.querySelector("[data-status]")?.getAttribute("data-status")));
    expect(new Set(icons)).toEqual(new Set(["timeout"]));
  });
});

test.describe("awkward traces", () => {
  test("an 80-level chain: names and fold arrows stay usable at the bottom", async ({ page, state, snap }) => {
    const { main, deep } = state.odd;
    await page.goto(traceAt(state, main.tenant, main.namespace, deep.traceId, `?span=${enc(deep.deepestSpanId)}`));
    const deepest = spanRow(page, deep.deepestSpanId);
    await expect(deepest).toBeVisible();
    await expect(deepest).toHaveAttribute("data-depth", String(deep.depth - 1));
    const name = await deepest.locator(".name-text").boundingBox();
    expect(name?.width ?? 0).toBeGreaterThan(100);
    await expect(deepest.getByTestId("depth-mark")).toHaveText(String(deep.depth - 1));
    // Its parent can still be folded.
    const parentId = deep.spanIds[deep.spanIds.length - 2] ?? "";
    const twisty = spanRow(page, parentId).getByTestId("twisty");
    await expect(twisty).toBeVisible();
    await expect(twisty).toBeInViewport({ ratio: 1 });
    await snap("awkward/deep-80-bottom");
    await twisty.click();
    await expect(deepest).toHaveCount(0);
    await expect(page.getByTestId("row-count")).toHaveText(`${deep.spans - 1} of ${deep.spans} spans shown`);

    // The first levels are indented step by step; below the limit the indentation stops growing.
    await page.goto(traceAt(state, main.tenant, main.namespace, deep.traceId));
    const left = async (id: string) => (await spanRow(page, id).locator(".type-icon").boundingBox())?.x ?? 0;
    expect(await left(deep.spanIds[1] ?? "")).toBeGreaterThan(await left(deep.spanIds[0] ?? ""));
    expect(await left(deep.spanIds[5] ?? "")).toBeGreaterThan(await left(deep.spanIds[4] ?? ""));
    await expect(spanRow(page, deep.spanIds[8] ?? "").getByTestId("depth-mark")).toHaveCount(0);
    await expect(spanRow(page, deep.spanIds[9] ?? "").getByTestId("depth-mark")).toHaveText("9");
    // Below the limit every row starts at the same place; only the small depth number tells them apart.
    const arrowLeft = async (id: string) => (await spanRow(page, id).getByTestId("twisty").boundingBox())?.x ?? 0;
    expect(await arrowLeft(deep.spanIds[20] ?? "")).toBe(await arrowLeft(deep.spanIds[9] ?? ""));
    expect(await arrowLeft(deep.spanIds[9] ?? "")).toBeGreaterThan(await arrowLeft(deep.spanIds[7] ?? ""));
    await snap("awkward/deep-80-top");
  });

  test("very long names, 40 tags and 25 models wrap inside their boxes", async ({ page, state, snap }) => {
    const { main, longThings, manyModels } = state.odd;
    await page.goto(traceAt(state, main.tenant, main.namespace, longThings.traceId, `?span=${enc(longThings.rootSpanId)}`));
    const detail = page.getByTestId("span-detail");
    await expect(detail).toBeVisible();
    await expect(page.getByTestId("detail-name")).toHaveText(longThings.name);
    await expectNoSidewaysOverflow(page);
    // Every tag and score is inside the panel: nothing to scroll sideways for.
    const body = page.locator(".detail-body");
    expect(await body.evaluate((element) => element.scrollWidth <= element.clientWidth + 1)).toBe(true);
    const tags = detail.locator(".facts .chips").first().locator(".chip");
    await expect(tags).toHaveCount(longThings.tags);
    const panelBox = await detail.boundingBox();
    for (const box of await tags.evaluateAll((chips) => chips.map((chip) => chip.getBoundingClientRect()).map((rect) => ({ left: rect.left, right: rect.right })))) {
      expect(box.left).toBeGreaterThanOrEqual(panelBox?.x ?? 0);
      expect(box.right).toBeLessThanOrEqual((panelBox?.x ?? 0) + (panelBox?.width ?? 0));
    }
    await expect(page.getByTestId("detail-scores").locator(".chip")).toHaveCount(longThings.scores);
    await expect(page.getByTestId("detail-tokens")).toContainText(exact(longThings.totalTokens));
    await expect(page.getByTestId("detail-error")).toBeVisible();
    await snap("awkward/long-things");

    // A span with an empty name is still a row one can read and click.
    const unnamed = spanRow(page, longThings.emptyNameSpanId);
    await expect(unnamed.locator(".name-text")).toHaveText("(no name)");
    await unnamed.click();
    await expect(detail).toHaveAttribute("data-span-id", longThings.emptyNameSpanId);

    // A 2 MB input is over the 1 MB limit: only its first 64 KB are drawn, with a note, and the page stays usable.
    await spanRow(page, longThings.bigInputSpanId).click();
    await page.getByTestId("tab-input").click();
    const panel = page.getByTestId("panel-input");
    await expect(panel.getByTestId("json-huge-note")).toContainText("1.9 MB");
    await expect(panel.getByTestId("json-huge-note")).toContainText("only its first 64.0 KB are shown");
    await expect(panel.getByTestId("json-show-all")).toHaveCount(0);
    expect((await panel.locator("pre").innerText()).length).toBe(65_536);

    await page.goto(traceAt(state, main.tenant, main.namespace, manyModels.traceId));
    const stats = page.getByTestId("trace-stats");
    await expect(stats.locator(".chip")).toHaveCount(manyModels.models.length);
    const statsBox = await stats.boundingBox();
    for (const box of await stats.locator(".chip").evaluateAll((chips) => chips.map((chip) => chip.getBoundingClientRect()).map((rect) => ({ right: rect.right, bottom: rect.bottom })))) {
      expect(box.right).toBeLessThanOrEqual((statsBox?.x ?? 0) + (statsBox?.width ?? 0));
      expect(box.bottom).toBeLessThanOrEqual((statsBox?.y ?? 0) + (statsBox?.height ?? 0) + 1);
    }
    await snap("awkward/many-models");
  });

  test("7,000 spans under 70 parents fold, unfold and are searched without filling the page", async ({ page, state, snap }) => {
    const { main, wide } = state.odd;
    await page.goto(traceAt(state, main.tenant, main.namespace, wide.traceId));
    await expect(page.getByTestId("stat-spans")).toHaveText(exact(wide.spans));
    await expect(page.getByTestId("row-count")).toHaveText(`${exact(wide.spans)} of ${exact(wide.spans)} spans shown`);
    expect(await page.getByTestId("span-row").count()).toBeLessThan(80);
    await page.getByTestId("collapse-all").click();
    await expect(page.getByTestId("row-count")).toHaveText(`1 of ${exact(wide.spans)} spans shown`);
    await spanRow(page, wide.rootSpanId).getByTestId("twisty").click();
    await expect(page.getByTestId("row-count")).toHaveText(`${exact(wide.rootChildren + 1)} of ${exact(wide.spans)} spans shown`);

    const started = Date.now();
    await page.getByTestId("find-input").fill("needle");
    await expect(page.getByTestId("row-count")).toHaveText(`${exact(wide.needleSpanIds.length)} of ${exact(wide.spans)} spans match`);
    test.info().annotations.push({ type: "find", description: `find in ${exact(wide.spans)} spans: ${Date.now() - started} ms from typing to the list` });
    for (const id of wide.needleSpanIds.slice(0, 3)) await expect(spanRow(page, id)).toBeVisible();
    await snap("big-trace/wide-7000-find");
  });

  test("spans with impossible times and a parent cycle are drawn, not dropped", async ({ page, state, snap }) => {
    const { main, timeOdd, cycle } = state.odd;
    await page.goto(traceAt(state, main.tenant, main.namespace, timeOdd.traceId, "?view=waterfall"));
    await expect(page.getByTestId("span-row")).toHaveCount(timeOdd.spans);
    // Every bar lies inside its timeline, also for a span that starts before its parent or ends before it starts.
    const bars = await page.getByTestId("span-row").evaluateAll((rows) =>
      rows.map((row) => {
        const timeline = row.querySelector(".timeline")?.getBoundingClientRect();
        const bar = row.querySelector('[data-testid="bar"]')?.getBoundingClientRect();
        return { id: row.getAttribute("data-span-id"), left: (bar?.left ?? 0) - (timeline?.left ?? 0), right: (bar?.right ?? 0) - (timeline?.left ?? 0), width: timeline?.width ?? 0, barWidth: bar?.width ?? 0 };
      }),
    );
    for (const bar of bars) {
      expect(bar.left, String(bar.id)).toBeGreaterThanOrEqual(-0.5);
      expect(bar.right, String(bar.id)).toBeLessThanOrEqual(bar.width + 0.5);
      expect(bar.barWidth, String(bar.id)).toBeGreaterThan(0);
    }
    await spanRow(page, timeOdd.openSpanId).click();
    await expect(page.getByTestId("span-detail")).toContainText("not finished");
    await snap("awkward/impossible-times-waterfall");

    await page.goto(traceAt(state, main.tenant, main.namespace, cycle.traceId));
    await expect(page.getByTestId("span-row")).toHaveCount(cycle.spanIds.length);
    for (const id of cycle.spanIds) await expect(spanRow(page, id)).toBeVisible();
    // None of them has a parent to sit under: they are the "Parent not received" group, and the heading says why.
    await expect(page.getByTestId("orphan-heading")).toContainText("Parent not received");
    await expect(page.getByTestId("orphan-note")).toContainText("lead back to the span itself");
    await snap("awkward/parent-cycle");
  });
});

for (const size of [
  { width: 1041, height: 700 },
  { width: 1280, height: 720 },
]) {
  test.describe(`the deep trace in a ${size.width} x ${size.height} window, with a span selected`, () => {
    test.use({ viewport: size });

    test("nothing sticks out, deep names keep some room, and the ruler's labels do not collide", async ({ page, state, snap }) => {
      const { main, deep } = state.odd;
      await page.goto(traceAt(state, main.tenant, main.namespace, deep.traceId, `?span=${enc(deep.deepestSpanId)}`));
      const deepest = spanRow(page, deep.deepestSpanId);
      await expect(deepest).toBeVisible();
      await expectNoSidewaysOverflow(page);
      // Every tab of the detail panel is inside it.
      const panel = await page.getByTestId("span-detail").boundingBox();
      const raw = await page.getByTestId("tab-raw").boundingBox();
      expect((raw?.x ?? 0) + (raw?.width ?? 0)).toBeLessThanOrEqual((panel?.x ?? 0) + (panel?.width ?? 0));
      const name = deepest.locator(".name-text");
      expect((await name.boundingBox())?.width ?? 0).toBeGreaterThan(60);
      await expect(name).toHaveCSS("text-overflow", "ellipsis");
      await expect(spanRow(page, deep.spanIds[deep.spanIds.length - 2] ?? "").getByTestId("twisty")).toBeVisible();
      await snap(`layout/deep-tree-${size.width}`, { fullPage: false });

      await page.getByTestId("view-waterfall").click();
      await expect(deepest).toBeVisible();
      expect((await deepest.locator(".name-text").boundingBox())?.width ?? 0).toBeGreaterThan(30);
      const ticks = await page.locator('[data-testid="waterfall-ruler"] .tick').evaluateAll((items) =>
        items.filter((item) => getComputedStyle(item).display !== "none").map((item) => item.getBoundingClientRect()).map((box) => ({ left: box.left, right: box.right })),
      );
      expect(ticks.length).toBeGreaterThanOrEqual(2);
      for (let index = 1; index < ticks.length; index += 1) expect(ticks[index]?.left ?? 0).toBeGreaterThanOrEqual((ticks[index - 1]?.right ?? 0) - 1);
      await expectNoSidewaysOverflow(page);
      await snap(`layout/deep-waterfall-${size.width}`, { fullPage: false });
    });
  });
}
