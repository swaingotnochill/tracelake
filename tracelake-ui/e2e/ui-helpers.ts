// Helpers shared by the viewer specs.
import { expect, type Locator, type Page } from "@playwright/test";

const enc = encodeURIComponent;
/** Height of a results row (ResultsTable.tsx). */
const ROW_PX = 44;
/** Long enough for a search over the 10k-trace corpus on a busy machine. */
export const SEARCH_TIMEOUT_MS = 30_000;

/** Address of a namespace's search page, with optional URL parameters. */
export function searchUrl(tenant: string, namespace: string, params: Record<string, string | number> = {}): string {
  return withParams(`/ui/t/${enc(tenant)}/${enc(namespace)}`, params);
}

/** Address of a trace page, with optional URL parameters. */
export function traceUrl(tenant: string, namespace: string, traceId: string, params: Record<string, string | number> = {}): string {
  return withParams(`/ui/t/${enc(tenant)}/${enc(namespace)}/trace/${enc(traceId)}`, params);
}

function withParams(path: string, params: Record<string, string | number>): string {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) query.set(key, String(value));
  const text = query.toString();
  return text ? `${path}?${text}` : path;
}

export const exact = (value: number) => value.toLocaleString("en-US");

/**
 * Waits until the results list shows a finished search, and returns the total
 * it states. A total past the server's count limit ("10,000+") is returned as
 * that limit; resultTotal tells the two apart.
 */
export async function resultCount(page: Page): Promise<number> {
  return (await resultTotal(page)).total;
}

/** The stated total and whether it is capped ("10,000+"), once the search has finished. */
export async function resultTotal(page: Page): Promise<{ total: number; capped: boolean; text: string }> {
  const results = page.getByTestId("results");
  await expect(results).toBeVisible({ timeout: SEARCH_TIMEOUT_MS });
  await expect(results).toHaveAttribute("data-stale", "false", { timeout: SEARCH_TIMEOUT_MS });
  await expect(page.getByTestId("results-updating")).toHaveCount(0, { timeout: SEARCH_TIMEOUT_MS });
  const count = page.getByTestId("results-count");
  const text = await count.innerText();
  const total = Number(text.replace(/[,+]/g, ""));
  expect(await count.getAttribute("data-total")).toBe(String(total));
  return { total, capped: (await count.getAttribute("data-capped")) === "true", text };
}

export async function expectResultCount(page: Page, expected: number, capped = false): Promise<void> {
  await expect(async () => expect(await resultTotal(page)).toMatchObject({ total: expected, capped })).toPass({ timeout: SEARCH_TIMEOUT_MS });
}

/** Ids of the result rows currently in the page, in list order. */
export async function renderedTraceIds(page: Page): Promise<string[]> {
  return page.getByTestId("result-row").evaluateAll((rows) =>
    rows
      .map((row) => ({ id: row.getAttribute("data-trace-id") ?? "", index: Number(row.getAttribute("data-index")) }))
      .sort((left, right) => left.index - right.index)
      .map((row) => row.id),
  );
}

/** The first rows of the list, once it shows a finished search. */
export async function firstTraceIds(page: Page, count: number): Promise<string[]> {
  await resultCount(page);
  return (await renderedTraceIds(page)).slice(0, count);
}

/**
 * Scrolls the results to their end, a screenful at a time, and returns every
 * trace id in list order by the row index the page gives each row. Fails on a
 * row index seen with two different traces.
 */
export async function scrollToEnd(page: Page, timeoutMs = 120_000): Promise<string[]> {
  const scroller = page.getByTestId("results-scroll");
  const byIndex = new Map<number, string>();
  const started = Date.now();
  await scroller.evaluate((element) => element.scrollTo(0, 0));
  await expect(page.locator('[data-testid="result-row"][data-index="0"]')).toBeVisible();
  for (;;) {
    const rows = await page.getByTestId("result-row").evaluateAll((items) => items.map((row) => [Number(row.getAttribute("data-index")), row.getAttribute("data-trace-id") ?? ""] as const));
    for (const [index, id] of rows) {
      const seen = byIndex.get(index);
      if (seen !== undefined && seen !== id) throw new Error(`row ${index} was ${seen}, then ${id}`);
      byIndex.set(index, id);
    }
    if (await page.getByTestId("results-end").isVisible()) break;
    if (Date.now() - started > timeoutMs) throw new Error(`the end of the results was not reached in ${timeoutMs} ms (${byIndex.size} rows seen)`);
    // A screenful and a few rows at a time: the list draws a dozen rows beyond each edge of the
    // screen, so none is skipped once the rows for the new position are drawn, which is waited for.
    const target = await scroller.evaluate((element, rowPx) => {
      element.scrollBy(0, element.clientHeight + 4 * rowPx);
      return Math.floor(element.scrollTop / rowPx);
    }, ROW_PX);
    await page
      .locator(`[data-testid="result-row"][data-index="${target}"]`)
      .waitFor({ state: "attached", timeout: 2000 })
      .catch(() => undefined);
  }
  const indexes = [...byIndex.keys()].sort((left, right) => left - right);
  expect(indexes.every((index, position) => index === position), "every row index from 0 on was seen").toBe(true);
  return indexes.map((index) => byIndex.get(index) ?? "");
}

/** Opens "Add filter" and picks a kind; the kind's editor is then open. */
export async function openAddFilter(page: Page, kind: string): Promise<Locator> {
  await page.getByTestId("add-filter").click();
  await page.getByTestId(`add-filter-${kind}`).click();
  const editor = page.getByTestId("filter-editor");
  await expect(editor).toHaveAttribute("data-kind", kind);
  return editor;
}

/** Applies the open filter editor. */
export async function applyFilter(page: Page): Promise<void> {
  await page.getByTestId("filter-apply").click();
  await expect(page.getByTestId("filter-editor")).toHaveCount(0);
}

/** The chip of one filter ("status", "where:0", "score:1", ...). */
export function chip(page: Page, id: string): Locator {
  return page.locator(`[data-testid="filter-chips"] [data-chip="${id}"]`);
}

/** Every search request the page sends from now on, as parsed bodies. */
export function searchBodies(page: Page): Record<string, unknown>[] {
  const bodies: Record<string, unknown>[] = [];
  page.on("request", (request) => {
    if (request.method() === "POST" && new URL(request.url()).pathname === "/v1/traces/search") bodies.push(request.postDataJSON() as Record<string, unknown>);
  });
  return bodies;
}

export function spanRow(page: Page, spanId: string): Locator {
  return page.locator(`[data-testid="span-row"][data-span-id="${spanId}"]`);
}

/** Ids of the span rows currently in the page, top to bottom. */
export async function renderedSpanIds(page: Page): Promise<string[]> {
  return page.getByTestId("span-row").evaluateAll((rows) =>
    rows
      .map((row) => ({ id: row.getAttribute("data-span-id") ?? "", top: row.getBoundingClientRect().top }))
      .sort((left, right) => left.top - right.top)
      .map((row) => row.id),
  );
}

/** The page is never blank: the frame is there and something is written in the main area. */
export async function expectNotBlank(page: Page): Promise<void> {
  await expect(page.getByTestId("brand")).toBeVisible();
  await expect(page.getByTestId("sidebar")).toBeVisible();
  const text = await page.locator("main").innerText();
  expect(text.trim().length).toBeGreaterThan(10);
}

/**
 * Scrolls an element from top to bottom in steps, one per animation frame,
 * and reports how long the frames took. Used to check that long lists stay smooth.
 */
export async function scrollFrames(scroller: Locator, steps: number): Promise<{ average: number; worst: number; frames: number }> {
  return scroller.evaluate(async (element, count) => {
    const distance = element.scrollHeight - element.clientHeight;
    const times: number[] = [];
    let last = performance.now();
    for (let step = 1; step <= count; step += 1) {
      element.scrollTop = (distance * step) / count;
      await new Promise<void>((resolve) => requestAnimationFrame(() => resolve()));
      const now = performance.now();
      times.push(now - last);
      last = now;
    }
    const total = times.reduce((sum, time) => sum + time, 0);
    return { average: total / times.length, worst: Math.max(...times), frames: times.length };
  }, steps);
}

/**
 * Scrolling budget for long lists: the average frame and the slowest frame of
 * a run. Measured with Chrome's software rendering on a 4-core machine that
 * was busy with other jobs (load average 8 to 16):
 *   only the rows on screen in the page:   average 30 to 72 ms, slowest 55 to 336 ms
 *   all 5,000 rows in the page:            average 753 to 1,067 ms, slowest 2,694 to 4,460 ms
 * The budgets sit between the two, so they hold on a loaded machine and still
 * fail when a list stops being virtualised or its rows become slow to draw.
 */
export const FRAME_BUDGET_MS = 200;
export const WORST_FRAME_BUDGET_MS = 1500;
const SCROLL_ATTEMPTS = 3;

/**
 * Scrolls a list top to bottom up to three times and checks the best run
 * against the budget; frame times depend on what else the machine is doing.
 * `afterRun` is for the checks that do not: how many rows are in the page.
 * Returns a description of every run for the test's annotations.
 */
export async function expectSmoothScroll(scroller: Locator, afterRun: () => Promise<void>): Promise<string> {
  const runs: { average: number; worst: number }[] = [];
  for (let attempt = 0; attempt < SCROLL_ATTEMPTS; attempt++) {
    const frames = await scrollFrames(scroller, 120);
    runs.push(frames);
    await afterRun();
    if (frames.average < FRAME_BUDGET_MS && frames.worst < WORST_FRAME_BUDGET_MS) break;
    // Far over budget is not a busy moment; another run would not change the answer.
    if (frames.average > 2 * FRAME_BUDGET_MS) break;
  }
  const best = runs.reduce((left, right) => (right.average < left.average ? right : left));
  const measured = runs.map((run) => `average ${run.average.toFixed(1)} ms, worst ${run.worst.toFixed(1)} ms`).join("; ");
  expect(best.average, `average frame while scrolling (${measured})`).toBeLessThan(FRAME_BUDGET_MS);
  expect(best.worst, `slowest frame while scrolling (${measured})`).toBeLessThan(WORST_FRAME_BUDGET_MS);
  return measured;
}
