// Debugging on the trace page: the "Parent not received" group, the span
// details (all fields, the attributes table, input and output as a JSON
// tree, payloads over 1 MB), jumping between errors and to the longest and
// the most costly span, the critical path, the keys (Enter, Esc, s among them), the summary with its per-model table,
// deleting a trace, "Compare with…", and how fast a 2,000-span trace opens.
//
// The traces are written by this file into namespaces of their own
// (acme/e2e-debug, acme/e2e-delete) and removed again, so the generated
// corpora and their counts stay as they are.
import type { APIRequestContext, Browser, BrowserContext, Page } from "@playwright/test";
import path from "node:path";
import { criticalPath } from "../src/lib/criticalPath";
import { cost } from "../src/lib/format";
import { buildTree } from "../src/lib/tree";
import { expect, test } from "./fixtures";
import { DEBUG_BIG_OUTPUT_CHARS, DEBUG_LIST_ITEMS, DEBUG_LONG_TEXT_CHARS, DEBUG_MANY_ENTRIES, PARALLEL_OFF_PATH, PARALLEL_ON_PATH, debugTrace, displayOrder, manyEntriesTrace, parallelTrace, wideTrace } from "./harness/debug-corpus";
import { screenshotsDir } from "./harness/paths";
import type { Span } from "./harness/span";
import { exact, expectSmoothScroll, renderedSpanIds, resultCount, searchUrl, spanRow, traceUrl } from "./ui-helpers";

const TENANT = "acme";
const DEBUG_NS = "e2e-debug";
const DELETE_NS = "e2e-delete";
/** Different on every run, so a trace left by a run that was killed never gets in the way. */
const RUN = Date.now().toString(36);
const DEBUG_ID = `debug-${RUN}`;
const WIDE_ID = `wide-2000-${RUN}`;
const PARALLEL_ID = `parallel-${RUN}`;
const WIDE_SPANS = 2000;
const MAX_RENDERED_ROWS = 90;

const enc = encodeURIComponent;
const bearer = (token: string | undefined) => (token ? { authorization: `Bearer ${token}` } : undefined);
const tracePath = (namespace: string, traceId: string) => `/v1/traces/${TENANT}/${enc(namespace)}/${enc(traceId)}`;

async function ingest(request: APIRequestContext, baseUrl: string, spans: Span[], token?: string): Promise<void> {
  const response = await request.post(`${baseUrl}/v1/spans`, { data: { spans }, headers: bearer(token) });
  expect(response.status(), `POST /v1/spans to ${baseUrl}: ${await response.text()}`).toBe(200);
}

async function removeTrace(request: APIRequestContext, baseUrl: string, namespace: string, traceId: string, token?: string): Promise<void> {
  await request.delete(`${baseUrl}${tracePath(namespace, traceId)}`, { headers: bearer(token) });
}

/** A three-span trace; `marker` ends up in the root's name, where the results list shows it. */
function smallTrace(namespace: string, traceId: string, marker: string): Span[] {
  return debugTrace(TENANT, namespace, traceId)
    .filter((one) => ["debug-agent", "plan", "slow-tool"].includes(one.span_id))
    .map((one) => ({ ...one, parent_span_id: one.parent_span_id === null ? null : "debug-agent", status: "ok" as const, error: null, name: one.span_id === "debug-agent" ? marker : one.name }));
}

/** Where a screenshot of a page outside the `page` fixture (another server, another token) goes: beside the ones `snap` takes. */
const shot = (name: string) => ({ path: path.join(screenshotsDir, `${name}.png`) });
const selectedSpan = (page: Page) => page.getByTestId("span-detail");
const param = (page: Page, name: string) => new URL(page.url()).searchParams.get(name);
const resultRow = (page: Page, traceId: string) => page.locator(`[data-testid="result-row"][data-trace-id="${traceId}"]`);

/** A browser context on the auth server with a token already saved, as after "Save and retry". */
async function withToken(browser: Browser, baseURL: string, token: string): Promise<BrowserContext> {
  const context = await browser.newContext({ baseURL });
  await context.addInitScript((saved) => window.localStorage.setItem("tracelake.token", saved), token);
  return context;
}

const spans = debugTrace(TENANT, DEBUG_NS, DEBUG_ID);
const ordered = displayOrder(spans);
const failedIds = ordered.filter((one) => one.status !== "ok").map((one) => one.span_id);
const byId = new Map(spans.map((one) => [one.span_id, one]));
const need = (id: string): Span => {
  const found = byId.get(id);
  if (!found) throw new Error(`the debug trace has no span ${id}`);
  return found;
};

test.describe("debugging a trace", () => {
  test.beforeAll(async ({ playwright, state }) => {
    const request = await playwright.request.newContext();
    await ingest(request, state.main.baseUrl, spans);
    await request.dispose();
  });

  test.afterAll(async ({ playwright, state }) => {
    const request = await playwright.request.newContext();
    await removeTrace(request, state.main.baseUrl, DEBUG_NS, DEBUG_ID);
    await request.dispose();
  });

  test("the trace this file wrote is the one the server holds", async ({ request }) => {
    const response = await request.get(tracePath(DEBUG_NS, DEBUG_ID));
    expect(response.status()).toBe(200);
    const stored: Span[] = (await response.json()).spans;
    expect(stored.map((one) => one.span_id).sort()).toEqual(spans.map((one) => one.span_id).sort());
    expect(failedIds).toEqual(["debug-agent", "search-1", "search-2", "summarise", "failing-tool", "review-retry", "late-2"]);
  });

  test.describe("spans whose parent was not received", () => {
    test("are listed under a 'Parent not received' heading, after the real roots, in the tree and in the waterfall", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      await expect(page.getByTestId("span-row")).toHaveCount(spans.length);
      const heading = page.getByTestId("orphan-heading");
      await expect(heading).toContainText("Parent not received");
      // Two spans are without their parent; the child of one of them sits under it, and the heading says so.
      await expect(heading.getByTestId("orphan-count")).toHaveText("2 spans");
      await expect(heading.getByTestId("orphan-below")).toHaveText("with 1 more under them");
      await expect(heading).toContainText("not in this trace");

      // Top to bottom: the root and everything under it, the heading, then the two late spans (one with its child).
      expect(await renderedSpanIds(page)).toEqual(ordered.map((one) => one.span_id));
      const top = async (locator: ReturnType<Page["getByTestId"]>) => (await locator.boundingBox())?.y ?? Number.NaN;
      const headingTop = await top(heading);
      expect(headingTop).toBeGreaterThan(await top(spanRow(page, "big-output")));
      expect(await top(spanRow(page, "late-1"))).toBeGreaterThan(headingTop);
      expect(await top(spanRow(page, "late-1")) - headingTop).toBeLessThan(30);
      for (const id of ["late-1", "late-2"]) {
        await expect(spanRow(page, id)).toHaveAttribute("data-depth", "0");
        await expect(spanRow(page, id).getByTestId("orphan-mark")).toHaveAttribute("title", /was not received/);
      }
      await expect(page.getByTestId("orphan-mark")).toHaveCount(2);
      await expect(spanRow(page, "late-2-child")).toHaveAttribute("data-depth", "1");
      await snap("debug/parent-not-received-tree");

      // The details of such a span name the parent that never came.
      await spanRow(page, "late-2").click();
      await expect(page.getByTestId("detail-parent")).toContainText("never-sent-2");
      await expect(page.getByTestId("detail-parent")).toContainText("not received");

      await page.getByTestId("view-waterfall").click();
      await expect(page.getByTestId("span-rows")).toHaveAttribute("data-view", "waterfall");
      await expect(heading.getByTestId("orphan-count")).toHaveText("2 spans");
      expect(await renderedSpanIds(page)).toEqual(ordered.map((one) => one.span_id));
      expect(await top(spanRow(page, "late-1"))).toBeGreaterThan(await top(heading));
      await expect(spanRow(page, "late-1").getByTestId("bar")).toBeVisible();
      await snap("debug/parent-not-received-waterfall");
    });

    test("the heading stays with its spans when everything is folded and when 'find' narrows the list", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      await page.getByTestId("collapse-all").click();
      await expect(page.getByTestId("span-row")).toHaveCount(3);
      expect(await renderedSpanIds(page)).toEqual(["debug-agent", "late-1", "late-2"]);
      await expect(page.getByTestId("orphan-heading")).toBeVisible();
      await snap("debug/parent-not-received-folded");

      // A match among the late spans keeps the heading; a match only under the root drops it.
      await page.getByTestId("expand-all").click();
      await page.getByTestId("find-input").fill("late-2-child");
      await expect(page.getByTestId("row-count")).toContainText("1 of");
      expect(await renderedSpanIds(page)).toEqual(["late-2", "late-2-child"]);
      await expect(page.getByTestId("orphan-heading")).toBeVisible();
      await page.getByTestId("find-input").fill("slow-tool");
      await expect(page.getByTestId("row-count")).toContainText("1 of");
      await expect(page.getByTestId("orphan-heading")).toHaveCount(0);
    });

    test("a trace without such spans has no heading; arrow keys step over the heading", async ({ page, state }) => {
      await page.goto(traceUrl(TENANT, "edge", state.corpora.edge.twoRoots.traceId));
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await expect(page.getByTestId("orphan-heading")).toHaveCount(0);

      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "big-output" }));
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "big-output");
      await page.getByTestId("rows-scroll").focus();
      await page.keyboard.press("ArrowDown");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "late-1");
      await page.keyboard.press("ArrowUp");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "big-output");
    });
  });

  test.describe("span details", () => {
    test("the overview shows every field of the span", async ({ page, snap }) => {
      const verdict = need("verdict");
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "verdict" }));
      const detail = selectedSpan(page);
      await expect(detail.getByTestId("detail-name")).toHaveText("verdict");
      await expect(detail.getByTestId("detail-status")).toHaveText("ok");
      await expect(detail.getByTestId("detail-span-id")).toHaveText("verdict");
      await expect(detail.getByTestId("detail-parent")).toHaveText("debug-agent");
      await expect(detail.getByTestId("detail-duration")).toHaveText("3.00 s");
      await expect(detail.getByTestId("detail-model")).toHaveText("gemini-2.5-flash (google)");
      await expect(detail.getByTestId("detail-tokens")).toHaveText("42,000 total (40,000 prompt + 2,000 completion)");
      await expect(detail.getByTestId("detail-cost")).toContainText(String(verdict.cost_usd));
      await expect(detail.getByTestId("detail-trace")).toHaveText(`${DEBUG_ID} in ${TENANT} / ${DEBUG_NS}`);
      await expect(detail.getByTestId("panel-overview")).toContainText("2026-11-03 08:00:48.000");
      await expect(detail.getByTestId("panel-overview")).toContainText("2026-11-03 08:00:51.000");
      await expect(detail.getByTestId("panel-overview")).toContainText("The export failed.");
      await expect(detail.getByTestId("panel-overview")).toContainText("Give a verdict.");

      // The root has the rest: an error, tags, scores.
      await spanRow(page, "debug-agent").click();
      await expect(detail.getByTestId("detail-status")).toHaveText("error");
      await expect(detail.getByTestId("detail-error")).toContainText("2 steps failed");
      await expect(detail.getByTestId("detail-parent")).toHaveText("none (root span)");
      await expect(detail.getByTestId("detail-scores")).toHaveText("helpfulness: 0.25");
      await expect(detail.getByTestId("panel-overview")).toContainText("debug");
      await snap("debug/detail-all-fields");

      // And the raw tab is the span exactly as the server has it.
      await detail.getByTestId("tab-raw").click();
      for (const field of ["tenant_id", "namespace", "trace_id", "span_id", "parent_span_id", "span_type", "name", "start_time", "end_time", "status", "attributes", "input", "output", "tokens", "cost_usd", "model", "provider", "error", "tags", "scores"]) {
        await expect(detail.getByTestId("panel-raw"), `the raw tab shows "${field}"`).toContainText(`"${field}":`);
      }
    });

    test("attributes are a table of path, value and type that a filter box narrows; the filter is in the address", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "debug-agent", tab: "attributes" }));
      const rows = page.getByTestId("attribute-row");
      const cells = () => rows.evaluateAll((list) => list.map((row) => [...row.querySelectorAll("td")].map((cell) => cell.textContent ?? "")));
      await expect(rows).toHaveCount(9);
      // In the order the server returns them: it sorts the keys of an object.
      expect(await cells()).toEqual([
        ["customer.seats", "40", "number"],
        ["customer.tier", '"enterprise"', "string"],
        ["customer.trial", "false", "boolean"],
        ["flags[0]", '"beta"', "string"],
        ["flags[1]", '"dark-mode"', "string"],
        ["notes", "{}", "empty object"],
        ["quote", '"say \\"hi\\"\\nthen leave"', "string"],
        ["region", '"eu-west-1"', "string"],
        ['["space key"]', '"kept as it is"', "string"],
      ]);
      await expect(page.getByTestId("attributes-count")).toHaveText("9 attributes");
      await snap("debug/attributes-table");

      // By path...
      const box = page.getByTestId("attributes-filter");
      await box.fill("customer");
      await expect(rows).toHaveCount(3);
      await expect(page.getByTestId("attributes-count")).toHaveText("3 of 9 attributes");
      await expect.poll(() => param(page, "attr")).toBe("customer");
      await snap("debug/attributes-filtered");
      // ...by value, in any letter case...
      await box.fill("EU-WEST");
      await expect(rows).toHaveCount(1);
      await expect(rows.first()).toHaveAttribute("data-path", "region");
      // ...and a reload shows the same rows.
      await expect.poll(() => param(page, "attr")).toBe("EU-WEST");
      await page.reload();
      await expect(page.getByTestId("attributes-filter")).toHaveValue("EU-WEST");
      await expect(rows).toHaveCount(1);

      await page.getByTestId("attributes-filter").fill("no such thing");
      await expect(page.getByTestId("attributes-no-match")).toContainText("no such thing");
      await expect(rows).toHaveCount(0);
      await snap("debug/attributes-no-match");
      // A value is found by what it says (quotes and all), not only by how JSON writes it.
      await page.getByTestId("attributes-filter").fill('say "hi"');
      await expect(rows).toHaveCount(1);
      await expect(rows.first()).toHaveAttribute("data-path", "quote");
      // Escape leaves the box and keeps the text, as in the find box: the page's keys work again.
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("attributes-filter")).not.toBeFocused();
      await expect(page.getByTestId("attributes-filter")).toHaveValue('say "hi"');
      await page.keyboard.press("j");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "plan");
      await spanRow(page, "debug-agent").click();
      await page.getByTestId("attributes-filter").fill("");
      await expect(rows).toHaveCount(9);
      await expect.poll(() => param(page, "attr")).toBeNull();

      // A span without attributes says so.
      await spanRow(page, "plan").click();
      await expect(page.getByTestId("attributes-empty")).toBeVisible();
    });

    test("input and output are JSON trees: nodes fold and unfold, and what was opened is in the address", async ({ page, browser, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "deep-payload", tab: "input" }));
      const panel = page.getByTestId("panel-input");
      const tree = panel.getByTestId("json-tree");
      // Three levels are open; "c" starts closed and says what it holds.
      await expect(tree).toContainText('"b": {');
      await expect(tree).not.toContainText('"d"');
      const closed = tree.getByTestId("json-closed");
      await expect(closed).toHaveCount(1);
      await expect(closed).toHaveAttribute("data-summary", "1 key");
      await snap("debug/json-tree", { fullPage: false });

      // Open it, and the level below it.
      await closed.click();
      await expect(tree).toContainText('"d": {');
      await tree.getByTestId("json-closed").click();
      await expect(tree).toContainText('"e": "deep down"');
      await expect.poll(() => param(page, "j")).toContain("input/a/b/c/d");

      // Fold a node that starts open.
      await tree.locator('[data-testid="json-fold"][data-key="input/a"]').click();
      await expect(tree).not.toContainText('"b"');
      await expect(tree.locator('[data-testid="json-fold"][data-key="input/a"]')).toHaveAttribute("aria-expanded", "false");
      await tree.locator('[data-testid="json-fold"][data-key="input/a"]').click();
      await expect(tree).toContainText('"e": "deep down"');
      await snap("debug/json-tree-opened", { fullPage: false });

      // A pasted link opens the same nodes.
      const context = await browser.newContext();
      const pasted = await context.newPage();
      await pasted.goto(page.url());
      await expect(pasted.getByTestId("panel-input").getByTestId("json-tree")).toContainText('"e": "deep down"');
      await context.close();

      // Another span starts from the default again.
      await spanRow(page, "plan").click();
      await expect.poll(() => param(page, "j")).toBeNull();
      await expect(page.getByTestId("panel-input").getByTestId("json-tree")).toContainText('"role": "system"');
    });

    test("long texts and long lists are cut short, each with a way to see all of it", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "deep-payload", tab: "input" }));
      const panel = page.getByTestId("panel-input");
      const text = async () => (await panel.locator("pre").innerText()).length;
      const numbers = panel.locator(".json-number");
      // The 5,000-character text is cut to 2,000, the 250-item list to 100.
      await expect(panel.getByTestId("json-more-text")).toHaveText(`show all ${exact(DEBUG_LONG_TEXT_CHARS)} characters`);
      await expect(numbers).toHaveCount(100);
      await expect(panel.getByTestId("json-more-entries")).toContainText(`the other ${DEBUG_LIST_ITEMS - 100} of ${DEBUG_LIST_ITEMS} items`);
      expect(await text()).toBeLessThan(4000);
      await panel.getByTestId("json-more-entries").scrollIntoViewIfNeeded();
      await snap("debug/json-cut-short", { fullPage: false });

      // One at a time...
      await panel.getByTestId("json-more-text").click();
      expect(await text()).toBeGreaterThan(DEBUG_LONG_TEXT_CHARS);
      await expect(numbers).toHaveCount(100);
      await panel.getByTestId("json-less-text").click();
      expect(await text()).toBeLessThan(4000);
      await panel.getByTestId("json-more-entries").click();
      await expect(numbers).toHaveCount(DEBUG_LIST_ITEMS);
      await page.reload();
      await expect(numbers).toHaveCount(DEBUG_LIST_ITEMS);

      // ...or everything at once.
      await panel.getByTestId("json-show-all").click();
      await expect(panel.getByTestId("json-show-all")).toHaveCount(0);
      await expect(panel.getByTestId("json-more-text")).toHaveCount(0);
      expect(await text()).toBeGreaterThan(DEBUG_LONG_TEXT_CHARS);
      await expect.poll(() => param(page, "full")).toBe("true");

      // Output that is plain text stays plain text.
      await page.getByTestId("tab-output").click();
      await expect(page.getByTestId("panel-output").locator("pre")).toHaveText("plain text, not JSON");
      await expect(page.getByTestId("panel-output").getByTestId("json-size")).toHaveText("text, 20 B");
      await expect(page.getByTestId("panel-output").getByTestId("json-tree")).toHaveCount(0);
    });

    test("of a payload over 1 MB only the first 64 KB is shown, with a note; Copy still copies all of it", async ({ page, context, snap }) => {
      await context.grantPermissions(["clipboard-read", "clipboard-write"]);
      const whole = JSON.stringify(need("big-output").output, null, 2);
      expect(whole.length).toBeGreaterThan(1_048_576);
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "big-output", tab: "output" }));
      const panel = page.getByTestId("panel-output");
      await expect(panel.getByTestId("json-view")).toHaveAttribute("data-huge", "true");
      const note = panel.getByTestId("json-huge-note");
      await expect(note).toContainText("1,200,011 bytes of JSON (1.1 MB)");
      await expect(note).toContainText("only its first 64.0 KB are shown");
      await expect(note).toContainText("Copy copies all of it");
      await expect(panel.getByTestId("json-size")).toHaveText("JSON, 1.1 MB");
      const shown = await panel.locator("pre").evaluate((pre) => pre.textContent ?? "");
      expect(shown.length).toBe(65_536);
      expect(whole.startsWith(shown)).toBe(true);
      await expect(panel.getByTestId("json-tree")).toHaveCount(0);
      await expect(panel.getByTestId("json-show-all")).toHaveCount(0);
      await snap("debug/payload-over-1mb", { fullPage: false });

      await panel.getByTestId("json-copy").click();
      await expect(panel.getByTestId("json-copy")).toContainText("Copied");
      const copied = await page.evaluate(() => navigator.clipboard.readText());
      expect(copied.length).toBe(whole.length);
      expect(copied.length).toBeGreaterThan(DEBUG_BIG_OUTPUT_CHARS);

      // "Show all" in the address does not lift the limit; the input next to it, 21 bytes, is a tree as usual.
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "big-output", tab: "output", full: "true" }));
      await expect(panel.getByTestId("json-huge-note")).toBeVisible();
      expect((await panel.locator("pre").evaluate((pre) => pre.textContent ?? "")).length).toBe(65_536);
      await page.getByTestId("tab-input").click();
      await expect(page.getByTestId("panel-input").getByTestId("json-tree")).toContainText('"file": "export.csv"');
    });
  });

  test("a payload of 150,000 entries never stalls the page: 'Show everything' draws a bounded part and says so", async ({ page, request, state, snap }) => {
    const traceId = `many-${RUN}`;
    await ingest(request, state.main.baseUrl, manyEntriesTrace(TENANT, DEBUG_NS, traceId));
    await page.goto(traceUrl(TENANT, DEBUG_NS, traceId, { span: "many-entries", tab: "input" }));
    const panel = page.getByTestId("panel-input");
    // Under 1 MB, so a tree: the first hundred entries.
    await expect(panel.getByTestId("json-view")).toHaveAttribute("data-huge", "false");
    await expect(panel.locator(".json-number")).toHaveCount(100);
    await expect(panel.getByTestId("json-more-entries")).toContainText(`of ${exact(DEBUG_MANY_ENTRIES)} items`);

    // How long the page is busy after a click, by its own clock: from the click to the second frame after it.
    const busy = async (click: () => Promise<void>) => {
      await page.evaluate(() => {
        const marks = window as unknown as { __clicked?: number; __settled?: number };
        marks.__settled = undefined;
        document.addEventListener(
          "click",
          () => {
            marks.__clicked = performance.now();
            requestAnimationFrame(() => requestAnimationFrame(() => (marks.__settled = performance.now())));
          },
          { once: true, capture: true },
        );
      });
      await click();
      await page.waitForFunction(() => (window as unknown as { __settled?: number }).__settled !== undefined, undefined, { timeout: 30_000 });
      return page.evaluate(() => {
        const marks = window as unknown as { __clicked: number; __settled: number };
        return marks.__settled - marks.__clicked;
      });
    };
    const times: string[] = [];
    const all = await busy(() => panel.getByTestId("json-show-all").click());
    times.push(`Show everything ${Math.round(all)} ms`);
    await expect(panel.getByTestId("json-stopped-note")).toContainText("Only the first 3,000 lines are drawn");
    await expect(panel.getByTestId("json-tree")).toHaveAttribute("data-lines", "3000");
    expect(await panel.locator(".json-line").count()).toBe(3000);
    await expect.poll(() => param(page, "full")).toBe("true");
    await snap("debug/many-entries-bounded", { fullPage: false });
    // Other parts of the page answer as usual.
    times.push(`to the output tab ${Math.round(await busy(() => page.getByTestId("tab-output").click()))} ms`);
    await expect(page.getByTestId("panel-output")).toContainText('"ok": true');
    times.push(`back to the input tab ${Math.round(await busy(() => page.getByTestId("tab-input").click()))} ms`);

    // The link with full=true opens as quickly; so does opening the list by hand instead.
    const started = Date.now();
    await page.reload();
    await expect(panel.getByTestId("json-stopped-note")).toBeVisible();
    times.push(`reload with full=true ${Date.now() - started} ms`);
    await page.goto(traceUrl(TENANT, DEBUG_NS, traceId, { span: "many-entries", tab: "input" }));
    times.push(`show the other 149,900 ${Math.round(await busy(() => panel.getByTestId("json-more-entries").click()))} ms`);
    await expect(panel.getByTestId("json-stopped-note")).toBeVisible();
    expect(await panel.locator(".json-line").count()).toBe(3000);
    test.info().annotations.push({ type: "timing", description: times.join("; ") });
    console.log(`[timing] 150,000 entries: ${times.join("; ")}`);
    // About a second is the most any of these clicks may hold the page; twice that allows for a busy machine.
    expect(all, times.join("; ")).toBeLessThan(2000);

    // Its other span has attributes that are an empty object: that is "no attributes".
    await spanRow(page, "no-attributes").click();
    await page.getByTestId("tab-attributes").click();
    await expect(page.getByTestId("attributes-empty")).toHaveText("This span has no attributes.");
    await removeTrace(request, state.main.baseUrl, DEBUG_NS, traceId);
  });

  test.describe("moving through a trace", () => {
    test("'Next error' and the arrow beside it go through the failed spans in list order, and round at the ends", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      const position = page.getByTestId("error-position");
      await expect(position).toHaveText(`${failedIds.length} failed spans`);
      for (const [index, id] of failedIds.entries()) {
        await page.getByTestId("next-error").click();
        await expect(selectedSpan(page)).toHaveAttribute("data-span-id", id);
        await expect(spanRow(page, id)).toHaveAttribute("aria-selected", "true");
        await expect(position).toHaveText(`${index + 1} of ${failedIds.length}`);
        await expect.poll(() => param(page, "span")).toBe(id);
      }
      await snap("debug/next-error-last");
      // After the last one comes the first again; before the first, the last.
      await page.getByTestId("next-error").click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[0] ?? "");
      await page.getByTestId("prev-error").click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds.at(-1) ?? "");
      await page.getByTestId("prev-error").click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds.at(-2) ?? "");
      // From a span that did not fail, "next" is the next failed one below it.
      await spanRow(page, "slow-tool").click();
      await expect(position).toHaveText(`${failedIds.length} failed spans`);
      await page.getByTestId("next-error").click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "failing-tool");
      await expect(page.getByTestId("next-error")).toHaveAttribute("title", /error or timeout/);
    });

    test("j and k move to the next and previous span, e and Shift+E to the next and previous error, / to the find box", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      await expect(page.getByTestId("span-row")).toHaveCount(spans.length);
      const ids = ordered.map((one) => one.span_id);
      // Nothing selected: j starts at the top.
      await page.keyboard.press("j");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", ids[0] ?? "");
      await page.keyboard.press("j");
      await page.keyboard.press("j");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", ids[2] ?? "");
      await page.keyboard.press("k");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", ids[1] ?? "");
      // k at the top stays at the top.
      await page.keyboard.press("k");
      await page.keyboard.press("k");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", ids[0] ?? "");

      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[1] ?? "");
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[2] ?? "");
      await page.keyboard.press("Shift+E");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[1] ?? "");
      await page.keyboard.press("Shift+E");
      await page.keyboard.press("Shift+E");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds.at(-1) ?? "");
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[0] ?? "");

      // "/" puts the cursor in the find box without typing a slash; letters typed there are text, not commands.
      await page.keyboard.press("/");
      const find = page.getByTestId("find-input");
      await expect(find).toBeFocused();
      await expect(find).toHaveValue("");
      await page.keyboard.type("review");
      await expect(find).toHaveValue("review");
      await expect(page.getByTestId("row-count")).toContainText("2 of");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[0] ?? "");
      // Escape hands the keys back; under a find text, e stays among the failed spans that match.
      await page.keyboard.press("Escape");
      await expect(find).not.toBeFocused();
      await expect(find).toHaveValue("review");
      // The list now holds the root (it leads to the matches) and the two matches; two of the three failed.
      await expect(page.getByTestId("error-position")).toHaveAttribute("data-of", "2");
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "review-retry");
      await expect(page.getByTestId("error-position")).toHaveText("2 of 2");
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "debug-agent");
      await page.keyboard.press("j");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "review");
      await snap("debug/keys-under-find");

      // With Caps Lock on the letters arrive as capitals: they do the same, and Shift still means "previous".
      await page.keyboard.press("K");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "debug-agent");
      await page.keyboard.press("E");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "review-retry");
      await page.keyboard.press("J");
      await page.keyboard.press("K");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "review");

      // Keys with Ctrl or Alt are the browser's, and keys typed into the attribute filter are text.
      await page.keyboard.press("Control+j");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "review");
      await page.getByTestId("tab-attributes").click();
      await spanRow(page, "debug-agent").click();
      await page.getByTestId("attributes-filter").pressSequentially("jke");
      await expect(page.getByTestId("attributes-filter")).toHaveValue("jke");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "debug-agent");
    });

    test("e opens folded parents to show the error, and scrolls to it", async ({ page }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { fold: "all", span: "summarise" }));
      await expect(page.getByTestId("span-row")).toHaveCount(3);
      await page.keyboard.press("e");
      // failing-tool sits under "tools" under the root: both are opened, nothing else.
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "failing-tool");
      await expect(spanRow(page, "failing-tool")).toBeInViewport();
      await expect(spanRow(page, "failing-tool")).toHaveAttribute("aria-selected", "true");
      await expect(spanRow(page, "tools")).toHaveAttribute("aria-expanded", "true");
    });

    test("the 'Keys' hint lists the keys", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      await expect(page.getByTestId("keys-list")).toBeHidden();
      await page.getByTestId("keys-hint").locator("summary").click();
      const list = page.getByTestId("keys-list");
      await expect(list).toBeVisible();
      for (const line of ["j next span", "k previous span", "e next error or timeout", "Shift+E previous error or timeout", "s slowest span", "Enter open the selected span's details", "Esc back to the results", "/ find in trace", "0 zoom out (waterfall)"]) {
        await expect(list).toContainText(line.replace(" ", ""));
      }
      await snap("debug/keys-hint");
      // While the list is open the page's keys wait, as for a menu; Esc closes the list first, and stays on the page.
      await page.keyboard.press("e");
      await page.keyboard.press("s");
      await expect(page.getByTestId("detail-placeholder")).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(list).toBeHidden();
      await expect(page.getByTestId("trace-page")).toBeVisible();
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[0] ?? "");
      // A click elsewhere closes it too.
      await page.getByTestId("keys-hint").locator("summary").click();
      await expect(list).toBeVisible();
      await page.getByTestId("trace-stats").click();
      await expect(list).toBeHidden();
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[1] ?? "");
    });

    test("s goes to the slowest span, Enter moves into its details, Esc goes back to the results the trace came from", async ({ page, snap }) => {
      // Opened from results with a filter: Esc returns to them, filter kept.
      await page.goto(searchUrl(TENANT, DEBUG_NS, { status: "error" }));
      await expect(resultRow(page, DEBUG_ID)).toBeVisible();
      await resultRow(page, DEBUG_ID).click();
      await expect(page.getByTestId("span-row")).toHaveCount(spans.length);
      await page.keyboard.press("s");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "slow-tool");
      await expect(spanRow(page, "slow-tool")).toHaveAttribute("aria-selected", "true");
      // With Caps Lock on, S is the same key.
      await page.keyboard.press("j");
      await page.keyboard.press("S");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "slow-tool");

      // Enter: the focus goes into the details (their open tab), which stay open.
      await page.getByTestId("tab-input").click();
      await spanRow(page, "slow-tool").click();
      await expect(page.getByTestId("rows-scroll")).toBeFocused();
      await page.keyboard.press("Enter");
      await expect(page.getByTestId("tab-input")).toBeFocused();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "slow-tool");
      await snap("debug/enter-into-details");
      // Enter on a button in the details is the button's own: it does not move the focus.
      await page.getByTestId("tab-output").focus();
      await page.keyboard.press("Enter");
      await expect(page.getByTestId("tab-output")).toBeFocused();
      await expect(page.getByTestId("tab-output")).toHaveAttribute("aria-selected", "true");

      // Esc first leaves the find box, and first closes the Keys list; neither leaves the page.
      await page.keyboard.press("/");
      await expect(page.getByTestId("find-input")).toBeFocused();
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("find-input")).not.toBeFocused();
      await page.getByTestId("keys-hint").locator("summary").click();
      await expect(page.getByTestId("keys-list")).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("keys-list")).toBeHidden();
      await expect(page.getByTestId("trace-page")).toBeVisible();

      // Then Esc goes back, as the "Results" link does.
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("search-page")).toBeVisible();
      const url = new URL(page.url());
      expect(decodeURIComponent(url.pathname)).toBe(`/ui/t/${TENANT}/${DEBUG_NS}`);
      expect(url.searchParams.get("status")).toBe("error");
      await expect(resultRow(page, DEBUG_ID)).toBeVisible();
    });

    test("Enter does nothing without a selected span, and no key acts while a dialog is open", async ({ page }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      await expect(page.getByTestId("span-row")).toHaveCount(spans.length);
      await page.keyboard.press("Enter");
      await expect(page.getByTestId("detail-placeholder")).toBeVisible();
      await page.getByTestId("compare-with").click();
      await expect(page.getByTestId("compare-picker")).toBeVisible();
      await page.getByTestId("compare-input").blur();
      for (const key of ["s", "j", "0"]) await page.keyboard.press(key);
      await expect(page.getByTestId("compare-picker")).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("compare-picker")).toHaveCount(0);
      // The dialog took the first Esc; the page is still the trace, with nothing selected.
      await expect(page.getByTestId("trace-page")).toBeVisible();
      await expect(page.getByTestId("detail-placeholder")).toBeVisible();
    });

    test("'Slowest span' and 'Most costly span' go to them and say how they are chosen", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      // The longest span without children: the root (60 s) and "tools" (30 s) are longer, but only because of what runs inside them.
      const longest = page.getByTestId("jump-longest");
      await expect(longest).toHaveAttribute("data-span-id", "slow-tool");
      await expect(longest).toContainText("20.0 s");
      await expect(longest).toContainText("Slowest span");
      await expect(longest).toHaveAttribute("title", /slowest span, the one that ran longest of the spans that have no children.*Of equals, the first in the list.*Key: s/);
      await longest.click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "slow-tool");
      await expect(selectedSpan(page).getByTestId("detail-duration")).toHaveText("20.0 s");
      await snap("debug/slowest-span");

      const costliest = page.getByTestId("jump-costliest");
      await expect(costliest).toHaveAttribute("data-span-id", "verdict");
      await expect(costliest).toContainText("$0.2500");
      await expect(costliest).toHaveAttribute("title", /largest cost of its own; of equals, the first in the list/);
      await costliest.click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "verdict");
      await snap("debug/most-costly-span");
    });

    test("in a 5,000-span trace the jumps land on the right rows, far down the list", async ({ page, state, request }) => {
      const big = state.corpora.edge.big;
      const stored: Span[] = (await (await request.get(tracePath("edge", big.traceId))).json()).spans;
      const inOrder = displayOrder(stored);
      const failed = inOrder.filter((one) => one.status !== "ok").map((one) => one.span_id);
      const parents = new Set(stored.map((one) => one.parent_span_id));
      const elapsed = (one: Span) => Date.parse(one.end_time ?? one.start_time) - Date.parse(one.start_time);
      const leaves = inOrder.filter((one) => !parents.has(one.span_id) && one.end_time !== null);
      const longest = leaves.reduce((best, one) => (elapsed(one) > elapsed(best) ? one : best));
      const costliest = inOrder.reduce((best, one) => ((one.cost_usd ?? 0) > (best.cost_usd ?? 0) ? one : best));

      await page.goto(traceUrl(TENANT, "edge", big.traceId));
      await expect(page.getByTestId("stat-spans")).toHaveText(exact(big.spans));
      await expect(page.getByTestId("error-position")).toHaveText(`${exact(failed.length)} failed spans`);
      // Shift+E from nowhere: the last failed span, thousands of rows down.
      await page.keyboard.press("Shift+E");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failed.at(-1) ?? "");
      await expect(spanRow(page, failed.at(-1) ?? "")).toBeInViewport();
      await expect(page.getByTestId("error-position")).toHaveText(`${exact(failed.length)} of ${exact(failed.length)}`);
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failed[0] ?? "");
      await expect(spanRow(page, failed[0] ?? "")).toBeInViewport();
      await page.keyboard.press("e");
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failed[1] ?? "");

      await page.getByTestId("jump-longest").click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", longest.span_id);
      await expect(spanRow(page, longest.span_id)).toBeInViewport();
      await page.getByTestId("jump-costliest").click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", costliest.span_id);
      await expect(spanRow(page, costliest.span_id)).toBeInViewport();
      expect(await page.getByTestId("span-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    });

    test("a trace without failures or costs has nothing to jump to, and says so", async ({ page, state, snap }) => {
      await page.goto(traceUrl(TENANT, "edge", state.corpora.edge.unfinished.traceId));
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await expect(page.getByTestId("error-position")).toHaveText("no errors or timeouts");
      await expect(page.getByTestId("next-error")).toBeDisabled();
      await expect(page.getByTestId("prev-error")).toBeDisabled();
      await page.keyboard.press("e");
      await expect(page.getByTestId("detail-placeholder")).toBeVisible();
      await snap("debug/nothing-to-jump-to");
    });
  });

  test.describe("the summary", () => {
    test("shows run time, cost, tokens, errors, timeouts and spans of the whole trace", async ({ page }) => {
      const sum = (values: (number | null | undefined)[]) => values.reduce<number>((total, value) => total + (value ?? 0), 0);
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { bymodel: "hide" }));
      await expect(page.getByTestId("stat-duration")).toHaveText("1m 00s");
      await expect(page.getByTestId("stat-cost")).toHaveText(cost(sum(spans.map((one) => one.cost_usd))));
      await expect(page.getByTestId("stat-cost")).toHaveText("$0.2595");
      await expect(page.getByTestId("stat-tokens")).toHaveText(exact(sum(spans.map((one) => one.tokens?.total))));
      await expect(page.getByTestId("stat-errors")).toHaveText(String(spans.filter((one) => one.status === "error").length));
      await expect(page.getByTestId("stat-timeouts")).toHaveText("1");
      await expect(page.getByTestId("stat-spans")).toHaveText(String(spans.length));
      await expect(page.getByTestId("trace-stats")).toContainText("run time");
      await expect(page.getByTestId("trace-stats")).toContainText("6 errors");
      await expect(page.getByTestId("trace-stats")).toContainText("1 timeout");
    });

    test("per model: calls, errors, timeouts, tokens, cost, and each model's error messages, which jump to the first such span", async ({ page, snap }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      // A trace with failures shows the table without being asked.
      const table = page.getByTestId("model-table");
      await expect(table).toBeVisible();
      const rows = table.getByTestId("model-row");
      const figures = () =>
        rows.evaluateAll((list) =>
          list.map((row) => [row.getAttribute("data-model") ?? "", ...["model-calls", "model-errors", "model-timeouts", "model-tokens", "model-cost"].map((id) => row.querySelector(`[data-testid="${id}"]`)?.textContent ?? "")]),
        );
      const expected = ["claude-sonnet-4-5", "gemini-2.5-flash", "gpt-4o", null].map((model) => {
        const own = spans.filter((one) => one.model === model);
        const total = (pick: (one: Span) => number) => own.reduce((sum, one) => sum + pick(one), 0);
        return [
          model ?? "",
          exact(own.length),
          exact(own.filter((one) => one.status === "error").length),
          exact(own.filter((one) => one.status === "timeout").length),
          exact(total((one) => one.tokens?.total ?? 0)),
          cost(total((one) => one.cost_usd ?? 0)),
        ];
      });
      expect(await figures()).toEqual(expected);
      // Spelled out once, so a slip in the sums above cannot hide one in the page.
      expect(expected[2]).toEqual(["gpt-4o", "5", "4", "0", "1,250", "$0.0035"]);
      expect(expected[3]).toEqual(["", "8", "2", "0", "0", "$0"]);

      const messages = (model: string) => table.locator(`[data-testid="model-row"][data-model="${model}"]`).getByTestId("model-message");
      await expect(messages("gpt-4o")).toHaveText(["2×rate limit exceeded (429)", "1×context length exceeded: 140,212 tokens", "1×arrived without its parent"]);
      await expect(messages("claude-sonnet-4-5")).toHaveText(["1×timeout, no error text"]);
      await expect(messages("gemini-2.5-flash")).toHaveCount(0);
      await expect(messages("")).toHaveText(["1×2 steps failed", "1×exit status 1"]);
      await expect(page.getByTestId("by-model-toggle")).toContainText("2 with errors");
      await snap("debug/summary-by-model");

      // A message goes to the first span that has it.
      await messages("gpt-4o").first().click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "search-1");
      await expect(spanRow(page, "search-1")).toHaveAttribute("aria-selected", "true");
      await messages("claude-sonnet-4-5").first().click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "review-retry");
      await messages("gpt-4o").nth(2).click();
      await expect(selectedSpan(page)).toHaveAttribute("data-span-id", "late-2");
      await snap("debug/summary-message-clicked");
    });

    test("the per-model table can be hidden and shown; the choice is in the address", async ({ page, state }) => {
      await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
      const toggle = page.getByTestId("by-model-toggle");
      await expect(toggle).toHaveAttribute("aria-expanded", "true");
      expect(param(page, "bymodel")).toBeNull();
      await toggle.click();
      await expect(page.getByTestId("model-table")).toHaveCount(0);
      await expect.poll(() => param(page, "bymodel")).toBe("hide");
      await page.reload();
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await expect(page.getByTestId("model-table")).toHaveCount(0);
      await page.getByTestId("by-model-toggle").click();
      await expect(page.getByTestId("model-table")).toBeVisible();
      await expect.poll(() => param(page, "bymodel")).toBeNull();

      // A trace where nothing failed starts with the table hidden; showing it is kept, too.
      await page.goto(traceUrl(TENANT, "edge", state.corpora.edge.twoRoots.traceId));
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await expect(page.getByTestId("by-model-toggle")).toHaveAttribute("aria-expanded", "false");
      await expect(page.getByTestId("model-table")).toHaveCount(0);
      await page.getByTestId("by-model-toggle").click();
      await expect(page.getByTestId("model-table").getByTestId("model-row")).toHaveCount(3);
      await expect.poll(() => param(page, "bymodel")).toBe("show");
      await page.reload();
      await expect(page.getByTestId("model-table")).toBeVisible();
    });
  });

  test("in a narrow window the buttons keep their names and the trace id stays readable", async ({ page, snap }) => {
    await page.setViewportSize({ width: 800, height: 700 });
    await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { bymodel: "hide" }));
    await expect(page.getByTestId("span-row").first()).toBeVisible();
    // The words are gone from the buttons, not their names.
    for (const name of ["Compare with…", "Delete trace", "Refresh"]) await expect(page.getByRole("button", { name, exact: true })).toBeVisible();
    await expect(page.getByTestId("compare-with").locator(".wide-only")).toBeHidden();
    const title = page.getByTestId("trace-title");
    expect(await title.evaluate((element) => element.scrollWidth <= element.clientWidth + 1 && (element.parentElement?.scrollWidth ?? 0) <= (element.parentElement?.clientWidth ?? 0) + 1), "the trace id is not cut").toBe(true);
    // The jump bar fits on one line, and nothing sticks out of the page.
    const bar = await page.getByTestId("jump-bar").boundingBox();
    expect(bar?.height ?? 0).toBeLessThan(40);
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
    await page.keyboard.press("e");
    await expect(selectedSpan(page)).toHaveAttribute("data-span-id", failedIds[0] ?? "");
    await snap("debug/narrow-window");
  });

  test("in a small window the per-model table waits to be asked for, and the span list keeps its room", async ({ page, snap }) => {
    await page.setViewportSize({ width: 1000, height: 800 });
    await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID, { span: "search-1" }));
    await expect(page.getByTestId("span-row").first()).toBeVisible();
    const toggle = page.getByTestId("by-model-toggle");
    await expect(toggle).toHaveAttribute("aria-expanded", "false");
    await expect(toggle).toContainText("2 with errors");
    const listHeight = async () => (await page.getByTestId("rows-scroll").boundingBox())?.height ?? 0;
    // Four rows and more, with the details open below (their share of the height is the reader's to drag).
    expect(await listHeight()).toBeGreaterThan(4 * 28);
    await snap("debug/small-window");
    // Asked for, it takes at most a sixth of the window's height, its figures and headings are not cut, and the list is still there.
    await toggle.click();
    await expect.poll(() => param(page, "bymodel")).toBe("show");
    const box = await page.getByTestId("model-table").boundingBox();
    expect(box?.height ?? 0).toBeLessThanOrEqual(800 * 0.18 + 1);
    expect(await page.getByTestId("model-table").locator("td.number, th").evaluateAll((cells) => cells.filter((cell) => cell.scrollWidth > cell.clientWidth).map((cell) => cell.textContent))).toEqual([]);
    expect(await listHeight()).toBeGreaterThan(2 * 28);
    await snap("debug/small-window-by-model");
  });

  test("the debugging trace's path goes through every step of the root, and the span before it whose parent was not received", async ({ page }) => {
    await page.goto(traceUrl(TENANT, DEBUG_NS, DEBUG_ID));
    await expect(page.getByTestId("span-row")).toHaveCount(spans.length);
    const marked = await page.locator('[data-testid="span-row"][data-critical]').evaluateAll((rows) => rows.map((row) => row.getAttribute("data-span-id")));
    // late-1 ran before the root began: a step of the run too. late-2 ran while the root did: the end did not wait for it.
    const expected = ordered.map((one) => one.span_id).filter((id) => id !== "late-2" && id !== "late-2-child");
    expect(marked).toEqual(expected);
    // The run is 60.5 s from late-1's start; the path covers late-1's 0.1 s and the root's 60 s, not the pause between them.
    await expect(page.getByTestId("critical-summary")).toContainText("Critical path: 14 spans, 1m 00s, 99.3% of the run time");
  });

  test.describe("'Compare with…'", () => {
    test("offers the traces of the current results and opens the comparison with this trace as A", async ({ page, state, snap }) => {
      const twin = state.corpora.synthetic.twins[0];
      if (!twin) throw new Error("the corpus has no twin groups");
      const second = state.corpora.synthetic.twins[1];
      if (!second) throw new Error("the corpus has fewer than two twin groups");
      // The results the trace is opened from: the traces with the injected failure, the failing twins.
      await page.goto(searchUrl(TENANT, "synthetic", { q: "injected" }));
      const results = await resultCount(page);
      expect(results).toBeGreaterThan(2);
      expect(results).toBeLessThan(100);
      await resultRow(page, twin.failingTraceId).click();
      await expect(page.getByTestId("span-row").first()).toBeVisible();

      await page.getByTestId("compare-with").click();
      const picker = page.getByTestId("compare-picker");
      await expect(picker).toBeVisible();
      await expect(picker).toContainText(twin.failingTraceId);
      await expect(picker.getByTestId("compare-input")).toBeFocused();
      // Every other trace of those results, not this trace itself, and nothing else.
      const picks = picker.getByTestId("compare-pick");
      await expect(picks).toHaveCount(results - 1);
      const offered = await picks.evaluateAll((list) => list.map((item) => item.getAttribute("data-trace-id") ?? ""));
      expect(offered).not.toContain(twin.failingTraceId);
      expect(offered).toContain(second.failingTraceId);
      expect(offered.every((id) => id.endsWith("-fail"))).toBe(true);
      await expect(picker.getByTestId("compare-list-count")).toContainText(`${results - 1} of ${results - 1} shown, from the ${results} results loaded so far`);
      await snap("debug/compare-picker", { fullPage: false });

      // Typing narrows the list; text that is in none of them says so.
      await picker.getByTestId("compare-input").fill("no such trace");
      await expect(picker.getByTestId("compare-list-empty")).toContainText("press Compare");
      await picker.getByTestId("compare-input").fill(second.group);
      await expect(picks).toHaveCount(1);
      await expect(picks.first()).toHaveAttribute("data-trace-id", second.failingTraceId);
      await snap("debug/compare-picker-narrowed", { fullPage: false });
      await picks.first().click();
      await expect(page).toHaveURL(/\/ui\/t\/acme\/synthetic\/compare\?/);
      expect(new URL(page.url()).pathname).toBe("/ui/t/acme/synthetic/compare");
      expect(param(page, "a")).toBe(twin.failingTraceId);
      expect(param(page, "b")).toBe(second.failingTraceId);
      // Back returns to the trace.
      await page.goBack();
      await expect(page.getByTestId("trace-title")).toHaveText(twin.failingTraceId);
    });

    test("takes a pasted trace id, refuses the trace itself, and closes with Escape", async ({ page, state, snap }) => {
      const twin = state.corpora.synthetic.twins[0];
      if (!twin) throw new Error("the corpus has no twin groups");
      await page.goto(traceUrl(TENANT, "synthetic", twin.baselineTraceId));
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await page.getByTestId("compare-with").click();
      const picker = page.getByTestId("compare-picker");
      // Opened from a pasted link: the list is the namespace's first results.
      await expect(picker.getByTestId("compare-pick").first()).toBeVisible();
      await expect(picker.getByTestId("compare-go")).toBeDisabled();

      await picker.getByTestId("compare-input").fill(twin.baselineTraceId);
      await expect(picker.getByTestId("compare-same")).toContainText("this trace itself");
      await expect(picker.getByTestId("compare-go")).toBeDisabled();
      await snap("debug/compare-picker-same-trace", { fullPage: false });

      await page.keyboard.press("Escape");
      await expect(picker).toHaveCount(0);
      await expect(page.getByTestId("compare-with")).toBeFocused();
      expect(new URL(page.url()).pathname).toContain("/trace/");
      // The page's keys are back once the dialog is gone, and were not acted on while it was open.
      await expect(page.getByTestId("detail-placeholder")).toBeVisible();

      // An id that is not in the list (the list holds the first 200 results): typed in full, then Enter.
      await page.getByTestId("compare-with").click();
      await picker.getByTestId("compare-input").fill(`  ${twin.retryTraceId} `);
      await page.keyboard.press("Enter");
      expect(new URL(page.url()).pathname).toBe("/ui/t/acme/synthetic/compare");
      expect(param(page, "a")).toBe(twin.baselineTraceId);
      expect(param(page, "b")).toBe(twin.retryTraceId);
    });

    test("keeps awkward ids whole in the comparison's address", async ({ browser, state }) => {
      const main = state.odd.urlSyntax;
      const context = await browser.newContext({ baseURL: state.odd.baseUrl });
      const page = await context.newPage();
      await page.goto(traceUrl(main.tenant, main.namespace, main.traceId));
      await expect(page.getByTestId("span-row").first()).toBeVisible();
      await page.getByTestId("compare-with").click();
      const other = "100% #1 ?x=1&y=2";
      await page.getByTestId("compare-input").fill(other);
      await page.getByTestId("compare-go").click();
      const url = new URL(page.url());
      expect(decodeURIComponent(url.pathname)).toBe(`/ui/t/${main.tenant}/${main.namespace}/compare`);
      expect(url.searchParams.get("a")).toBe(main.traceId);
      expect(url.searchParams.get("b")).toBe(other);
      await context.close();
    });
  });
});

test.describe("the critical path", () => {
  const parallel = parallelTrace(TENANT, DEBUG_NS, PARALLEL_ID);
  /** Each span's stretches on the path, in ms after the trace's start: its own time between its children on the path. */
  const OWN: Record<string, [number, number][]> = {
    agent: [
      [9_500, 9_600],
      [9_800, 10_000],
    ],
    plan: [[0, 1_000]],
    "fan-out": [
      [1_000, 1_100],
      [6_500, 7_000],
    ],
    "search-b": [
      [1_100, 1_500],
      [6_000, 6_500],
    ],
    fetch: [[1_500, 6_000]],
    write: [[7_000, 9_500]],
    cleanup: [[9_600, 9_800]],
  };
  /** The path's marks under each row's bar, as drawn: [from, to] in ms after the start, and where they sit on the timeline. */
  const segmentsOf = (page: Page) =>
    page.getByTestId("span-row").evaluateAll((rows) =>
      rows.map((row) => {
        const timeline = row.querySelector(".timeline")?.getBoundingClientRect();
        return {
          id: row.getAttribute("data-span-id") ?? "",
          segments: [...row.querySelectorAll('[data-testid="critical-segment"]')].map((segment) => {
            const box = segment.getBoundingClientRect();
            return { from: Number(segment.getAttribute("data-from")), to: Number(segment.getAttribute("data-to")), left: box.left - (timeline?.left ?? 0), width: box.width, timeline: timeline?.width ?? 0 };
          }),
        };
      }),
    );

  test.beforeAll(async ({ playwright, state }) => {
    const request = await playwright.request.newContext();
    await ingest(request, state.main.baseUrl, parallel);
    await request.dispose();
  });

  test.afterAll(async ({ playwright, state }) => {
    const request = await playwright.request.newContext();
    await removeTrace(request, state.main.baseUrl, DEBUG_NS, PARALLEL_ID);
    await request.dispose();
  });

  test("marks the chain of spans the run waited for, in the tree and under the bars of the waterfall", async ({ page, snap }) => {
    await page.goto(traceUrl(TENANT, DEBUG_NS, PARALLEL_ID));
    await expect(page.getByTestId("span-row")).toHaveCount(parallel.length);
    const toggle = page.getByTestId("critical-toggle");
    await expect(toggle).toHaveAttribute("aria-pressed", "true");
    await expect(toggle).toHaveAttribute("title", /chain of spans that make up the trace's run time.*child that ended last.*parent's own/);
    for (const id of PARALLEL_ON_PATH) {
      await expect(spanRow(page, id), id).toHaveAttribute("data-critical", "on");
      await expect(spanRow(page, id).getByTestId("critical-mark")).toBeVisible();
    }
    for (const id of PARALLEL_OFF_PATH) {
      await expect(spanRow(page, id), id).not.toHaveAttribute("data-critical");
      await expect(spanRow(page, id).getByTestId("critical-mark")).toHaveCount(0);
    }
    // What it explains: the whole 10 s, 1.8 s of it time the parents spent between their children.
    await expect(page.getByTestId("critical-summary")).toHaveText("Critical path: 7 spans, 10.0 s, 100% of the run time; parents' own time 1.80 s");
    await snap("debug/critical-path-tree");

    await page.getByTestId("view-waterfall").click();
    await expect(page.getByTestId("bar")).toHaveCount(parallel.length);
    const drawn = await segmentsOf(page);
    for (const row of drawn) {
      expect(
        row.segments.map((segment) => [segment.from, segment.to]),
        `marks under ${row.id}`,
      ).toEqual(OWN[row.id] ?? []);
      for (const segment of row.segments) {
        // Where the mark sits: its share of the 10 s timeline.
        expect(Math.abs(segment.left - (segment.from / 10_000) * segment.timeline), `left of ${row.id}'s mark at ${segment.from}`).toBeLessThan(1.5);
        expect(Math.abs(segment.width - Math.max(2, ((segment.to - segment.from) / 10_000) * segment.timeline)), `width of ${row.id}'s mark at ${segment.from}`).toBeLessThan(1.5);
      }
    }
    // Together the marks cover the run once, end to end, without overlapping.
    const stretches = drawn.flatMap((row) => row.segments.map((segment): [number, number] => [segment.from, segment.to])).sort((left, right) => left[0] - right[0]);
    expect(stretches[0]?.[0]).toBe(0);
    for (let index = 1; index < stretches.length; index += 1) expect(stretches[index]?.[0]).toBe(stretches[index - 1]?.[1]);
    expect(stretches.at(-1)?.[1]).toBe(10_000);
    await snap("debug/critical-path-waterfall");
  });

  test("can be turned off; the address keeps that, and only then", async ({ page }) => {
    await page.goto(traceUrl(TENANT, DEBUG_NS, PARALLEL_ID, { view: "waterfall" }));
    await expect(page.getByTestId("critical-segment").first()).toBeVisible();
    expect(param(page, "critical")).toBeNull();
    await page.getByTestId("critical-toggle").click();
    await expect(page.getByTestId("critical-toggle")).toHaveAttribute("aria-pressed", "false");
    await expect.poll(() => param(page, "critical")).toBe("off");
    await expect(page.getByTestId("critical-mark")).toHaveCount(0);
    await expect(page.getByTestId("critical-segment")).toHaveCount(0);
    await expect(page.getByTestId("critical-summary")).toHaveCount(0);
    await expect(page.getByTestId("span-row")).toHaveCount(parallel.length);
    await page.reload();
    await expect(page.getByTestId("span-row")).toHaveCount(parallel.length);
    await expect(page.getByTestId("critical-toggle")).toHaveAttribute("aria-pressed", "false");
    await expect(page.getByTestId("critical-mark")).toHaveCount(0);
    await page.getByTestId("critical-toggle").click();
    await expect.poll(() => param(page, "critical")).toBeNull();
    await expect(page.getByTestId("critical-mark")).toHaveCount(PARALLEL_ON_PATH.length);
  });

  test("a folded span with path spans inside is marked so, and carries their time; so does a span whose path children 'find' leaves out", async ({ page, snap }) => {
    await page.goto(traceUrl(TENANT, DEBUG_NS, PARALLEL_ID, { fold: "all", view: "waterfall" }));
    await expect(page.getByTestId("span-row")).toHaveCount(1);
    const agent = spanRow(page, "agent");
    await expect(agent).toHaveAttribute("data-critical", "inside");
    await expect(agent.getByTestId("critical-inside")).toHaveText("critical path inside");
    await expect(agent.getByTestId("critical-mark")).toHaveAttribute("title", /so are spans inside it that are not shown/);
    expect((await segmentsOf(page))[0]?.segments.map((segment) => [segment.from, segment.to])).toEqual([[0, 10_000]]);

    // Unfold the root: fan-out is still folded, and marked for the path inside it.
    await agent.getByTestId("twisty").click();
    await expect(page.getByTestId("span-row")).toHaveCount(6);
    await expect(agent).toHaveAttribute("data-critical", "on");
    await expect(spanRow(page, "fan-out")).toHaveAttribute("data-critical", "inside");
    await expect(spanRow(page, "notify")).not.toHaveAttribute("data-critical");
    const fanOut = (await segmentsOf(page)).find((row) => row.id === "fan-out");
    expect(fanOut?.segments.map((segment) => [segment.from, segment.to])).toEqual([[1_000, 7_000]]);
    await snap("debug/critical-path-folded");

    // "find" leaves the root and notify: the root carries the time of its path children that are not shown.
    await page.goto(traceUrl(TENANT, DEBUG_NS, PARALLEL_ID, { find: "notify", view: "waterfall" }));
    await expect(page.getByTestId("span-row")).toHaveCount(2);
    await expect(agent).toHaveAttribute("data-critical", "inside");
    await expect(agent.getByTestId("critical-inside")).toHaveText("critical path continues in spans not shown");
    expect((await segmentsOf(page))[0]?.segments.map((segment) => [segment.from, segment.to])).toEqual([[0, 10_000]]);
    await page.getByTestId("view-tree").click();
    await expect(agent.getByTestId("critical-inside")).toBeVisible();
    await snap("debug/critical-path-find");
  });

  test("in the 5,000-span trace it is worked out quickly and marks the right rows, far down the list", async ({ page, state, request }, testInfo) => {
    const big = state.corpora.edge.big;
    const stored: Span[] = (await (await request.get(tracePath("edge", big.traceId))).json()).spans;
    // An independent reading of the rule, straight from the spans: the top-level spans are the steps of one run from the
    // earliest start to the latest end; from an end back, the step (or child) that ends last at or before the point reached,
    // into it, then on from its start. Every child is first cut to its parent's time on the path; of equal ends, the earlier start.
    const time = (iso: string) => Date.parse(iso);
    const children = new Map<string, Span[]>();
    const ids = new Set(stored.map((one) => one.span_id));
    for (const one of stored) if (one.parent_span_id !== null && ids.has(one.parent_span_id)) children.set(one.parent_span_id, [...(children.get(one.parent_span_id) ?? []), one]);
    const tops = stored.filter((one) => one.parent_span_id === null || !ids.has(one.parent_span_id));
    const expected = new Set<string>();
    const walk = (steps: Span[], from: number, to: number) => {
      let left = steps.filter((one) => one.end_time !== null).map((one) => ({ one, start: Math.max(from, time(one.start_time)), end: Math.min(to, time(one.end_time ?? "")) })).filter((step) => step.end > step.start);
      let at = to;
      while (at > from) {
        const fits = left.filter((step) => step.end <= at);
        if (fits.length === 0) break;
        const latest = fits.reduce((best, step) => (step.end > best.end || (step.end === best.end && (step.start < best.start || (step.start === best.start && step.one.span_id < best.one.span_id))) ? step : best));
        expected.add(latest.one.span_id);
        walk(children.get(latest.one.span_id) ?? [], latest.start, latest.end);
        at = latest.start;
        left = left.filter((step) => step !== latest);
      }
    };
    walk(tops, Math.min(...stored.map((one) => time(one.start_time))), Math.max(...stored.map((one) => time(one.end_time ?? one.start_time))));

    // The viewer's own function, timed on this machine (median of five).
    const tree = buildTree(stored);
    const timings: number[] = [];
    let path = criticalPath(tree);
    for (let run = 0; run < 5; run += 1) {
      const started = performance.now();
      path = criticalPath(tree);
      timings.push(performance.now() - started);
    }
    const median = [...timings].sort((left, right) => left - right)[2] ?? 0;
    testInfo.annotations.push({ type: "timing", description: `critical path of ${stored.length} spans: median ${median.toFixed(2)} ms (${timings.map((ms) => ms.toFixed(2)).join(", ")})` });
    expect(median).toBeLessThan(50);
    expect(new Set(path.spans.map((node) => node.span.span_id))).toEqual(expected);
    expect(expected.size).toBeGreaterThan(2);

    // The page says so, and marks a path span thousands of rows down when it is selected.
    const inOrder = displayOrder(stored);
    const far = [...inOrder].reverse().find((one) => expected.has(one.span_id));
    const offPath = [...inOrder].reverse().find((one) => !expected.has(one.span_id));
    if (!far || !offPath) throw new Error("the path is all or nothing of the trace");
    await page.goto(traceUrl(TENANT, "edge", big.traceId, { span: far.span_id }));
    await expect(page.getByTestId("critical-summary")).toHaveAttribute("data-spans", String(expected.size));
    await expect(spanRow(page, far.span_id)).toBeInViewport();
    await expect(spanRow(page, far.span_id)).toHaveAttribute("data-critical", "on");
    await page.goto(traceUrl(TENANT, "edge", big.traceId, { span: offPath.span_id }));
    await expect(spanRow(page, offPath.span_id)).toBeInViewport();
    await expect(spanRow(page, offPath.span_id)).not.toHaveAttribute("data-critical");
  });
});

test.describe("deleting a trace", () => {
  const ids = { keep: `keep-${RUN}`, gone: `gone-${RUN}`, cancel: `cancel-${RUN}` };

  test("on a server without tokens: confirm, then the trace is gone from the results and its link says 'not found'", async ({ page, request, state, snap, pageIssues }) => {
    await ingest(request, state.main.baseUrl, [...smallTrace(DELETE_NS, ids.keep, `keep me ${RUN}`), ...smallTrace(DELETE_NS, ids.gone, `delete me ${RUN}`)]);
    expect((await (await request.get("/v1/whoami")).json()) as unknown).toEqual({ auth: "none", tenant_id: null, can_write: true });

    // From the results, with a filter, to the trace.
    await page.goto(searchUrl(TENANT, DELETE_NS, { status: "ok" }));
    const before = await resultCount(page);
    await expect(resultRow(page, ids.keep)).toBeVisible();
    await resultRow(page, ids.gone).click();
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    const button = page.getByTestId("delete-trace");
    await expect(button).toBeEnabled();
    await expect(page.getByTestId("delete-note")).toHaveCount(0);

    // The confirm step: Cancel and Escape leave everything as it is.
    await button.click();
    const dialog = page.getByTestId("delete-dialog");
    await expect(dialog).toContainText("Delete this trace?");
    await expect(dialog).toContainText(ids.gone);
    await expect(dialog).toContainText("3 spans");
    await expect(dialog).toContainText("cannot be undone");
    await snap("debug/delete-confirm", { fullPage: false });
    await dialog.getByTestId("delete-cancel").click();
    await expect(dialog).toHaveCount(0);
    await button.click();
    await page.keyboard.press("Escape");
    await expect(dialog).toHaveCount(0);
    expect((await request.get(tracePath(DELETE_NS, ids.gone))).status()).toBe(200);

    // Confirmed: back at the results, with the filter, and the trace is not in them.
    await button.click();
    await dialog.getByTestId("delete-confirm").click();
    await expect(page.getByTestId("search-page")).toBeVisible();
    expect(new URL(page.url()).pathname).toBe(`/ui/t/${TENANT}/${DELETE_NS}`);
    expect(param(page, "status")).toBe("ok");
    expect(await resultCount(page)).toBe(before - 1);
    await expect(resultRow(page, ids.keep)).toBeVisible();
    await expect(resultRow(page, ids.gone)).toHaveCount(0);
    await snap("debug/delete-back-at-results");
    expect((await request.get(tracePath(DELETE_NS, ids.gone))).status()).toBe(404);

    // A fresh search does not find it either, by any route.
    await page.reload();
    expect(await resultCount(page)).toBe(before - 1);
    await expect(resultRow(page, ids.gone)).toHaveCount(0);
    await page.goto(searchUrl(TENANT, DELETE_NS, { q: `"delete me ${RUN}"` }));
    expect(await resultCount(page)).toBe(0);
    await page.goto(searchUrl(TENANT, DELETE_NS, { q: `"keep me ${RUN}"` }));
    expect(await resultCount(page)).toBe(1);

    // Its link, and Back to it, say that it is not there.
    pageIssues.allow(tracePath(DELETE_NS, ids.gone));
    await page.goto(traceUrl(TENANT, DELETE_NS, ids.gone));
    const panel = page.locator("main").getByTestId("error-panel");
    await expect(panel).toHaveAttribute("data-kind", "not_found");
    await expect(panel).toContainText("Not found (404)");
    await expect(panel).toContainText("It may have been deleted");
    await expect(page.getByTestId("span-row")).toHaveCount(0);
    // A trace that did not load can be neither deleted nor compared: a delete here would hide spans that arrive later.
    await expect(page.getByTestId("delete-trace")).toBeDisabled();
    await expect(page.getByTestId("delete-trace")).toHaveAttribute("title", "Only a trace that has loaded can be deleted");
    await expect(page.getByTestId("compare-with")).toBeDisabled();
    await snap("debug/deleted-trace-not-found");
    // The same for an id the server never had; and spans that arrive for it afterwards are shown.
    const late = `not-yet-${RUN}`;
    pageIssues.allow(tracePath(DELETE_NS, late));
    await page.goto(traceUrl(TENANT, DELETE_NS, late));
    await expect(panel).toHaveAttribute("data-kind", "not_found");
    await expect(page.getByTestId("delete-trace")).toBeDisabled();
    await page.getByTestId("delete-trace").click({ force: true });
    await expect(page.getByTestId("delete-dialog")).toHaveCount(0);
    await ingest(request, state.main.baseUrl, smallTrace(DELETE_NS, late, `late ${RUN}`));
    await page.getByTestId("retry").click();
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    await expect(page.getByTestId("delete-trace")).toBeEnabled();
    await expect(page.getByTestId("compare-with")).toBeEnabled();
    await removeTrace(request, state.main.baseUrl, DELETE_NS, late);

    await removeTrace(request, state.main.baseUrl, DELETE_NS, ids.keep);
  });

  test("with a read-only token the button is disabled and says why", async ({ browser, playwright, state }) => {
    const { baseUrl, adminToken, acmeReadToken } = state.auth;
    const request = await playwright.request.newContext();
    const traceId = `read-only-${RUN}`;
    await ingest(request, baseUrl, smallTrace(DELETE_NS, traceId, `read only ${RUN}`), adminToken);
    expect(await (await request.get(`${baseUrl}/v1/whoami`, { headers: bearer(acmeReadToken) })).json()).toEqual({ auth: "tenant", tenant_id: "acme", can_write: false });

    const context = await withToken(browser, baseUrl, acmeReadToken);
    const page = await context.newPage();
    await page.goto(traceUrl(TENANT, DELETE_NS, traceId));
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    const button = page.getByTestId("delete-trace");
    await expect(button).toBeDisabled();
    await expect(page.getByTestId("delete-note")).toHaveText("Read-only token: cannot delete");
    await expect(button).toHaveAttribute("title", "The token in use may only read. Deleting a trace needs a write token for acme, or the admin token.");
    await page.screenshot(shot("debug/delete-read-only-token"));
    // Nothing happens on a click, and the trace is still there.
    await button.click({ force: true });
    await expect(page.getByTestId("delete-dialog")).toHaveCount(0);
    expect((await request.get(`${baseUrl}${tracePath(DELETE_NS, traceId)}`, { headers: bearer(adminToken) })).status()).toBe(200);

    // Changing to the write token in the top bar enables it, without a reload.
    await page.getByTestId("token-button").click();
    await page.getByTestId("token-input").fill(state.auth.acmeWriteToken);
    await page.getByTestId("token-save").click();
    await expect(button).toBeEnabled();
    await expect(page.getByTestId("delete-note")).toHaveCount(0);
    await context.close();
    await removeTrace(request, baseUrl, DELETE_NS, traceId, adminToken);
    await request.dispose();
  });

  test("with a write token the trace is deleted: gone from the results, and its link says 'not found'", async ({ browser, playwright, state }) => {
    const { baseUrl, adminToken, acmeWriteToken } = state.auth;
    const request = await playwright.request.newContext();
    const gone = `write-gone-${RUN}`;
    const keep = `write-keep-${RUN}`;
    await ingest(request, baseUrl, [...smallTrace(DELETE_NS, gone, `write gone ${RUN}`), ...smallTrace(DELETE_NS, keep, `write keep ${RUN}`)], adminToken);
    expect(await (await request.get(`${baseUrl}/v1/whoami`, { headers: bearer(acmeWriteToken) })).json()).toEqual({ auth: "tenant", tenant_id: "acme", can_write: true });

    const context = await withToken(browser, baseUrl, acmeWriteToken);
    const page = await context.newPage();
    await page.goto(searchUrl(TENANT, DELETE_NS));
    const before = await resultCount(page);
    await resultRow(page, gone).click();
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    await expect(page.getByTestId("delete-trace")).toBeEnabled();
    await page.getByTestId("delete-trace").click();
    await page.getByTestId("delete-confirm").click();
    await expect(page.getByTestId("search-page")).toBeVisible();
    expect(await resultCount(page)).toBe(before - 1);
    await expect(resultRow(page, gone)).toHaveCount(0);
    await expect(resultRow(page, keep)).toBeVisible();
    await page.screenshot(shot("debug/delete-write-token-results"));
    expect((await request.get(`${baseUrl}${tracePath(DELETE_NS, gone)}`, { headers: bearer(adminToken) })).status()).toBe(404);

    await page.goto(traceUrl(TENANT, DELETE_NS, gone));
    await expect(page.locator("main").getByTestId("error-panel")).toContainText("Not found (404)");
    // The admin token may delete as well.
    await page.goto(traceUrl(TENANT, DELETE_NS, keep));
    await page.getByTestId("token-button").click();
    await page.getByTestId("token-input").fill(adminToken);
    await page.getByTestId("token-save").click();
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    await expect(page.getByTestId("delete-trace")).toBeEnabled();
    await page.getByTestId("delete-trace").click();
    await page.getByTestId("delete-confirm").click();
    await expect(page.getByTestId("search-page")).toBeVisible();
    await expect(resultRow(page, keep)).toHaveCount(0);
    expect((await request.get(`${baseUrl}${tracePath(DELETE_NS, keep)}`, { headers: bearer(adminToken) })).status()).toBe(404);
    await context.close();
    await request.dispose();
  });

  test("a token of another tenant cannot delete, and a 403 from the server is explained", async ({ browser, playwright, state }) => {
    const { baseUrl, adminToken, acmeReadToken, acmeWriteToken } = state.auth;
    const request = await playwright.request.newContext();
    const traceId = `refused-${RUN}`;
    await ingest(request, baseUrl, smallTrace(DELETE_NS, traceId, `refused ${RUN}`), adminToken);

    // acme's write token on a trace of globex: the page itself is refused, and so is deleting.
    const other = await withToken(browser, baseUrl, acmeWriteToken);
    const foreign = await other.newPage();
    await foreign.goto(traceUrl("globex", "prod", state.corpora.prod.sampleTraceIds.support?.[0] ?? state.corpora.prod.largestTrace.traceId));
    await expect(foreign.locator("main").getByTestId("error-panel")).toHaveAttribute("data-kind", "forbidden");
    await expect(foreign.getByTestId("delete-trace")).toBeDisabled();
    await expect(foreign.getByTestId("delete-note")).toHaveText("Token of another tenant: cannot delete");
    await expect(foreign.getByTestId("delete-trace")).toHaveAttribute("title", /belongs to tenant acme.*write token for globex/);
    await foreign.screenshot(shot("debug/delete-other-tenant"));
    await other.close();

    // Should the viewer ever think it may delete when the server says no: the 403 is shown, nothing is lost.
    const context = await withToken(browser, baseUrl, acmeReadToken);
    const page = await context.newPage();
    await page.route("**/v1/whoami", (route) => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ auth: "tenant", tenant_id: "acme", can_write: true }) }));
    await page.goto(traceUrl(TENANT, DELETE_NS, traceId));
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    await page.getByTestId("delete-trace").click();
    await page.getByTestId("delete-confirm").click();
    const problem = page.getByTestId("delete-problem");
    await expect(problem).toContainText("The server refused (403)");
    await expect(problem).toContainText("write token");
    await expect(page.getByTestId("delete-confirm")).toBeEnabled();
    await page.screenshot(shot("debug/delete-refused-403"));
    await page.getByTestId("delete-cancel").click();
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    expect((await request.get(`${baseUrl}${tracePath(DELETE_NS, traceId)}`, { headers: bearer(adminToken) })).status()).toBe(200);
    await context.close();
    await removeTrace(request, baseUrl, DELETE_NS, traceId, adminToken);
    await request.dispose();
  });

  test("a server that cannot say what the token may do leaves the button usable", async ({ page, request, state, pageIssues }) => {
    const traceId = `old-server-${RUN}`;
    await ingest(request, state.main.baseUrl, smallTrace(DELETE_NS, traceId, `old server ${RUN}`));
    // An older server has no /v1/whoami.
    pageIssues.allow("/v1/whoami");
    await page.route("**/v1/whoami", (route) => route.fulfill({ status: 404, contentType: "application/json", body: JSON.stringify({ error: "not found" }) }));
    await page.goto(traceUrl(TENANT, DELETE_NS, traceId));
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    await expect(page.getByTestId("delete-trace")).toBeEnabled();
    await page.getByTestId("delete-trace").click();
    await page.getByTestId("delete-confirm").click();
    await expect(page.getByTestId("search-page")).toBeVisible();
    expect((await request.get(tracePath(DELETE_NS, traceId))).status()).toBe(404);
  });
});

test.describe("a trace with 2,000 spans", () => {
  test.beforeAll(async ({ playwright, state }) => {
    const request = await playwright.request.newContext();
    await ingest(request, state.main.baseUrl, wideTrace(TENANT, DEBUG_NS, WIDE_ID, WIDE_SPANS));
    await request.dispose();
  });

  test.afterAll(async ({ playwright, state }) => {
    const request = await playwright.request.newContext();
    await removeTrace(request, state.main.baseUrl, DEBUG_NS, WIDE_ID);
    await request.dispose();
  });

  /**
   * From the start of the navigation to: the first span rows in the page,
   * those rows painted, and the page free to take input again (a timer runs
   * right after the paint). Times are the browser's own, in ms.
   */
  async function openAndTime(browser: Browser, baseURL: string, url: string): Promise<{ rows: number; painted: number; interactive: number; responseEnd: number }> {
    // A new context each time: nothing cached, as on a first visit.
    const context = await browser.newContext({ baseURL });
    const page = await context.newPage();
    await page.addInitScript(() => {
      const marks: Record<string, number> = {};
      (window as unknown as { __marks: Record<string, number> }).__marks = marks;
      const observer = new MutationObserver(() => {
        if (!document.querySelector('[data-testid="span-row"]')) return;
        observer.disconnect();
        marks.rows = performance.now();
        requestAnimationFrame(() =>
          requestAnimationFrame(() => {
            marks.painted = performance.now();
            setTimeout(() => (marks.interactive = performance.now()), 0);
          }),
        );
      });
      observer.observe(document, { childList: true, subtree: true });
    });
    await page.goto(url, { waitUntil: "commit" });
    await page.waitForFunction(() => (window as unknown as { __marks?: Record<string, number> }).__marks?.interactive !== undefined, undefined, { timeout: 30_000 });
    const marks = await page.evaluate(() => (window as unknown as { __marks: Record<string, number> }).__marks);
    const responseEnd = await page.evaluate(() => Math.max(...performance.getEntriesByType("resource").filter((entry) => entry.name.includes("/v1/traces/")).map((entry) => (entry as PerformanceResourceTiming).responseEnd)));
    // It really is usable: a click selects a span.
    await expect(page.getByTestId("stat-spans")).toHaveText(exact(WIDE_SPANS));
    await page.getByTestId("span-row").nth(3).click();
    await expect(page.getByTestId("span-detail")).toBeVisible();
    await context.close();
    return { rows: marks.rows ?? Number.NaN, painted: marks.painted ?? Number.NaN, interactive: marks.interactive ?? Number.NaN, responseEnd };
  }

  const median = (values: number[]) => [...values].sort((left, right) => left - right)[Math.floor(values.length / 2)] ?? Number.NaN;

  test("opens in under a second: navigation start to rows drawn and usable, median of five fresh loads", async ({ browser, state, request }) => {
    test.setTimeout(120_000);
    const stored = await request.get(tracePath(DEBUG_NS, WIDE_ID));
    const body = await stored.text();
    expect((JSON.parse(body) as { spans: unknown[] }).spans).toHaveLength(WIDE_SPANS);

    const url = traceUrl(TENANT, DEBUG_NS, WIDE_ID);
    // One load that does not count: the server's first read of the trace.
    await openAndTime(browser, state.main.baseUrl, url);
    const runs = [];
    for (let run = 0; run < 5; run++) runs.push(await openAndTime(browser, state.main.baseUrl, url));
    const ms = (value: number) => `${Math.round(value)} ms`;
    const interactive = median(runs.map((run) => run.interactive));
    const described = `2,000 spans (${(body.length / 1024).toFixed(0)} KB of JSON): median ${ms(interactive)} to rows drawn and usable (rows in the page ${ms(median(runs.map((run) => run.rows)))}, painted ${ms(median(runs.map((run) => run.painted)))}, trace received ${ms(median(runs.map((run) => run.responseEnd)))}); the five loads: ${runs.map((run) => ms(run.interactive)).join(", ")}`;
    test.info().annotations.push({ type: "timing", description: described });
    console.log(`[timing] ${described}`);
    // The claim is a second. The median must hold it; one slow load on a busy machine is not a failure.
    expect(interactive, described).toBeLessThan(1000);
    expect(Math.min(...runs.map((run) => run.interactive)), described).toBeLessThan(1000);
  });

  test("shows all of it, a screenful at a time, and scrolls smoothly", async ({ page, snap }) => {
    test.setTimeout(150_000);
    await page.goto(traceUrl(TENANT, DEBUG_NS, WIDE_ID));
    await expect(page.getByTestId("stat-spans")).toHaveText(exact(WIDE_SPANS));
    await expect(page.getByTestId("row-count")).toHaveText(`${exact(WIDE_SPANS)} of ${exact(WIDE_SPANS)} spans shown`);
    expect(await page.getByTestId("span-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    await expect(page.getByTestId("model-table").getByTestId("model-row")).toHaveCount(3);
    await snap("debug/two-thousand-spans");
    const measured = await expectSmoothScroll(page.getByTestId("rows-scroll"), async () => {
      expect(await page.getByTestId("span-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    });
    test.info().annotations.push({ type: "timing", description: `scroll runs: ${measured}` });
    // The keys keep up: the last error is 1,900 rows down.
    await page.keyboard.press("Shift+E");
    await expect(page.locator('[data-testid="span-row"].selected')).toBeInViewport();
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", "s-01940");
  });
});
