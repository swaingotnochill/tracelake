// The trace page: span tree, detail panel, waterfall, find, and the awkward traces.
import type { APIRequestContext, Page } from "@playwright/test";
import { expect, holdApi, test } from "./fixtures";
import type { Span, Trace } from "./harness/span";
import { duration } from "../src/lib/format";
import { rangeLabels, tickLabels } from "../src/lib/zoom";
import { displayOrder } from "./harness/debug-corpus";
import { exact, renderedSpanIds, scrollFrames, spanRow, traceUrl } from "./ui-helpers";

const MAX_RENDERED_ROWS = 90;

/** Every span type the API has; "workflow_step" is the custom type in the edge corpus. */
const SPAN_TYPES = ["llm", "tool", "retriever", "agent", "chain", "eval", "system", "workflow_step"];
const STATUSES = ["ok", "error", "timeout"];

/** The viewer's own limits for a waterfall bar (SpanRows.tsx and styles.css). */
const MIN_BAR_FRACTION = 0.0015;
const MIN_BAR_PX = 2;
/** Bars are laid out in fractions of a pixel; this allows for rounding at both edges. */
const BAR_TOLERANCE_PX = 1.5;

/**
 * Scrolling budget for the 5,000-span trace: the average frame and the
 * slowest frame of a run. Measured with Chrome's software rendering on a
 * 4-core machine that was busy with other jobs (load average 8 to 16):
 *   only the rows on screen in the page:   average 41 to 72 ms, slowest 63 to 336 ms
 *   all 5,000 rows in the page:            average 753 to 1,067 ms, slowest 2,694 to 4,460 ms
 * The budgets sit between the two, so they hold on a loaded machine and
 * still fail when the list stops being virtualised or rows become slow to draw.
 */
const FRAME_BUDGET_MS = 200;
const WORST_FRAME_BUDGET_MS = 1500;
const SCROLL_ATTEMPTS = 3;

async function fetchTrace(request: APIRequestContext, tenant: string, namespace: string, traceId: string): Promise<Trace> {
  const enc = encodeURIComponent;
  const response = await request.get(`/v1/traces/${enc(tenant)}/${enc(namespace)}/${enc(traceId)}`);
  expect(response.status(), `GET trace ${traceId}`).toBe(200);
  return (await response.json()) as Trace;
}

/** What each span row in the page draws for its span type and for its status. */
async function rowIcons(page: Page) {
  return page.getByTestId("span-row").evaluateAll((rows) =>
    rows.map((row) => {
      const typeIcon = row.querySelector(".type-icon");
      const statusIcon = row.querySelector(".status-mark svg");
      return {
        type: typeIcon?.getAttribute("data-type") ?? "",
        typeDrawing: typeIcon?.querySelector("svg")?.innerHTML ?? "",
        status: row.getAttribute("data-status") ?? "",
        statusDrawing: statusIcon?.innerHTML ?? "",
        statusColour: statusIcon ? getComputedStyle(statusIcon).color : "",
      };
    }),
  );
}

/** Groups of keys that were given the same value, e.g. span types drawn with one icon. */
function sharing(valueByKey: Map<string, string>): string[][] {
  const keysByValue = new Map<string, string[]>();
  for (const [key, value] of valueByKey) keysByValue.set(value, [...(keysByValue.get(value) ?? []), key]);
  return [...keysByValue.values()].filter((keys) => keys.length > 1);
}

/**
 * Checks every waterfall bar in the page against the span's own times from
 * the API: where it starts and how wide it is, as a share of the timeline,
 * and that no bar starts left of its parent's. Returns how many it checked.
 */
async function expectBarsMatchTimes(page: Page, spans: Span[]): Promise<number> {
  const startOf = (span: Span) => Date.parse(span.start_time);
  const traceStart = Math.min(...spans.map(startOf));
  const traceEnd = Math.max(...spans.map((span) => Date.parse(span.end_time ?? span.start_time)));
  const total = Math.max(1, traceEnd - traceStart);
  const byId = new Map(spans.map((span) => [span.span_id, span]));

  const drawn = await page.getByTestId("span-row").evaluateAll((rows) =>
    rows.map((row) => {
      const bar = row.querySelector('[data-testid="bar"]')?.getBoundingClientRect();
      const timeline = row.querySelector(".timeline")?.getBoundingClientRect();
      return {
        id: row.getAttribute("data-span-id") ?? "",
        left: (bar?.left ?? Number.NaN) - (timeline?.left ?? Number.NaN),
        width: bar?.width ?? Number.NaN,
        timeline: timeline?.width ?? Number.NaN,
      };
    }),
  );
  const leftById = new Map(drawn.map((bar) => [bar.id, bar.left]));
  const px = (value: number) => `${value.toFixed(1)} px`;
  for (const bar of drawn) {
    const span = byId.get(bar.id);
    if (!span) throw new Error(`row ${bar.id} is not a span of this trace`);
    const what = `${span.name} (${span.span_id})`;
    expect(bar.timeline, `timeline width of ${what}`).toBeGreaterThan(100);

    const offset = startOf(span) - traceStart;
    // A span that never ended is drawn up to the end of the trace.
    const elapsed = span.end_time === null ? total - offset : Date.parse(span.end_time) - startOf(span);
    const startsAt = (offset / total) * bar.timeline;
    const width = Math.max(MIN_BAR_PX, Math.min(bar.timeline - startsAt, Math.max(MIN_BAR_FRACTION, elapsed / total) * bar.timeline));
    // A bar never leaves the timeline: one at the very end is moved left by its minimum width.
    const left = Math.min(startsAt, bar.timeline - width);
    expect(bar.left + bar.width, `${what} ends inside the timeline`).toBeLessThanOrEqual(bar.timeline + 0.5);
    const off = (drawnAt: number, expected: number) => Math.abs(drawnAt - expected);
    expect(off(bar.left, left), `${what} starts at ${px(bar.left)}, its start time says ${px(left)}`).toBeLessThanOrEqual(BAR_TOLERANCE_PX);
    expect(off(bar.width, width), `${what} is ${px(bar.width)} wide, its duration says ${px(width)}`).toBeLessThanOrEqual(BAR_TOLERANCE_PX);

    const parentLeft = span.parent_span_id === null ? undefined : leftById.get(span.parent_span_id);
    if (parentLeft !== undefined) {
      expect(bar.left, `${what} starts left of its parent ${span.parent_span_id}`).toBeGreaterThanOrEqual(parentLeft - BAR_TOLERANCE_PX);
    }
  }
  return drawn.length;
}

test.describe("trace view", () => {
  test("shows a failing trace as a tree with type icons and status colours", async ({ page, state, snap }) => {
    const twin = state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    await page.goto(traceUrl("acme", "synthetic", twin.failingTraceId));
    await expect(page.getByTestId("trace-title")).toHaveText(twin.failingTraceId);
    await expect(page).toHaveTitle(`${twin.failingTraceId} · TraceLake`);

    const rows = page.getByTestId("span-row");
    // The title comes from the address; the rows only once the trace has loaded.
    await expect(rows.first()).toBeVisible();
    const count = await rows.count();
    expect(count).toBeGreaterThan(1);
    await expect(page.getByTestId("stat-spans")).toHaveText(String(count));
    await expect(page.getByTestId("row-count")).toHaveText(`${count} of ${count} spans shown`);

    // The root failed, the failing step is red, and every row has a type icon.
    await expect(rows.first()).toHaveAttribute("data-status", "error");
    await expect(rows.first()).toHaveAttribute("data-depth", "0");
    const failing = spanRow(page, twin.failingSpanId);
    await expect(failing).toHaveAttribute("data-status", "error");
    await expect(failing).toContainText(twin.failingSpanName);
    await expect(failing.locator(".name-text")).toHaveCSS("color", "rgb(185, 28, 28)");
    await expect(page.locator('[data-testid="span-row"] .type-icon')).toHaveCount(count);
    expect(Number(await page.getByTestId("stat-errors").innerText())).toBeGreaterThanOrEqual(2);
    await expect(page.getByTestId("detail-placeholder")).toContainText("Select a span");
    await snap("trace/tree-failing-twin");

    // Selecting the failing step shows its error in the detail panel.
    await failing.click();
    await expect(page).toHaveURL(new RegExp(`span=${twin.failingSpanId}`));
    const detail = page.getByTestId("span-detail");
    await expect(detail).toHaveAttribute("data-span-id", twin.failingSpanId);
    await expect(detail.getByTestId("detail-name")).toHaveText(twin.failingSpanName);
    await expect(detail.getByTestId("detail-error")).toContainText(twin.failingError);
    await expect(detail.locator(".status-badge")).toHaveAttribute("data-status", "error");
    await snap("trace/detail-error");
  });

  test("every span type has its own icon, and every status its own icon and colour", async ({ page, state }) => {
    const { edge } = state.corpora;
    const typeDrawings = new Map<string, Set<string>>();
    const statusDrawings = new Map<string, Set<string>>();
    const statusColours = new Map<string, Set<string>>();
    const note = (seen: Map<string, Set<string>>, key: string, value: string) => seen.set(key, (seen.get(key) ?? new Set<string>()).add(value));
    const collect = async () => {
      for (const row of await rowIcons(page)) {
        note(typeDrawings, row.type, row.typeDrawing);
        note(statusDrawings, row.status, row.statusDrawing);
        note(statusColours, row.status, row.statusColour);
      }
    };

    // No single trace has all eight span types. The unfinished trace has "system" and the custom type...
    await page.goto(traceUrl(edge.tenant, edge.namespace, edge.unfinished.traceId));
    await expect(page.getByTestId("span-row")).toHaveCount(edge.unfinished.spans);
    await collect();
    // ...and the rows round the big trace's first timed-out tool call have the other six, in all three statuses.
    await page.goto(traceUrl(edge.tenant, edge.namespace, edge.big.traceId, { span: edge.big.timeoutToolSpanId }));
    await expect(spanRow(page, edge.big.timeoutToolSpanId)).toBeInViewport();
    await expect(spanRow(page, edge.big.errorToolSpanId)).toBeAttached();
    await collect();

    // One drawing per key, wherever it appears...
    const single = (seen: Map<string, Set<string>>, keys: string[], what: string) => {
      const byKey = new Map<string, string>();
      for (const key of keys) {
        const values = [...(seen.get(key) ?? [])];
        expect(values, `${what} for "${key}" (none means no such row was on screen)`).toHaveLength(1);
        expect(values[0], `${what} for "${key}"`).not.toBe("");
        byKey.set(key, values[0] ?? "");
      }
      return byKey;
    };
    // ...and no two keys with the same one.
    expect(sharing(single(typeDrawings, SPAN_TYPES, "icon")), "span types drawn with the same icon").toEqual([]);
    expect(sharing(single(statusDrawings, STATUSES, "status icon")), "statuses drawn with the same icon").toEqual([]);
    expect(sharing(single(statusColours, STATUSES, "status colour")), "statuses drawn in the same colour").toEqual([]);
  });

  test("while a trace is loading, the page says so", async ({ page, state, snap }) => {
    const corpus = state.corpora.small;
    const traceId = corpus.sampleTraceIds.support?.[0] ?? "";
    const hold = await holdApi(page, { match: /\/v1\/traces\/acme\/small\//, method: "GET" });
    await page.goto(traceUrl(corpus.tenant, corpus.namespace, traceId));
    await expect.poll(() => hold.hits).toBe(1);
    await expect(page.getByTestId("trace-loading")).toContainText("Loading the trace");
    await expect(page.getByTestId("trace-title")).toHaveText(traceId);
    await expect(page.getByTestId("sidebar")).toBeVisible();
    await expect(page.getByTestId("span-row")).toHaveCount(0);
    await snap("trace/loading");

    hold.release();
    await expect(page.getByTestId("span-row").first()).toBeVisible();
    await expect(page.getByTestId("trace-loading")).toHaveCount(0);
  });

  test("the detail panel shows model, tokens, cost, input and output of an LLM call", async ({ page, state, snap, request }) => {
    const traceId = state.corpora.synthetic.sampleTraceIds.rag?.[0] ?? "";
    const trace = await (await request.get(`/v1/traces/acme/synthetic/${traceId}`)).json();
    const llm = trace.spans.find((span: { name: string }) => span.name === "generate-answer");
    await page.goto(traceUrl("acme", "synthetic", traceId));
    await spanRow(page, llm.span_id).click();

    const detail = page.getByTestId("span-detail");
    await expect(detail.getByTestId("detail-model")).toContainText(llm.model);
    await expect(detail.getByTestId("detail-model")).toContainText(llm.provider);
    await expect(detail.getByTestId("detail-tokens")).toContainText(`${exact(llm.tokens.total)} total`);
    await expect(detail.getByTestId("detail-tokens")).toContainText(`${exact(llm.tokens.prompt)} prompt`);
    await expect(detail.getByTestId("detail-cost")).toContainText(String(llm.cost_usd));
    await expect(detail.getByTestId("detail-duration")).toHaveText(/\d/);
    await expect(detail.getByTestId("detail-parent")).toContainText(llm.parent_span_id);
    await snap("trace/detail-llm-overview");

    await detail.getByTestId("tab-input").click();
    await expect(page).toHaveURL(/tab=input/);
    await expect(detail.getByTestId("panel-input")).toContainText('"messages"');
    await snap("trace/detail-input");

    await detail.getByTestId("tab-output").click();
    await expect(detail.getByTestId("panel-output")).toContainText(llm.output.content.slice(0, 40));
    await snap("trace/detail-output");

    await detail.getByTestId("tab-attributes").click();
    await expect(detail.getByTestId("panel-attributes")).toBeVisible();
    await detail.getByTestId("tab-raw").click();
    await expect(detail.getByTestId("panel-raw")).toContainText(`"span_id": "${llm.span_id}"`);
    await snap("trace/detail-raw");

    // The parent link selects the parent; closing the panel clears the selection.
    await detail.getByTestId("tab-overview").click();
    await detail.getByTestId("detail-parent").getByRole("button").click();
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", llm.parent_span_id);
    await page.getByTestId("detail-close").click();
    await expect(page.getByTestId("detail-placeholder")).toBeVisible();
    await expect(page).not.toHaveURL(/span=/);
  });

  test("spans collapse and expand, one at a time and all at once", async ({ page, state, snap }) => {
    const twin = state.corpora.synthetic.twins.find((group) => group.shape === "coding") ?? state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    await page.goto(traceUrl("acme", "synthetic", twin.baselineTraceId));
    const rows = page.getByTestId("span-row");
    await expect(rows.first()).toBeVisible();
    const all = await rows.count();

    // Collapse the first span that has children below the root.
    const group = page.locator('[data-testid="span-row"][data-depth="1"]').filter({ has: page.getByTestId("twisty") }).first();
    const groupId = (await group.getAttribute("data-span-id")) ?? "";
    await group.getByTestId("twisty").click();
    await expect(group).toContainText("hidden");
    await expect(group).toHaveAttribute("aria-expanded", "false");
    expect(await rows.count()).toBeLessThan(all);
    await expect(page).toHaveURL(/x=/);
    await snap("trace/tree-one-collapsed");

    await page.getByTestId("collapse-all").click();
    await expect(rows).toHaveCount(1);
    await expect(page).toHaveURL(/fold=all/);
    await expect(page.getByTestId("row-count")).toHaveText(`1 of ${all} spans shown`);
    await snap("trace/tree-all-collapsed");

    // With everything collapsed, opening the root shows only its children.
    await rows.first().getByTestId("twisty").click();
    await expect(spanRow(page, groupId)).toBeVisible();
    await expect(spanRow(page, groupId)).toHaveAttribute("aria-expanded", "false");

    await page.getByTestId("expand-all").click();
    await expect(rows).toHaveCount(all);
    await expect(page).not.toHaveURL(/fold=|x=/);
  });

  test("the waterfall draws every span on a time axis, and shows the retry twin's extra call", async ({ page, state, snap, request }) => {
    const twin = state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    const trace = await fetchTrace(request, "acme", "synthetic", twin.retryTraceId);
    await page.goto(traceUrl("acme", "synthetic", twin.retryTraceId));
    await page.getByTestId("view-waterfall").click();
    await expect(page).toHaveURL(/view=waterfall/);
    await expect(page.getByTestId("span-rows")).toHaveAttribute("data-view", "waterfall");
    await expect(page.getByTestId("waterfall-ruler")).toContainText("0 ms");

    const rows = page.getByTestId("span-row");
    const count = await rows.count();
    await expect(page.getByTestId("bar")).toHaveCount(count);

    // Every span is a row, and every bar starts and ends where the span's times put it.
    expect(count).toBe(trace.spans.length);
    expect(await expectBarsMatchTimes(page, trace.spans)).toBe(trace.spans.length);

    // The extra failed call is there, red, just before the call it repeats.
    const extra = spanRow(page, twin.retrySpanId);
    await expect(extra).toHaveAttribute("data-status", "error");
    await expect(extra.getByTestId("bar")).toHaveCSS("background-color", "rgb(185, 28, 28)");
    const ids = await renderedSpanIds(page);
    expect(ids.indexOf(twin.retrySpanId)).toBe(ids.indexOf(twin.retriedSpanId) - 1);
    await extra.click();
    await expect(page.getByTestId("detail-error")).toContainText("retrying");
    await snap("trace/waterfall-retry-twin");

    await page.getByTestId("view-tree").click();
    await expect(page.getByTestId("span-rows")).toHaveAttribute("data-view", "tree");
    await expect(page).not.toHaveURL(/view=/);
  });

  test("find in trace narrows the tree to the matches and their parents", async ({ page, state, snap }) => {
    const twin = state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    await page.goto(traceUrl("acme", "synthetic", twin.failingTraceId));
    await expect(page.getByTestId("span-row").first()).toBeVisible();
    await page.getByTestId("find-input").fill("injected twin failure");
    await expect(page).toHaveURL(/find=/);
    // Two spans carry the message: the failing step and the root, which reports it.
    await expect(page.getByTestId("row-count")).toContainText("2 of");
    const matches = page.locator('[data-testid="span-row"].match');
    await expect(matches).toHaveCount(2);
    await expect(matches.first()).toHaveAttribute("data-depth", "0");
    await expect(matches.last()).toHaveAttribute("data-span-id", twin.failingSpanId);
    // Spans in between are shown only if they lead to a match.
    expect(await page.getByTestId("span-row").count()).toBeLessThanOrEqual(4);
    await snap("trace/find-match");

    await page.getByTestId("find-input").fill("no-such-span-anywhere");
    await expect(page.getByTestId("find-empty")).toContainText("No span matches");
    await snap("trace/find-no-match");

    await page.getByTestId("find-input").fill("");
    await expect(page.getByTestId("row-count")).toContainText("spans shown");

    // A pause after a space keeps the space: two words stay two words.
    const find = page.getByTestId("find-input");
    await find.pressSequentially("twin ", { delay: 20 });
    await expect(page).toHaveURL(/find=twin$/);
    await page.waitForTimeout(400);
    await find.pressSequentially("failure", { delay: 20 });
    await expect(find).toHaveValue("twin failure");
    await expect(page.getByTestId("row-count")).toContainText("2 of");
  });
});

test.describe("a trace with 5,000 spans", () => {
  test("opens, scrolls smoothly, and keeps only a screenful of rows in the page", async ({ page, state, snap }) => {
    // Room for three scroll runs on a slow machine; the budgets below are what is checked.
    test.setTimeout(150_000);
    const big = state.corpora.edge.big;
    const started = Date.now();
    await page.goto(traceUrl("acme", "edge", big.traceId));
    await expect(page.getByTestId("stat-spans")).toHaveText(exact(big.spans));
    const loadMs = Date.now() - started;
    await expect(page.getByTestId("row-count")).toHaveText(`${exact(big.spans)} of ${exact(big.spans)} spans shown`);
    await expect(page.getByTestId("stat-errors")).toHaveText(exact(big.spansByStatus.error ?? 0));
    expect(await page.getByTestId("span-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
    await snap("big-trace/tree");

    // Frame times depend on what else the machine is doing, so the best of a few runs counts.
    const scroller = page.getByTestId("rows-scroll");
    const runs: { average: number; worst: number }[] = [];
    for (let attempt = 0; attempt < SCROLL_ATTEMPTS; attempt++) {
      const frames = await scrollFrames(scroller, 120);
      runs.push(frames);
      // The guarantee that does not depend on the machine: at no point is more than a screenful of rows in the page.
      expect(await page.getByTestId("span-row").count()).toBeLessThan(MAX_RENDERED_ROWS);
      if (frames.average < FRAME_BUDGET_MS && frames.worst < WORST_FRAME_BUDGET_MS) break;
      // Far over budget is not a busy moment; another run would not change the answer.
      if (frames.average > 2 * FRAME_BUDGET_MS) break;
    }
    const best = runs.reduce((left, right) => (right.average < left.average ? right : left));
    const measured = runs.map((run) => `average ${run.average.toFixed(1)} ms, worst ${run.worst.toFixed(1)} ms`).join("; ");
    test.info().annotations.push({ type: "timing", description: `loaded in ${loadMs} ms; scroll runs: ${measured}` });
    expect(best.average, `average frame while scrolling (${measured})`).toBeLessThan(FRAME_BUDGET_MS);
    expect(best.worst, `slowest frame while scrolling (${measured})`).toBeLessThan(WORST_FRAME_BUDGET_MS);
    expect(loadMs).toBeLessThan(10_000);
  });

  test("waterfall, collapse all, expand all and find stay quick", async ({ page, state, snap, request }) => {
    const big = state.corpora.edge.big;
    const trace = await fetchTrace(request, "acme", "edge", big.traceId);
    await page.goto(traceUrl("acme", "edge", big.traceId, { view: "waterfall" }));
    await expect(page.getByTestId("stat-spans")).toHaveText(exact(big.spans));
    await expect(page.getByTestId("bar").first()).toBeVisible();
    // The rows on screen, top of the list and far down it, are drawn to scale.
    expect(await expectBarsMatchTimes(page, trace.spans)).toBeGreaterThan(20);
    await page.getByTestId("rows-scroll").evaluate((element) => element.scrollTo({ top: element.scrollHeight / 2 }));
    await expect(spanRow(page, big.rootSpanId)).toHaveCount(0);
    expect(await expectBarsMatchTimes(page, trace.spans)).toBeGreaterThan(20);
    await page.getByTestId("rows-scroll").evaluate((element) => element.scrollTo({ top: 0 }));
    await expect(spanRow(page, big.rootSpanId)).toBeVisible();
    await snap("big-trace/waterfall");

    const timed = async (label: string, action: () => Promise<void>, check: () => Promise<void>) => {
      const start = Date.now();
      await action();
      await check();
      const elapsed = Date.now() - start;
      test.info().annotations.push({ type: "timing", description: `${label}: ${elapsed} ms` });
      expect(elapsed, label).toBeLessThan(2000);
    };
    await timed(
      "collapse all",
      () => page.getByTestId("collapse-all").click(),
      () => expect(page.getByTestId("span-row")).toHaveCount(1),
    );
    await timed(
      "expand all",
      () => page.getByTestId("expand-all").click(),
      () => expect(page.getByTestId("row-count")).toHaveText(`${exact(big.spans)} of ${exact(big.spans)} spans shown`),
    );
    await timed(
      "find",
      () => page.getByTestId("find-input").fill("timeout"),
      () => expect(page.getByTestId("row-count")).toContainText(`${exact(big.spansByStatus.timeout ?? 0)} of ${exact(big.spans)} spans match`),
    );
    await snap("big-trace/find-timeouts");
  });

  test("a link to a span far down the list scrolls it into view, and arrow keys move the selection", async ({ page, state, snap }) => {
    const big = state.corpora.edge.big;
    await page.goto(traceUrl("acme", "edge", big.traceId, { span: big.deepSpanId }));
    const row = spanRow(page, big.deepSpanId);
    await expect(row).toBeInViewport();
    await expect(row).toHaveAttribute("aria-selected", "true");
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", big.deepSpanId);
    await snap("big-trace/deep-link");

    const before = await renderedSpanIds(page);
    const index = before.indexOf(big.deepSpanId);
    await page.getByTestId("rows-scroll").focus();
    await page.keyboard.press("ArrowUp");
    const previous = before[index - 1] ?? "";
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", previous);
    await page.keyboard.press("ArrowDown");
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", big.deepSpanId);
  });
});

test.describe("zooming the waterfall", () => {
  const param = (page: Page, name: string) => new URL(page.url()).searchParams.get(name);
  /** The zoom in the address, in ms after the trace's start. */
  const zoomOf = (page: Page) => {
    const value = param(page, "zoom");
    if (value === null) return null;
    const [start, end] = value.split("..").map(Number);
    return { start: start ?? Number.NaN, end: end ?? Number.NaN };
  };

  /**
   * Presses on the waterfall (over the bars, or on the ruler) at one share of
   * the timeline's width and drags to another; `let go` ends the drag.
   */
  async function drag(page: Page, from: number, to: number, on: "rows" | "ruler" = "rows") {
    const ruler = await page.getByTestId("ruler").boundingBox();
    const rows = await page.getByTestId("rows-scroll").boundingBox();
    if (!ruler || !rows) throw new Error("no waterfall");
    const y = on === "ruler" ? ruler.y + ruler.height / 2 : rows.y + Math.min(rows.height - 10, 75);
    await page.mouse.move(ruler.x + ruler.width * from, y);
    await page.mouse.down();
    await page.mouse.move(ruler.x + ruler.width * to, y, { steps: 10 });
    return { letGo: () => page.mouse.up(), pxMs: 1 / ruler.width };
  }

  /** The stretch a drag from one share of the timeline to another asks for, given the stretch shown. */
  const expectedZoom = (shown: { start: number; end: number }, from: number, to: number) => ({ start: shown.start + from * (shown.end - shown.start), end: shown.start + to * (shown.end - shown.start) });

  /**
   * Checks every bar in the page against its span's times in a zoomed
   * waterfall: placed and sized within the zoomed stretch, cut (with a mark)
   * where it runs past an edge, and only named at the edge when it lies wholly
   * outside. Returns how many of each it saw.
   */
  async function expectZoomedBars(page: Page, spans: Span[], zoom: { start: number; end: number }) {
    const traceStart = Math.min(...spans.map((span) => Date.parse(span.start_time)));
    const traceEnd = Math.max(...spans.map((span) => Date.parse(span.end_time ?? span.start_time)));
    const byId = new Map(spans.map((span) => [span.span_id, span]));
    const width = zoom.end - zoom.start;
    const drawn = await page.getByTestId("span-row").evaluateAll((rows) =>
      rows.map((row) => {
        const bar = row.querySelector('[data-testid="bar"]');
        const box = bar?.getBoundingClientRect();
        const timeline = row.querySelector(".timeline")?.getBoundingClientRect();
        const outside = row.querySelector('[data-testid="bar-outside"]');
        return { id: row.getAttribute("data-span-id") ?? "", left: (box?.left ?? 0) - (timeline?.left ?? 0), width: box?.width ?? 0, timeline: timeline?.width ?? 0, cut: bar?.getAttribute("data-cut") ?? null, outside: outside?.getAttribute("data-side") ?? null, hasBar: bar !== null };
      }),
    );
    const seen = { inside: 0, cut: 0, outside: 0 };
    for (const row of drawn) {
      const span = byId.get(row.id);
      if (!span) throw new Error(`row ${row.id} is not a span of this trace`);
      const start = Date.parse(span.start_time) - traceStart;
      const end = (span.end_time === null ? traceEnd : Math.max(Date.parse(span.end_time), Date.parse(span.start_time))) - traceStart;
      if (end < zoom.start || (end === zoom.start && end > start) || start > zoom.end) {
        expect(row.outside, `${row.id} lies ${end < zoom.start || end === zoom.start ? "before" : "after"} the zoom`).toBe(end <= zoom.start ? "before" : "after");
        expect(row.hasBar, `${row.id} has no bar`).toBe(false);
        seen.outside += 1;
        continue;
      }
      expect(row.hasBar, `${row.id} has a bar`).toBe(true);
      const from = Math.max(start, zoom.start);
      const to = Math.min(end, zoom.end);
      const left = ((from - zoom.start) / width) * row.timeline;
      const barWidth = Math.max(MIN_BAR_PX, Math.max(MIN_BAR_FRACTION, (to - from) / width) * row.timeline);
      expect(Math.abs(row.width - barWidth), `width of ${row.id}`).toBeLessThan(BAR_TOLERANCE_PX);
      // A bar at the very end is moved left by its minimum width.
      expect(Math.abs(row.left - Math.min(left, row.timeline - barWidth)), `left of ${row.id}`).toBeLessThan(BAR_TOLERANCE_PX);
      const cut = start < zoom.start && end > zoom.end ? "both" : start < zoom.start ? "start" : end > zoom.end ? "end" : null;
      expect(row.cut, `cut ends of ${row.id}`).toBe(cut);
      if (cut) seen.cut += 1;
      else seen.inside += 1;
    }
    return seen;
  }

  test("a drag across the bars zooms into that stretch; the ruler shows it, bars past its edges are cut; Back, Zoom out, double-click and 0 undo it", async ({ page, state, snap, request }) => {
    const twin = state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    const trace = await fetchTrace(request, "acme", "synthetic", twin.retryTraceId);
    const total = Math.max(...trace.spans.map((span) => Date.parse(span.end_time ?? span.start_time))) - Math.min(...trace.spans.map((span) => Date.parse(span.start_time)));
    await page.goto(traceUrl("acme", "synthetic", twin.retryTraceId, { view: "waterfall" }));
    await expect(page.getByTestId("bar")).toHaveCount(trace.spans.length);
    await expect(page.getByTestId("zoom-out")).toHaveCount(0);
    await expect(page.getByTestId("waterfall-ruler")).toContainText("drag across the bars to zoom in");

    // While dragging, a band shows the stretch and what it spans.
    const first = await drag(page, 0.3, 0.6);
    const band = page.getByTestId("zoom-band");
    await expect(band).toBeVisible();
    await expect(band).toContainText(" to ");
    await snap("trace/zoom-dragging");
    await first.letGo();
    await expect(band).toBeHidden();
    await expect(page.getByTestId("zoom-out")).toBeVisible();
    const zoom = zoomOf(page);
    if (!zoom) throw new Error("no zoom in the address");
    const wanted = expectedZoom({ start: 0, end: total }, 0.3, 0.6);
    const slack = 2 * first.pxMs * total + 1;
    expect(Math.abs(zoom.start - wanted.start), "zoom start").toBeLessThan(slack);
    expect(Math.abs(zoom.end - wanted.end), "zoom end").toBeLessThan(slack);
    // A drag selects nothing.
    await expect(page.getByTestId("detail-placeholder")).toBeVisible();
    expect(param(page, "span")).toBeNull();

    // The ruler and the toolbar show the zoomed stretch; every bar is drawn against it.
    const ticks = page.getByTestId("ruler-tick");
    await expect(ticks).toHaveText(tickLabels(zoom, [0, 1 / 3, 2 / 3, 1]));
    expect(tickLabels(zoom, [0, 1])).toEqual([duration(zoom.start), duration(zoom.end)]);
    const [from, to] = rangeLabels(zoom);
    await expect(page.getByTestId("zoom-range")).toHaveText(`${from} to ${to}`);
    await expect(page.getByTestId("zoom-range")).toHaveAttribute("title", `Zoomed into ${from} to ${to} of the trace's ${duration(total)}`);
    const seen = await expectZoomedBars(page, trace.spans, zoom);
    expect(seen.cut, "bars cut at an edge").toBeGreaterThan(0);
    expect(seen.inside + seen.cut + seen.outside).toBe(trace.spans.length);
    await snap("trace/zoomed");

    // Zooming in again, on the ruler this time, zooms into the zoomed stretch.
    const second = await drag(page, 0.5, 1.2, "ruler");
    await second.letGo();
    await expect.poll(() => zoomOf(page)?.start).not.toBe(zoom.start);
    const inner = zoomOf(page);
    if (!inner) throw new Error("no zoom in the address");
    const wantedInner = expectedZoom(zoom, 0.5, 1);
    const innerSlack = 2 * second.pxMs * (zoom.end - zoom.start) + 1;
    expect(Math.abs(inner.start - wantedInner.start)).toBeLessThan(innerSlack);
    expect(Math.abs(inner.end - zoom.end)).toBeLessThan(innerSlack);
    await expectZoomedBars(page, trace.spans, inner);

    // Each zoom is a step in the history.
    await page.goBack();
    await expect.poll(() => zoomOf(page)).toEqual(zoom);
    await expect(ticks.first()).toHaveText(duration(zoom.start));
    await page.goBack();
    await expect.poll(() => param(page, "zoom")).toBeNull();
    await expect(page.getByTestId("zoom-out")).toHaveCount(0);
    await expect(ticks.first()).toHaveText("0 ms");
    expect(await expectBarsMatchTimes(page, trace.spans)).toBe(trace.spans.length);
    await page.goForward();
    await expect.poll(() => zoomOf(page)).toEqual(zoom);
    await expect(page.getByTestId("trace-page")).toBeVisible();

    // 0 zooms out; so do a double-click on the waterfall and the Zoom out button.
    await page.keyboard.press("0");
    await expect.poll(() => param(page, "zoom")).toBeNull();
    await (await drag(page, 0.2, 0.4)).letGo();
    await expect(page.getByTestId("zoom-out")).toBeVisible();
    await expect(page.getByTestId("zoom-out")).toHaveAttribute("title", /double-click the waterfall/);
    await page.getByTestId("rows-scroll").dblclick({ position: { x: 400, y: 40 } });
    await expect.poll(() => param(page, "zoom")).toBeNull();
    await (await drag(page, 0.2, 0.4)).letGo();
    await page.getByTestId("zoom-out").click();
    await expect.poll(() => param(page, "zoom")).toBeNull();
    await expect(page.getByTestId("bar")).toHaveCount(trace.spans.length);
  });

  test("a click, or a press that hardly moves, still selects a span; Esc drops a drag and stays on the page", async ({ page, state, request }) => {
    const twin = state.corpora.synthetic.twins[0];
    if (!twin) throw new Error("the corpus has no twin groups");
    const trace = await fetchTrace(request, "acme", "synthetic", twin.retryTraceId);
    await page.goto(traceUrl("acme", "synthetic", twin.retryTraceId, { view: "waterfall" }));
    await expect(page.getByTestId("bar")).toHaveCount(trace.spans.length);
    const ids = await renderedSpanIds(page);
    const target = ids[2] ?? "";
    // A click on the timeline part of a row, away from its bar.
    await spanRow(page, target).locator(".timeline").click({ position: { x: 5, y: 4 } });
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", target);
    // A press that moves a few pixels is still a click.
    const other = spanRow(page, ids[3] ?? "").locator(".timeline");
    const box = await other.boundingBox();
    if (!box) throw new Error("no row");
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    await page.mouse.down();
    await page.mouse.move(box.x + box.width / 2 + 3, box.y + box.height / 2, { steps: 3 });
    await page.mouse.up();
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", ids[3] ?? "");
    expect(param(page, "zoom")).toBeNull();
    // Esc while dragging drops the drag, and does not go back to the results.
    const dragging = await drag(page, 0.2, 0.7);
    await expect(page.getByTestId("zoom-band")).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(page.getByTestId("zoom-band")).toBeHidden();
    await dragging.letGo();
    expect(param(page, "zoom")).toBeNull();
    await expect(page.getByTestId("trace-page")).toBeVisible();
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", ids[3] ?? "");
    // The tree view has no zooming: a drag there is nothing.
    await page.getByTestId("view-tree").click();
    await expect(page.getByTestId("ruler")).toHaveCount(0);
  });

  test("a deep zoom into a long trace keeps every label of the ruler and of the range distinct", async ({ page, state, snap }) => {
    const big = state.corpora.edge.big;
    // One millisecond, five minutes into the 17-minute trace; and three.
    for (const zoom of ["300000..300001", "300000.25..300001.5", "600000..600003"]) {
      await page.goto(traceUrl("acme", "edge", big.traceId, { view: "waterfall", zoom }));
      await expect(page.getByTestId("zoom-out")).toBeVisible();
      const labels = await page.getByTestId("ruler-tick").allInnerTexts();
      expect(new Set(labels).size, labels.join(" | ")).toBe(4);
      const range = await page.getByTestId("zoom-range").innerText();
      const [from, to] = range.split(" to ");
      expect(from, range).not.toBe(to);
      if (zoom === "300000..300001") {
        expect(labels).toEqual(["5m 00.0000 s", "+0.3 ms", "+0.7 ms", "+1.0 ms"]);
        await snap("big-trace/waterfall-deep-zoom");
      }
    }
  });

  test("after a zoom, a list whose rows on screen show nothing of the stretch moves to the first row that starts in it", async ({ page, state, request }) => {
    const big = state.corpora.edge.big;
    await page.goto(traceUrl("acme", "edge", big.traceId, { view: "waterfall" }));
    await expect(page.getByTestId("bar").first()).toBeVisible();
    const scroller = page.getByTestId("rows-scroll");
    // Rows from the middle of the trace on screen, then a zoom into its last twentieth.
    await scroller.evaluate((element) => element.scrollTo({ top: element.scrollHeight * 0.4 }));
    await expect(spanRow(page, big.rootSpanId)).toHaveCount(0);
    /** Bars in the visible part of the list that start or end inside the zoomed stretch (not cut at both ends). */
    const showing = () =>
      scroller.evaluate((element) => {
        const box = element.getBoundingClientRect();
        return [...element.querySelectorAll('[data-testid="span-row"]')].filter((row) => {
          const at = row.getBoundingClientRect();
          const bar = row.querySelector('[data-testid="bar"]');
          return at.bottom > box.top && at.top < box.bottom && bar !== null && bar.getAttribute("data-cut") !== "both";
        }).length;
      });
    const ruler = await page.getByTestId("ruler").boundingBox();
    const rows = await scroller.boundingBox();
    if (!ruler || !rows) throw new Error("no waterfall");
    await page.mouse.move(ruler.x + ruler.width * 0.95, rows.y + 50);
    await page.mouse.down();
    await page.mouse.move(ruler.x + ruler.width * 0.999, rows.y + 50, { steps: 5 });
    await page.mouse.up();
    await expect(page.getByTestId("zoom-out")).toBeVisible();
    await expect.poll(showing).toBeGreaterThan(0);

    // A link into 60–70 s: the list opens at the first span that starts in that stretch (not at a parent that started
    // before it and only ends in it, whose rows below would be children that ended before 60 s).
    const stored = (await fetchTrace(request, "acme", "edge", big.traceId)).spans;
    const traceStart = Math.min(...stored.map((one) => Date.parse(one.start_time)));
    const firstStarting = displayOrder(stored).find((one) => {
      const offset = Date.parse(one.start_time) - traceStart;
      return offset >= 60_000 && offset <= 70_000;
    });
    if (!firstStarting) throw new Error("no span starts between 60 and 70 s");
    await page.goto(traceUrl("acme", "edge", big.traceId, { view: "waterfall", zoom: "60000..70000" }));
    await expect(page.getByTestId("zoom-out")).toBeVisible();
    await expect(spanRow(page, firstStarting.span_id)).toBeInViewport();
    await expect(spanRow(page, firstStarting.span_id).getByTestId("bar")).not.toHaveAttribute("data-cut", /start|both/);
  });

  test("a trace of a millisecond or less cannot be zoomed further: a drag says so and leaves the address and the history alone", async ({ page, request }) => {
    const traceId = `one-ms-${Date.now().toString(36)}`;
    const at = (ms: number) => new Date(Date.UTC(2026, 10, 3, 9) + ms).toISOString();
    const one = (id: string, parent: string | null, end: number) => ({ tenant_id: "acme", namespace: "e2e-zoom", trace_id: traceId, span_id: id, parent_span_id: parent, span_type: "tool", name: id, start_time: at(0), end_time: at(end), status: "ok", input: null, output: null, tokens: null, cost_usd: null, model: null, provider: null, error: null });
    expect((await request.post("/v1/spans", { data: { spans: [one("root", null, 1), one("inner", "root", 0), one("other", "root", 1)] } })).status()).toBe(200);
    try {
      await page.goto(traceUrl("acme", "e2e-zoom", traceId, { view: "waterfall" }));
      await expect(page.getByTestId("bar")).toHaveCount(3);
      await expect(page.getByTestId("waterfall-ruler")).toContainText("too short to zoom into");
      // The ruler of a 1 ms trace still tells its ticks apart.
      const labels = await page.getByTestId("ruler-tick").allInnerTexts();
      expect(new Set(labels).size, labels.join(" | ")).toBe(4);
      const before = await page.evaluate(() => window.history.length);
      const ruler = await page.getByTestId("ruler").boundingBox();
      if (!ruler) throw new Error("no ruler");
      await page.mouse.move(ruler.x + ruler.width * 0.2, ruler.y + ruler.height / 2);
      await page.mouse.down();
      await page.mouse.move(ruler.x + ruler.width * 0.6, ruler.y + ruler.height / 2, { steps: 5 });
      await page.mouse.up();
      await expect(page.getByTestId("zoom-refused")).toContainText("times are whole milliseconds");
      expect(new URL(page.url()).searchParams.get("zoom")).toBeNull();
      expect(await page.evaluate(() => window.history.length)).toBe(before);
      await expect(page.getByTestId("zoom-out")).toHaveCount(0);
    } finally {
      await request.delete(`/v1/traces/acme/e2e-zoom/${encodeURIComponent(traceId)}`);
    }
  });

  test("in the 5,000-span trace a drag stays smooth and the zoom is drawn at once", async ({ page, state, request, snap }, testInfo) => {
    const big = state.corpora.edge.big;
    const trace = await fetchTrace(request, "acme", "edge", big.traceId);
    await page.goto(traceUrl("acme", "edge", big.traceId, { view: "waterfall" }));
    await expect(page.getByTestId("stat-spans")).toHaveText(exact(big.spans));
    await expect(page.getByTestId("bar").first()).toBeVisible();
    // Frames while the band follows the mouse, in the browser's own clock.
    await page.evaluate(() => {
      const times: number[] = [];
      (window as unknown as { __frames: number[] }).__frames = times;
      let last = performance.now();
      const tick = (now: number) => {
        times.push(now - last);
        last = now;
        if (times.length < 100000 && !(window as unknown as { __stop?: boolean }).__stop) requestAnimationFrame(tick);
      };
      requestAnimationFrame(tick);
    });
    const ruler = await page.getByTestId("ruler").boundingBox();
    const rows = await page.getByTestId("rows-scroll").boundingBox();
    if (!ruler || !rows) throw new Error("no waterfall");
    const y = rows.y + 100;
    await page.mouse.move(ruler.x + ruler.width * 0.1, y);
    await page.mouse.down();
    await page.mouse.move(ruler.x + ruler.width * 0.6, y, { steps: 60 });
    await page.mouse.move(ruler.x + ruler.width * 0.4, y, { steps: 30 });
    const frames = await page.evaluate(() => {
      (window as unknown as { __stop?: boolean }).__stop = true;
      return (window as unknown as { __frames: number[] }).__frames.slice(1);
    });
    const average = frames.reduce((sum, time) => sum + time, 0) / Math.max(1, frames.length);
    const worst = Math.max(...frames);
    const started = Date.now();
    await page.mouse.up();
    await expect(page.getByTestId("zoom-out")).toBeVisible();
    await expect(page.getByTestId("bar").first()).toBeVisible();
    const applied = Date.now() - started;
    testInfo.annotations.push({ type: "timing", description: `drag over 5,000 spans: ${frames.length} frames, average ${average.toFixed(1)} ms, worst ${worst.toFixed(1)} ms; zoom drawn ${applied} ms after letting go` });
    expect(average, "average frame while dragging").toBeLessThan(FRAME_BUDGET_MS);
    expect(worst, "slowest frame while dragging").toBeLessThan(WORST_FRAME_BUDGET_MS);
    expect(applied, "from letting go to the zoomed waterfall").toBeLessThan(2000);
    const zoom = zoomOf(page);
    if (!zoom) throw new Error("no zoom in the address");
    const seen = await expectZoomedBars(page, trace.spans, zoom);
    expect(seen.inside + seen.cut + seen.outside).toBeGreaterThan(20);
    await snap("big-trace/waterfall-zoomed");
  });
});

test.describe("awkward traces", () => {
  test("spans whose parent is missing are shown under 'Parent not received', after the root", async ({ page, state, snap }) => {
    const orphans = state.corpora.edge.orphans;
    await page.goto(traceUrl("acme", "edge", orphans.traceId));
    await expect(page.getByTestId("stat-spans")).toHaveText(String(orphans.spans));
    await expect(page.getByTestId("span-row")).toHaveCount(orphans.spans);
    await expect(page.getByTestId("orphan-mark")).toHaveCount(orphans.orphanSpanIds.length);
    await expect(page.getByTestId("orphan-heading")).toContainText("Parent not received");
    await expect(page.getByTestId("orphan-count")).toHaveText(`${orphans.orphanSpanIds.length} spans`);
    // The root and its children come first, then the heading's spans (one of them with a child of its own).
    const listed = await renderedSpanIds(page);
    expect(listed[0]).toBe(orphans.rootSpanId);
    expect(listed.filter((id) => orphans.orphanSpanIds.includes(id) || id === orphans.childOfOrphanSpanId)).toEqual(listed.slice(-(orphans.orphanSpanIds.length + 1)));
    for (const id of orphans.orphanSpanIds) {
      await expect(spanRow(page, id)).toHaveAttribute("data-depth", "0");
      await expect(spanRow(page, id).getByTestId("orphan-mark")).toBeVisible();
    }
    await expect(spanRow(page, orphans.childOfOrphanSpanId)).toHaveAttribute("data-depth", "1");
    await spanRow(page, orphans.orphanSpanIds[0] ?? "").click();
    await expect(page.getByTestId("detail-parent")).toContainText("not in this trace");
    await expect(page.getByTestId("detail-parent")).toContainText(orphans.missingParentIds[0] ?? "");
    await snap("awkward/orphan-spans");
  });

  test("a trace with two roots shows both", async ({ page, state, snap }) => {
    const twoRoots = state.corpora.edge.twoRoots;
    await page.goto(traceUrl("acme", "edge", twoRoots.traceId));
    await expect(page.locator('[data-testid="span-row"][data-depth="0"]')).toHaveCount(2);
    await expect(page.getByTestId("orphan-mark")).toHaveCount(0);
    await expect(page.getByTestId("orphan-heading")).toHaveCount(0);
    await snap("awkward/two-roots");
  });

  test("unfinished spans, custom span types and zero-length spans are drawn", async ({ page, state, snap, request }) => {
    const unfinished = state.corpora.edge.unfinished;
    const trace = await fetchTrace(request, "acme", "edge", unfinished.traceId);
    await page.goto(traceUrl("acme", "edge", unfinished.traceId, { view: "waterfall" }));
    await expect(page.getByTestId("span-row")).toHaveCount(unfinished.spans);
    // Open spans run to the end of the trace; the zero-length one still gets a visible sliver.
    expect(await expectBarsMatchTimes(page, trace.spans)).toBe(unfinished.spans);
    for (const id of unfinished.openSpanIds) {
      await expect(spanRow(page, id)).toContainText("not finished");
      await expect(spanRow(page, id).locator(".bar.open")).toBeVisible();
    }
    await expect(spanRow(page, unfinished.customTypeSpanId).locator(".type-custom")).toBeVisible();
    const zero = await spanRow(page, unfinished.zeroDurationSpanId).getByTestId("bar").boundingBox();
    expect(zero?.width ?? 0).toBeGreaterThanOrEqual(1);
    await snap("awkward/unfinished-waterfall");

    await spanRow(page, unfinished.openSpanIds[0] ?? "").click();
    await expect(page.getByTestId("span-detail")).toContainText("not finished");
    await page.getByTestId("view-tree").click();
    await snap("awkward/unfinished-tree");
  });

  test("a 300 KB output opens truncated and can be shown in full", async ({ page, state, snap }) => {
    const huge = state.corpora.edge.hugePayload;
    await page.goto(traceUrl("acme", "edge", huge.traceId, { span: huge.spanId, tab: "output" }));
    const panel = page.getByTestId("panel-output");
    await expect(panel.getByTestId("json-show-all")).toBeVisible();
    const shown = async () => (await panel.locator("pre").innerText()).length;
    expect(await shown()).toBeLessThan(25_000);
    await snap("awkward/huge-output-truncated", { fullPage: false });
    await panel.getByTestId("json-show-all").click();
    await expect(panel.getByTestId("json-show-all")).toHaveCount(0);
    expect(await shown()).toBeGreaterThanOrEqual(huge.outputChars);
  });

  test("span names with HTML are shown as text, never run", async ({ page, state, snap }) => {
    const html = state.corpora.edge.html;
    await page.goto(traceUrl("acme", "edge", html.traceId, { span: html.spanId }));
    await expect(spanRow(page, html.spanId).locator(".name-text")).toHaveText(html.spanName);
    await expect(page.getByTestId("detail-name")).toHaveText(html.spanName);
    await expect(page.locator("main b")).toHaveCount(0);
    await spanRow(page, html.scriptSpanId).click();
    await page.getByTestId("tab-raw").click();
    expect(await page.evaluate((name) => (window as unknown as Record<string, unknown>)[name], html.xssGlobal)).toBeUndefined();
    await snap("awkward/html-in-names");
  });

  test("ids with spaces and accents work from the results list to the trace and back", async ({ page, state, snap }) => {
    const unicode = state.corpora.edge.unicode;
    await page.goto("/ui/t/acme/edge");
    const row = page.locator(`[data-testid="result-row"][data-trace-id="${unicode.traceId}"]`);
    await row.click();
    await expect(page.getByTestId("trace-title")).toHaveText(unicode.traceId);
    await expect(page.getByTestId("span-row")).toHaveCount(unicode.spans);
    for (const name of unicode.spanNames) await expect(page.getByTestId("rows-scroll")).toContainText(name);
    await snap("awkward/unicode-ids");
    await page.reload();
    await expect(page.getByTestId("trace-title")).toHaveText(unicode.traceId);
    await expect(page.getByTestId("span-row")).toHaveCount(unicode.spans);
  });
});
