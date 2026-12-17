// The search page on the 10k-trace corpus: filters, result counts, and staying smooth.
import { expect, holdApi, test } from "./fixtures";
import { expectedSearch } from "./harness/expected";
import { applyFilter, chip, expectResultCount, firstTraceIds, openAddFilter, resultCount, searchBodies, searchUrl } from "./ui-helpers";

const param = (page: import("@playwright/test").Page, name: string) => new URL(page.url()).searchParams.get(name);

/** Rows that can be in the page at once: what fits on screen plus the overscan. */
const MAX_RENDERED_ROWS = 70;

test.describe("search on about 10,000 traces", () => {
  test("opens with the newest traces first, the total, and only the rows on screen", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    expect(corpus.traces).toBeGreaterThan(10_000);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);
    const rows = page.getByTestId("result-row");
    expect(await rows.count()).toBeLessThan(MAX_RENDERED_ROWS);
    // Newest first: the oracle's order, and start times that go down.
    expect(await firstTraceIds(page, 15)).toEqual(expectedSearch("synthetic", {}).ids.slice(0, 15));
    const times = await page.getByTestId("cell-start").evaluateAll((items) => items.slice(0, 10).map((item) => item.getAttribute("title") ?? ""));
    expect([...times].sort().reverse()).toEqual(times);
    await expect(page.getByRole("columnheader").filter({ has: page.getByTestId("sort-date") })).toHaveAttribute("aria-sort", "descending");
    await snap("search/default");
  });

  // Scrolling all 10,060 rows, smoothly and by cursor, is in search-sort.spec.ts.

  test("filters by status", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);
    await openAddFilter(page, "status");
    await page.getByTestId("filter-editor").getByLabel("timeout").check();
    await applyFilter(page);
    await expect(page).toHaveURL(/status=timeout/);
    await expectResultCount(page, expectedSearch("synthetic", { status: ["timeout"] }).total);
    await expect(page.getByTestId("result-row").first().locator("[data-status]")).toHaveAttribute("data-status", "timeout");
    await snap("search/status-timeout");

    await chip(page, "status").getByTestId("chip-open").click();
    await page.getByTestId("filter-editor").getByLabel("timeout").uncheck();
    await page.getByTestId("filter-editor").getByLabel("error").check();
    await applyFilter(page);
    await expectResultCount(page, expectedSearch("synthetic", { status: ["error"] }).total);
    await snap("search/status-error");
  });

  test("filters by model with a dropdown of every model in the namespace, from its schema", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    const { name, matchingTraces } = state.search.model;
    let schemaRequests = 0;
    page.on("request", (request) => {
      if (new URL(request.url()).pathname.endsWith("/schema")) schemaRequests += 1;
    });
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);
    const editor = await openAddFilter(page, "model");
    await expect(editor.getByTestId("schema-note")).toHaveAttribute("data-state", "loaded", { timeout: 30_000 });
    const offered = await editor.locator('[data-testid="filter-options"] input').evaluateAll((inputs) => inputs.map((input) => (input as HTMLInputElement).value));
    expect(offered).toEqual(Object.keys(corpus.tracesByModel).sort());

    await editor.getByLabel(name, { exact: true }).check();
    await applyFilter(page);
    await expect(page).toHaveURL(new RegExp(`model=${name}`));
    await expectResultCount(page, matchingTraces);
    await expect(page.getByTestId("result-row").first().locator(".chip", { hasText: name })).toBeVisible();
    await snap("search/model");
    // Other filters do not ask for the schema again.
    await openAddFilter(page, "status");
    await page.getByTestId("filter-editor").getByLabel("error").check();
    await applyFilter(page);
    await resultCount(page);
    expect(schemaRequests).toBe(1);
    await expect(chip(page, "model")).toContainText(name);
  });

  test("filters by text, searching only once typing pauses", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    const { term, matchingTraces } = state.search.text;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);

    let searches = 0;
    page.on("request", (request) => {
      if (request.url().endsWith("/v1/traces/search")) searches += 1;
    });
    await page.getByTestId("filter-text").pressSequentially(term, { delay: 30 });
    await expect(page).toHaveURL(new RegExp(`q=${term}`));
    await expectResultCount(page, matchingTraces);
    expect(matchingTraces).toBeGreaterThan(0);
    expect(matchingTraces).toBeLessThan(corpus.traces);
    // One search for the whole word, not one per letter.
    expect(searches).toBeLessThanOrEqual(2);
    await snap("search/text");
  });

  test("filters by time range, on each trace's start time", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    const { start, end } = state.search.timeRange;
    const expected = expectedSearch("synthetic", { time_start: start, time_end: end });
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { from: start, to: end }));
    await expectResultCount(page, expected.total);
    expect(expected.total / corpus.traces).toBeGreaterThan(0.08);
    expect(expected.total / corpus.traces).toBeLessThan(0.12);
    // The editor shows the range in the browser's time zone (UTC in these tests).
    await chip(page, "date").getByTestId("chip-open").click();
    await expect(page.getByTestId("filter-from")).toHaveValue(start.slice(0, 16));
    await expect(page.getByTestId("filter-to")).toHaveValue(end.slice(0, 16));
    await snap("search/time-range");

    // Changing it rewrites the URL and searches again.
    await page.getByTestId("filter-to").fill(start.slice(0, 11) + "07:00");
    await applyFilter(page);
    await expect(page).toHaveURL(/to=2026-11-01T07%3A00/);
    await expectResultCount(page, expectedSearch("synthetic", { time_start: start, time_end: `${start.slice(0, 11)}07:00:00.000Z` }).total);
  });

  test("combines filters, and Clear removes them all", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    const { start, end } = state.search.timeRange;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error", model: state.search.model.name, from: start, to: end }));
    const expected = expectedSearch("synthetic", { status: ["error"], models: [state.search.model.name], time_start: start, time_end: end });
    await expectResultCount(page, expected.total);
    expect(expected.total).toBeGreaterThan(0);
    expect(expected.total).toBeLessThan(Math.min(expectedSearch("synthetic", { status: ["error"] }).total, state.search.timeRange.matchingTraces));
    expect(await firstTraceIds(page, 10)).toEqual(expected.ids.slice(0, 10));
    await expect(page.getByTestId("filter-chip")).toHaveCount(3);
    await expect(chip(page, "status")).toContainText("error");
    await expect(chip(page, "model")).toContainText(state.search.model.name);
    await snap("search/combined-filters");

    await page.getByTestId("filter-clear").click();
    await expect(page).toHaveURL(/\/ui\/t\/acme\/synthetic$/);
    await expectResultCount(page, 10_000, true);
    await expect(page.getByTestId("filter-chip")).toHaveCount(0);
    await expect(page.getByTestId("filter-clear")).toBeDisabled();
  });

  test("says so when nothing matches", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "zzzqqqxxx" }));
    await expect(page.getByTestId("results-empty")).toContainText("No traces match");
    await expect(page.getByTestId("results-count")).toHaveText("0");
    await snap("search/no-matches");
  });

  test("shows a loading state first, then keeps the old results visible while a new search runs", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    const hold = await holdApi(page, { match: "**/v1/traces/search" });
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expect(page.getByTestId("results-loading")).toBeVisible();
    await snap("search/loading-first");
    hold.release();
    await expectResultCount(page, 10_000, true);

    const second = await holdApi(page, { match: "**/v1/traces/search" });
    await openAddFilter(page, "status");
    await page.getByTestId("filter-editor").getByLabel("error").check();
    await applyFilter(page);
    await expect(page.getByTestId("results")).toHaveAttribute("data-stale", "true");
    await expect(page.getByTestId("results-updating")).toBeVisible();
    await expect(page.getByTestId("result-row").first()).toBeVisible();
    await snap("search/updating-keeps-old-results");
    second.release();
    await expectResultCount(page, expectedSearch("synthetic", { status: ["error"] }).total);
  });

  test("typing in the text box never blocks: keystrokes land while results are on screen", async ({ page, state }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, 10_000, true);
    const box = page.getByTestId("filter-text");
    const started = Date.now();
    await box.pressSequentially("refund policy for orders", { delay: 0 });
    const elapsed = Date.now() - started;
    await expect(box).toHaveValue("refund policy for orders");
    test.info().annotations.push({ type: "typing", description: `24 keystrokes in ${elapsed} ms with a page of results loaded` });
    expect(elapsed).toBeLessThan(1500);
  });

  test("a pause after a space does not glue two words together", async ({ page, state }) => {
    const corpus = state.corpora.small;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    const box = page.getByTestId("filter-text");
    await box.pressSequentially("refund ", { delay: 20 });
    // Long enough for the search to run and the URL to change while the space is still the last character.
    await expect(page).toHaveURL(/q=refund$/);
    await page.waitForTimeout(500);
    await box.pressSequentially("policy", { delay: 20 });
    await expect(box).toHaveValue("refund policy");
    await expect(page).toHaveURL(/q=refund(\+|%20)policy$/);
  });

  test("clicking a result opens the trace and Results brings the same list back", async ({ page, state }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error", sort: "cost" }));
    const total = expectedSearch("synthetic", { status: ["error"] }).total;
    await expectResultCount(page, total);
    const first = page.getByTestId("result-row").first();
    const traceId = (await first.getAttribute("data-trace-id")) ?? "";
    await first.click();
    await expect(page.getByTestId("trace-title")).toHaveText(traceId);
    await expect(page).toHaveURL(/status=error/);
    await expect(page).toHaveURL(/sort=cost/);
    await page.getByTestId("back-to-results").click();
    await expect(page).toHaveURL(/\/ui\/t\/acme\/synthetic\?/);
    await expect(chip(page, "status")).toContainText("error");
    await expect(page.getByTestId("sort-cost")).toHaveAttribute("data-sorted", "desc");
    await expectResultCount(page, total);
    await expect(page.getByTestId("result-row").first()).toHaveAttribute("data-trace-id", traceId);
  });

  test("j, k and the arrow keys choose a result and keep it in view; Enter opens it, and Esc on the trace comes back to it", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error", sort: "cost" }));
    const { total, ids } = expectedSearch("synthetic", { status: ["error"], sort: { by: "cost", order: "desc" } });
    await expectResultCount(page, total);
    expect(await firstTraceIds(page, 5)).toEqual(ids.slice(0, 5));
    const chosen = page.locator('[data-testid="result-row"][data-chosen="true"]');
    const rowAt = (index: number) => page.locator(`[data-testid="result-row"][data-index="${index}"]`);
    await expect(chosen).toHaveCount(0);

    // The first press takes the first row; then one row at a time, never past the top.
    await page.keyboard.press("j");
    await expect(rowAt(0)).toHaveAttribute("data-chosen", "true");
    await page.keyboard.press("j");
    await page.keyboard.press("ArrowDown");
    await expect(rowAt(2)).toHaveAttribute("data-chosen", "true");
    await expect(rowAt(2)).toHaveAttribute("aria-current", "true");
    await page.keyboard.press("k");
    await expect(rowAt(1)).toHaveAttribute("data-chosen", "true");
    for (let press = 0; press < 4; press += 1) await page.keyboard.press("ArrowUp");
    await expect(rowAt(0)).toHaveAttribute("data-chosen", "true");
    await expect(chosen).toHaveCount(1);
    // Caps Lock does not matter.
    await page.keyboard.press("J");
    await expect(rowAt(1)).toHaveAttribute("data-chosen", "true");
    // Far down the list, the chosen row is scrolled into view.
    for (let press = 0; press < 29; press += 1) await page.keyboard.press("ArrowDown");
    await expect(rowAt(30)).toHaveAttribute("data-chosen", "true");
    await expect(rowAt(30)).toBeInViewport();
    await expect(rowAt(0)).not.toBeInViewport();
    await snap("search/keyboard-chosen");

    // Enter opens the chosen trace with the list's filters and sort; Esc comes back to the list, the same row chosen.
    const traceId = ids[30] ?? "";
    await page.keyboard.press("Enter");
    await expect(page.getByTestId("trace-title")).toHaveText(traceId);
    await expect(page).toHaveURL(/status=error/);
    await expect(page).toHaveURL(/sort=cost/);
    await expect(page.getByTestId("span-row").first()).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(page.getByTestId("search-page")).toBeVisible();
    await expect(chip(page, "status")).toContainText("error");
    await expect(page.getByTestId("sort-cost")).toHaveAttribute("data-sorted", "desc");
    await expect(page.locator(`[data-testid="result-row"][data-trace-id="${traceId}"]`)).toHaveAttribute("data-chosen", "true");
    await page.keyboard.press("j");
    await expect(rowAt(31)).toHaveAttribute("data-chosen", "true");

    // A tick box that has the focus (after a click) is not a text box: the keys still choose, Enter and the arrows included,
    // and the arrow keys do not scroll the list by themselves.
    await page.locator(`[data-testid="row-tick"][data-trace-id="${ids[33] ?? ""}"] input`).click();
    await expect(page.getByTestId("ticked-trace")).toHaveCount(1);
    await page.keyboard.press("ArrowDown");
    await expect(rowAt(32)).toHaveAttribute("data-chosen", "true");
    await page.keyboard.press("j");
    await expect(rowAt(33)).toHaveAttribute("data-chosen", "true");
    const topBefore = param(page, "top");
    await page.keyboard.press("ArrowUp");
    await expect(rowAt(32)).toHaveAttribute("data-chosen", "true");
    await page.waitForTimeout(400);
    expect(param(page, "top")).toBe(topBefore);
    // Space still ticks and unticks it.
    await page.keyboard.press("Space");
    await expect(page.getByTestId("ticked-trace")).toHaveCount(0);
    // The Keys list holds the keys back while it is open; Esc closes it.
    await page.getByTestId("keys-hint").locator("summary").click();
    await expect(page.getByTestId("keys-list")).toContainText("Enteropen the chosen trace");
    await page.keyboard.press("j");
    await expect(rowAt(32)).toHaveAttribute("data-chosen", "true");
    await page.keyboard.press("Escape");
    await expect(page.getByTestId("keys-list")).toBeHidden();
    await page.keyboard.press("j");
    await expect(rowAt(33)).toHaveAttribute("data-chosen", "true");
    await page.keyboard.press("Enter");
    await expect(page.getByTestId("trace-title")).toHaveText(ids[33] ?? "");
    await page.goBack();
    await expect(page.getByTestId("search-page")).toBeVisible();

    // Another sort is another list: nothing is chosen in it.
    await page.getByTestId("sort-duration").click();
    await expect(page).toHaveURL(/sort=duration/);
    await expectResultCount(page, total);
    await expect(chosen).toHaveCount(0);
    await page.keyboard.press("ArrowDown");
    await expect(rowAt(0)).toHaveAttribute("data-chosen", "true");
    // Letters typed into the text box are text, not moves.
    await page.getByTestId("filter-text").focus();
    await page.keyboard.type("j");
    await expect(page.getByTestId("filter-text")).toHaveValue("j");
    await expect(rowAt(1)).not.toHaveAttribute("data-chosen", "true");
  });
});

test.describe("text typed or pasted by a person", () => {
  /** Everything the server answered to a search while the test ran. */
  function searchStatuses(page: import("@playwright/test").Page): number[] {
    const statuses: number[] = [];
    page.on("response", (response) => {
      if (response.url().endsWith("/v1/traces/search")) statuses.push(response.status());
    });
    return statuses;
  }

  async function typeText(page: import("@playwright/test").Page, text: string): Promise<void> {
    await page.getByTestId("filter-text").fill(text);
    // The address holds the text once typing has paused. Text that could be read as JSON (-5, "quoted") is kept in quotes there.
    const inAddress = () => {
      const raw = new URL(page.url()).searchParams.get("q");
      if (raw === null) return null;
      try {
        const parsed: unknown = JSON.parse(raw);
        return typeof parsed === "string" ? parsed : raw;
      } catch {
        return raw;
      }
    };
    await expect.poll(inAddress, { timeout: 10_000 }).toBe(text.trim() === "" ? null : text.trim());
  }

  test("an error message pasted from a trace finds it", async ({ page, state, snap }) => {
    const corpus = state.corpora.synthetic;
    const statuses = searchStatuses(page);
    const bodies = searchBodies(page);
    // The first failed trace whose first error has punctuation in it, as real ones do.
    const failed = expectedSearch("synthetic", { status: ["error"] }).traces;
    const picked = failed.find((trace) => /[:'"()\-]/.test(trace.row.first_error?.message ?? ""));
    expect(picked, "a failed trace with punctuation in its error").toBeDefined();
    const traceId = picked?.row.trace_id ?? "";
    const message = picked?.row.first_error?.message ?? "";
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error" }));
    await resultCount(page);

    await typeText(page, message);
    const found = await resultCount(page);
    await expect(page.getByTestId("error-panel")).toHaveCount(0);
    // The total is what the words sent make of the corpus, and the trace the message came from is among the matches.
    const sent = String(bodies.at(-1)?.text_query ?? "");
    expect(sent).not.toBe("");
    const expected = expectedSearch("synthetic", { status: ["error"], text_query: sent });
    expect(found).toBe(expected.total);
    expect(expected.ids).toContain(traceId);
    expect(await firstTraceIds(page, 10)).toEqual(expected.ids.slice(0, 10));
    expect(statuses.every((status) => status === 200), `search answers: ${statuses.join(", ")}`).toBe(true);
    await snap("search/text-pasted-error");
  });

  test("punctuation, quotes, brackets and operator words never make an error", async ({ page, state }) => {
    const corpus = state.corpora.small;
    const statuses = searchStatuses(page);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    const awkward = [
      "it's",
      "apply-patch: upstream returned HTTP 503",
      '"refund',
      "(refund",
      "refund)",
      "NOT refund",
      "refund AND",
      "refund OR",
      "AND",
      "foo:",
      "name:refund",
      "-5",
      "[1]",
      "{a TO b}",
      "refund~2",
      "refund^3",
      "re*",
      "C:\\temp\\file.txt",
      'say "hello world" and "unfinished',
      "<script>alert(1)</script>",
      "100% & more?",
      "a".repeat(300),
      "((((((((((refund OR policy) order) OR card) help) OR account) billing) OR plan) store) OR order) carrier",
      "-", "NOT", "- -refund", "refund -(policy", "refund NOT NOT policy", ") refund (",
    ];
    for (const text of awkward) {
      await typeText(page, text);
      await resultCount(page);
      await expect(page.getByTestId("error-panel"), `after typing ${text}`).toHaveCount(0);
      await expect(page.getByTestId("filter-text")).toHaveValue(text);
    }
    expect(statuses.length).toBeGreaterThan(10);
    expect(statuses.every((status) => status === 200), `search answers: ${statuses.join(", ")}`).toBe(true);
  });

  test("every word must be in the same span, and quotes keep words next to each other", async ({ page, state }) => {
    const edge = state.corpora.edge;
    await page.goto(searchUrl(edge.tenant, edge.namespace));
    await expectResultCount(page, edge.traces);
    const unicodeRow = page.locator(`[data-testid="result-row"][data-trace-id="${edge.unicode.traceId}"]`);

    // The unicode trace's input is "Schöne Grüße aus Köln".
    await typeText(page, "Köln schöne");
    await expectResultCount(page, 1);
    await expect(unicodeRow).toBeVisible();

    await typeText(page, "schöne Zürich");
    await expectResultCount(page, 0);
    await expect(page.getByTestId("results-empty")).toBeVisible();

    await typeText(page, '"Grüße aus"');
    await expectResultCount(page, 1);
    await expect(unicodeRow).toBeVisible();

    await typeText(page, '"aus Grüße"');
    await expectResultCount(page, 0);

    await typeText(page, "aus, Grüße!");
    await expectResultCount(page, 1);
    await expect(unicodeRow).toBeVisible();

    await typeText(page, "你好，来自科隆的问候");
    await expectResultCount(page, 1);
    await expect(unicodeRow).toBeVisible();
  });

  test("a very long paste is cut, searched by its first words, and still gives a link that opens", async ({ page, state, snap }) => {
    const corpus = state.corpora.small;
    const statuses = searchStatuses(page);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    // A stack trace's worth of text: 70,000 characters, more than an address can hold.
    const paste = Array.from({ length: 10_000 }, (_, index) => `frame${index}`).join(" ");
    const box = page.getByTestId("filter-text");
    await box.fill(paste);
    const kept = await box.inputValue();
    expect(kept.length).toBe(2000);
    expect(paste.startsWith(kept)).toBe(true);
    await expect(page.getByTestId("text-shortened")).toContainText("only the first 32 words");
    await resultCount(page);
    await expect(page.getByTestId("error-panel")).toHaveCount(0);
    await snap("search/text-long-paste");

    // The address holds what the box holds, and opens again.
    await page.reload();
    await expect(page.getByTestId("search-bar")).toBeVisible();
    await expect(box).toHaveValue(kept);
    await expect(page.getByTestId("text-shortened")).toBeVisible();
    expect(statuses.every((status) => status === 200), `search answers: ${statuses.join(", ")}`).toBe(true);
  });

  test("a word too long for the server's index is left out, and the page says why", async ({ page, state, snap }) => {
    const corpus = state.corpora.small;
    const statuses = searchStatuses(page);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "refund" }));
    const refunds = await resultCount(page);
    expect(refunds).toBeGreaterThan(0);
    expect(refunds).toBeLessThan(corpus.traces);

    // A 64-character request id next to an ordinary word: the word is searched, the id is named as the problem.
    const id = "0123456789abcdef".repeat(4);
    await typeText(page, `refund ${id}`);
    await expectResultCount(page, refunds);
    await expect(page.getByTestId("text-unindexed")).toContainText("too long to be found");
    await expect(page.getByTestId("text-unindexed")).toContainText("0123456789abcdef");
    await snap("search/text-word-too-long");

    // Alone, it leaves nothing to search for: every trace is listed and the page says the filter was left out.
    await typeText(page, id);
    await expectResultCount(page, corpus.traces);
    await expect(page.getByTestId("text-unindexed")).toBeVisible();
    await expect(page.getByTestId("results-summary")).toContainText("The text filter was left out");
    expect(statuses.every((status) => status === 200), `search answers: ${statuses.join(", ")}`).toBe(true);
  });

  test("text with no letters or digits is left out, and the page says so", async ({ page, state, snap }) => {
    const corpus = state.corpora.small;
    const statuses = searchStatuses(page);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "refund" }));
    const narrowed = await resultCount(page);
    expect(narrowed).toBeLessThan(corpus.traces);
    await typeText(page, "--- (?) ---");
    await expectResultCount(page, corpus.traces);
    await expect(page.getByTestId("text-ignored")).toContainText("no letters or digits");
    await expect(page.getByTestId("error-panel")).toHaveCount(0);
    expect(statuses.every((status) => status === 200), `search answers: ${statuses.join(", ")}`).toBe(true);
    await snap("search/text-without-words");
    // The same view from a pasted address.
    await page.reload();
    await expectResultCount(page, corpus.traces);
    await expect(page.getByTestId("text-ignored")).toBeVisible();
    await expect(page.getByTestId("filter-text")).toHaveValue("--- (?) ---");
  });
});

test.describe("the results list", () => {
  test("each row's icon is the trace's status, the worst among its spans", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    const expected = new Map(expectedSearch("prod", {}).traces.map((trace) => [trace.row.trace_id, trace.row.status]));
    expect(new Set(expected.values())).toEqual(new Set(["ok", "error", "timeout"]));
    // Sorted by duration, the long-running, timed-out traces come first, with failed and ok ones among them.
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { sort: "duration" }));
    await expectResultCount(page, corpus.traces);
    const shown = await page.getByTestId("result-row").evaluateAll((rows) =>
      rows.map((row) => ({ traceId: row.getAttribute("data-trace-id") ?? "", status: row.querySelector("[data-status]")?.getAttribute("data-status") ?? "", colour: getComputedStyle(row.querySelector("[data-status]") ?? row).color })),
    );
    expect(shown.length).toBeGreaterThan(10);
    for (const row of shown) expect(row.status, row.traceId).toBe(expected.get(row.traceId));
    // Three statuses, three colours.
    const colours = new Map(shown.map((row) => [row.status, row.colour]));
    expect(colours.size).toBe(3);
    expect(new Set(colours.values()).size).toBe(colours.size);
    await snap("search/status-icons");
  });

  test("new spans are announced, and Refresh loads them without a page reload", async ({ page, request, snap }) => {
    test.setTimeout(90_000);
    // Its own namespace, so the counts the other tests rely on never change.
    const namespace = "e2e-live";
    const stamp = Date.now();
    const span = (traceId: string) => ({
      tenant_id: "acme",
      namespace,
      trace_id: traceId,
      span_id: "root",
      parent_span_id: null,
      span_type: "agent",
      name: "live",
      start_time: new Date(stamp).toISOString(),
      end_time: new Date(stamp + 1000).toISOString(),
      status: "ok",
      input: null,
      output: null,
      tokens: null,
      cost_usd: null,
      model: null,
      provider: null,
      error: null,
    });
    expect((await request.post("/v1/spans", { data: { spans: [span(`live-${stamp}-a`)] } })).ok()).toBeTruthy();

    await page.goto(searchUrl("acme", namespace));
    const before = await resultCount(page);
    expect(before).toBeGreaterThan(0);
    await expect(page.locator(`[data-testid="result-row"][data-trace-id="live-${stamp}-a"]`)).toBeVisible();
    await expect(page.getByTestId("newer-writes")).toHaveCount(0);
    // The sidebar has to know the namespace's last write before a later one can be noticed.
    await expect(page.locator(`[data-testid="namespace-row"][data-namespace="${namespace}"]`)).toBeVisible();

    expect((await request.post("/v1/spans", { data: { spans: [span(`live-${stamp}-b`)] } })).ok()).toBeTruthy();
    // Nothing changes under the reader; within the sidebar's next refresh the page says there is more.
    await expect(page.getByTestId("newer-writes")).toBeVisible({ timeout: 30_000 });
    await snap("search/written-to-since-loaded");
    expect(await resultCount(page)).toBe(before);
    await expect(page.locator(`[data-testid="result-row"][data-trace-id="live-${stamp}-b"]`)).toHaveCount(0);

    await page.getByTestId("results-refresh").click();
    await expectResultCount(page, before + 1);
    await expect(page.locator(`[data-testid="result-row"][data-trace-id="live-${stamp}-b"]`)).toBeVisible();
    await expect(page.getByTestId("newer-writes")).toHaveCount(0);

    // No false alarm: a write that a Refresh has already picked up is not announced by the sidebar's next refresh.
    expect((await request.post("/v1/spans", { data: { spans: [span(`live-${stamp}-c`)] } })).ok()).toBeTruthy();
    await page.getByTestId("results-refresh").click();
    await expectResultCount(page, before + 2);
    const nextSidebarRefresh = page.waitForResponse((response) => response.url().includes("/v1/namespaces"), { timeout: 30_000 });
    await nextSidebarRefresh;
    await page.waitForResponse((response) => response.url().includes("/v1/namespaces"), { timeout: 30_000 });
    await expect(page.getByTestId("newer-writes")).toHaveCount(0);
  });

  test("capital letters, accents and a dotted İ are found whatever case they are typed in", async ({ page, request }) => {
    const namespace = "e2e-live";
    const traceId = `letters-${Date.now()}`;
    const span = {
      tenant_id: "acme",
      namespace,
      trace_id: traceId,
      span_id: "root",
      parent_span_id: null,
      span_type: "llm",
      name: "letters",
      start_time: new Date().toISOString(),
      end_time: null,
      status: "ok",
      input: { text: "Flights to İstanbul, a CAFÉ on the Straße, Naïve O'Brien" },
      output: null,
      tokens: null,
      cost_usd: null,
      model: null,
      provider: null,
      error: null,
    };
    expect((await request.post("/v1/spans", { data: { spans: [span] } })).ok()).toBeTruthy();
    await page.goto(searchUrl("acme", namespace));
    await resultCount(page);
    const row = page.locator(`[data-testid="result-row"][data-trace-id="${traceId}"]`);
    for (const typed of ["İstanbul", "café", "Café STRASSE".replace("STRASSE", "straße"), "naïve o'brien", '"to İstanbul"', "FLIGHTS"]) {
      await page.getByTestId("filter-text").fill(typed);
      await expect(page.getByTestId("filter-text")).toHaveValue(typed);
      await expect(async () => {
        await resultCount(page);
        await expect(row, `typed ${typed}`).toBeVisible({ timeout: 1000 });
      }).toPass({ timeout: 15_000 });
    }
  });

  test("another namespace's rows are never shown while a namespace loads", async ({ page, state }) => {
    const small = state.corpora.small;
    const prod = state.corpora.prod;
    await page.goto(searchUrl(small.tenant, small.namespace));
    await expectResultCount(page, small.traces);
    const hold = await holdApi(page, { match: "**/v1/traces/search" });
    await page.locator(`[data-testid="namespace-row"][data-tenant="${prod.tenant}"][data-namespace="${prod.namespace}"]`).click();
    await expect(page.getByTestId("namespace-title")).toHaveText(prod.namespace);
    await expect.poll(() => hold.hits).toBeGreaterThan(0);
    // Loading, with none of the other namespace's traces left on screen to be clicked by mistake.
    await expect(page.getByTestId("results-loading")).toBeVisible();
    await expect(page.getByTestId("result-row")).toHaveCount(0);
    hold.release();
    await expectResultCount(page, prod.traces);
  });

  test("Clear pressed while still typing clears for good", async ({ page, state }) => {
    const corpus = state.corpora.small;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "ok" }));
    await resultCount(page);
    const box = page.getByTestId("filter-text");
    await box.pressSequentially("refund", { delay: 10 });
    // Before the typing pause has passed.
    await page.getByTestId("filter-clear").click();
    await expect(box).toHaveValue("");
    await page.waitForTimeout(1000);
    await expect(box).toHaveValue("");
    expect(new URL(page.url()).search).toBe("");
    await expect(page.getByTestId("filter-chip")).toHaveCount(0);
    await expectResultCount(page, corpus.traces);
  });
});

test.describe("in another time zone", () => {
  test.use({ timezoneId: "America/New_York" });

  test("times are shown and entered in the browser's zone, and the page says which", async ({ page, request, state }) => {
    const corpus = state.corpora.small;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    await expect(page.getByTestId("time-zone")).toHaveText("Times in America/New_York");

    // The first row's time is the API's instant, written out in New York time.
    const answer = await request.post("/v1/traces/search", { data: { tenant_id: corpus.tenant, namespace: corpus.namespace, limit: 1 } });
    const [newest] = ((await answer.json()) as { traces: { trace_id: string; start_time: string }[] }).traces;
    const parts = new Intl.DateTimeFormat("en-CA", { timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23" }).formatToParts(new Date(newest?.start_time ?? ""));
    const part = (type: string) => parts.find((item) => item.type === type)?.value ?? "";
    const local = `${part("year")}-${part("month")}-${part("day")} ${part("hour")}:${part("minute")}:${part("second")}`;
    await expect(page.getByTestId("result-row").first()).toContainText(local);
    await expect(page.getByTestId("result-row").first()).toHaveAttribute("data-trace-id", newest?.trace_id ?? "");

    // 08:00 typed in New York in winter is 13:00 UTC in the address, and reads 08:00 again after a reload.
    await openAddFilter(page, "date");
    await page.getByTestId("filter-from").fill("2026-12-10T08:00");
    await applyFilter(page);
    await expect.poll(() => new URL(page.url()).searchParams.get("from")).toBe("2026-12-10T13:00:00.000Z");
    await expect(chip(page, "date")).toContainText("from 2026-12-10 08:00");
    await page.reload();
    await chip(page, "date").getByTestId("chip-open").click();
    await expect(page.getByTestId("filter-from")).toHaveValue("2026-12-10T08:00");
    // In summer the same wall-clock time is 12:00 UTC.
    await page.getByTestId("filter-from").fill("2026-07-10T08:00");
    await applyFilter(page);
    await expect.poll(() => new URL(page.url()).searchParams.get("from")).toBe("2026-07-10T12:00:00.000Z");
  });
});
