// The search page's filters: chips, "Add filter" with one editor per kind,
// dropdowns filled from the namespace's schema, the custom filter, and the
// "no results" display. Every total and every first row is checked against
// the oracle, which works the answer out from the corpus's own spans.
import type { Page } from "@playwright/test";
import { expect, failApi, restoreApi, test } from "./fixtures";
import { expectedSearch } from "./harness/expected";
import type { SearchBody } from "./harness/oracle";
import { applyFilter, chip, expectResultCount, firstTraceIds, openAddFilter, resultCount, resultTotal, searchBodies, searchUrl } from "./ui-helpers";

/** globex/prod: 500 traces of every shape, with scores, tags and attribute paths of several types. */
const PROD = "prod" as const;
const FIRST_ROWS = 12;

/** Waits for the list to show the oracle's total and its first rows, in order. */
async function expectMatches(page: Page, body: SearchBody): Promise<number> {
  const expected = expectedSearch(PROD, body);
  await expectResultCount(page, expected.total, expected.capped);
  if (expected.total === 0) await expect(page.getByTestId("results-empty")).toBeVisible();
  else expect(await firstTraceIds(page, FIRST_ROWS)).toEqual(expected.ids.slice(0, FIRST_ROWS));
  return expected.total;
}

/** The request the page sent last. */
const last = (bodies: Record<string, unknown>[]) => bodies.at(-1) ?? {};

test.describe("filters as chips", () => {
  test("Add filter offers every kind; an applied filter is a highlighted chip, marked in the menu, and x removes it", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    await page.getByTestId("add-filter").click();
    const menu = page.getByTestId("filter-menu");
    await expect(menu.getByRole("menuitem")).toHaveText(["Status", "Model", "Span type", "Tag", "Root name starts with", "Date", "Trace latency", "Span latency", "Trace cost", "Span cost", "Score", "Custom filter (attribute path)"]);
    await snap("search/filters-menu");

    await page.getByTestId("add-filter-status").click();
    await page.getByTestId("filter-editor").getByLabel("error").check();
    await snap("search/filter-editor-status");
    const bodies = searchBodies(page);
    await applyFilter(page);
    await expect(page).toHaveURL(/status=error/);
    const status = chip(page, "status");
    await expect(status).toContainText("Status");
    await expect(status).toContainText("error");
    // Highlighted: the accent colour, unlike an inactive control.
    await expect(status).toHaveClass(/active/);
    expect(await status.evaluate((element) => getComputedStyle(element).borderColor)).toBe("rgb(15, 118, 110)");
    await expectMatches(page, { status: ["error"] });
    expect(last(bodies).status).toEqual(["error"]);
    // The menu marks the kinds in use.
    await page.getByTestId("add-filter").click();
    await expect(page.getByTestId("add-filter-status")).toHaveAttribute("data-active", "true");
    await expect(page.getByTestId("add-filter-model")).toHaveAttribute("data-active", "false");
    await snap("search/filters-menu-marks-active");
    await page.keyboard.press("Escape");
    await expect(menu).toHaveCount(0);
    await snap("search/filter-chip-status");

    await status.getByTestId("chip-remove").click();
    await expect(page.getByTestId("filter-chips")).toHaveCount(0);
    expect(new URL(page.url()).search).toBe("");
    await expectResultCount(page, corpus.traces);
  });

  test("a chip opens its filter again, with its values, to change it", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "error" }));
    await expectMatches(page, { status: ["error"] });
    await chip(page, "status").getByTestId("chip-open").click();
    const editor = page.getByTestId("filter-editor");
    await expect(editor.getByLabel("error")).toBeChecked();
    await expect(editor.getByLabel("timeout")).not.toBeChecked();
    await expect(chip(page, "status")).toHaveClass(/editing/);
    await editor.getByLabel("timeout").check();
    await snap("search/filter-chip-editing");
    await applyFilter(page);
    await expect(chip(page, "status")).toContainText("error or timeout");
    await expectMatches(page, { status: ["error", "timeout"] });
    // Escape leaves a filter as it was.
    await chip(page, "status").getByTestId("chip-open").click();
    await page.getByTestId("filter-editor").getByLabel("error").uncheck();
    await page.keyboard.press("Escape");
    await expect(page.getByTestId("filter-editor")).toHaveCount(0);
    await expect(chip(page, "status")).toContainText("error or timeout");
    // A filter needs a value: with none picked, Apply is refused and says why.
    await chip(page, "status").getByTestId("chip-open").click();
    await page.getByTestId("filter-editor").getByLabel("error").uncheck();
    await page.getByTestId("filter-editor").getByLabel("timeout").uncheck();
    await expect(page.getByTestId("filter-apply")).toBeDisabled();
    await expect(page.getByTestId("filter-problem")).toHaveText("Pick at least one.");
  });

  test("status: the trace's status, the worst among its spans", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    for (const status of ["ok", "timeout"] as const) {
      await page.goto(searchUrl(corpus.tenant, corpus.namespace));
      await openAddFilter(page, "status");
      await page.getByTestId("filter-editor").getByLabel(status, { exact: true }).check();
      await applyFilter(page);
      await expectMatches(page, { status: [status] });
      const icons = await page.getByTestId("result-row").evaluateAll((rows) => rows.map((row) => row.querySelector("[data-status]")?.getAttribute("data-status")));
      expect(new Set(icons)).toEqual(new Set([status]));
    }
    await snap("search/filter-status-timeout");
  });
});

test.describe("dropdowns from the schema", () => {
  interface Schema {
    models: string[];
    tags: string[];
    span_types: string[];
    score_names: string[];
  }

  test("model, span type and tag offer the namespace's values, and several picked values are OR-ed", async ({ page, request, state, snap }) => {
    const corpus = state.corpora.prod;
    const schemaResponse = await request.get(`/v1/namespaces/${corpus.tenant}/${corpus.namespace}/schema`);
    expect(schemaResponse.status()).toBe(200);
    const schema = (await schemaResponse.json()) as Schema;
    // The schema itself agrees with the corpus.
    const traces = expectedSearch(PROD, {}).traces;
    const distinct = (pick: (row: (typeof traces)[number]["row"]) => string[]) => [...new Set(traces.flatMap((trace) => pick(trace.row)))].sort();
    expect(schema.models).toEqual(distinct((row) => row.models));
    expect(schema.tags).toEqual(distinct((row) => row.tags));
    expect(schema.span_types).toEqual(distinct((row) => row.span_types));

    let schemaRequests = 0;
    page.on("request", (sent) => {
      if (new URL(sent.url()).pathname.endsWith("/schema")) schemaRequests += 1;
    });
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    const cases = [
      { kind: "model", offered: schema.models, pick: ["claude-sonnet-4-5"], body: { models: ["claude-sonnet-4-5"] } },
      { kind: "type", offered: schema.span_types, pick: ["eval"], body: { models: ["claude-sonnet-4-5"], span_types: ["eval"] } },
      { kind: "tag", offered: schema.tags, pick: ["rag", "support"], body: { models: ["claude-sonnet-4-5"], span_types: ["eval"], tags: ["rag", "support"] } },
    ];
    for (const item of cases) {
      const editor = await openAddFilter(page, item.kind);
      await expect(editor.getByTestId("schema-note")).toHaveAttribute("data-state", "loaded");
      const offered = await editor.locator('[data-testid="filter-options"] input').evaluateAll((inputs) => inputs.map((input) => (input as HTMLInputElement).value));
      expect(offered, item.kind).toEqual(item.offered);
      for (const value of item.pick) await editor.getByLabel(value, { exact: true }).check();
      await snap(`search/dropdown-${item.kind}`);
      await applyFilter(page);
      await expect(chip(page, item.kind)).toContainText(item.pick.join(" or "));
      await expectMatches(page, item.body);
    }
    expect(schemaRequests).toBe(1);
    await snap("search/dropdown-filters-applied");
  });

  test("when the schema cannot be read, the dropdowns still offer what the results show", async ({ page, state }) => {
    const corpus = state.corpora.prod;
    await failApi(page, { match: "**/schema", status: 504 });
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    const editor = await openAddFilter(page, "model");
    await expect(editor.getByTestId("schema-note")).toHaveAttribute("data-state", "failed");
    const offered = await editor.locator('[data-testid="filter-options"] input').evaluateAll((inputs) => inputs.map((input) => (input as HTMLInputElement).value));
    const shown = await page.getByTestId("result-row").evaluateAll((rows) => rows.flatMap((row) => [...row.querySelectorAll(".chips .chip")].map((item) => item.textContent ?? "")));
    expect(offered.length).toBeGreaterThan(0);
    for (const model of shown) expect(offered).toContain(model);
    await expect(page.getByTestId("error-panel")).toHaveCount(0);
    await restoreApi(page);
  });
});

test.describe("each filter kind", () => {
  test("root name prefix, one or several", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    await openAddFilter(page, "root");
    await page.getByTestId("filter-root").fill("co");
    await applyFilter(page);
    await expect(chip(page, "root")).toContainText('"co"');
    await expectMatches(page, { root_name_prefix: ["co"] });
    const names = await page.getByTestId("root-name").allInnerTexts();
    expect(names.every((name) => name.startsWith("co"))).toBe(true);

    await chip(page, "root").getByTestId("chip-open").click();
    await page.getByTestId("filter-root-more").click();
    await page.getByTestId("filter-root").nth(1).fill("rag");
    await applyFilter(page);
    await expect(chip(page, "root")).toContainText('"co" or "rag"');
    await expectMatches(page, { root_name_prefix: ["co", "rag"] });
    // Case counts.
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { root: "Co" }));
    await expectMatches(page, { root_name_prefix: ["Co"] });
    await snap("search/filter-root-prefix-no-match");
  });

  test("date range, on each trace's start time", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    const { start, end } = corpus.timeSlice;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    const editor = await openAddFilter(page, "date");
    await editor.getByTestId("filter-from").fill(start.slice(0, 16));
    await editor.getByTestId("filter-to").fill(end.slice(0, 16));
    await applyFilter(page);
    await expect(page).toHaveURL(/from=.*to=/);
    await expect(chip(page, "date")).toContainText(`${start.slice(0, 10)} ${start.slice(11, 16)} → ${end.slice(0, 10)} ${end.slice(11, 16)}`);
    const total = await expectMatches(page, { time_start: start, time_end: end });
    expect(total).toBeGreaterThan(0);
    expect(total).toBeLessThan(corpus.traces);
    const starts = await page.getByTestId("cell-start").evaluateAll((cells) => cells.map((cell) => cell.getAttribute("title") ?? ""));
    for (const value of starts) expect(Date.parse(value)).toBeGreaterThanOrEqual(Date.parse(start));
    await snap("search/filter-date-range");
    // Only a start: from then on.
    await chip(page, "date").getByTestId("chip-open").click();
    await page.getByTestId("filter-editor").getByTestId("filter-to").fill("");
    await applyFilter(page);
    await expect(chip(page, "date")).toContainText(`from ${start.slice(0, 10)}`);
    await expectMatches(page, { time_start: start });
  });

  for (const item of [
    { kind: "tlat", min: "60000", max: "", body: { trace_latency_ms: { min: 60000 } }, text: "Trace latency≥ 1m 00s" },
    { kind: "slat", min: "30000", max: "", body: { span_latency_ms: { min: 30000 } }, text: "Span latency≥ 30.0 s" },
    { kind: "tcost", min: "", max: "0.001", body: { trace_cost_usd: { max: 0.001 } }, text: "Trace cost≤ $0.001" },
    { kind: "scost", min: "0.001", max: "0.002", body: { span_cost_usd: { min: 0.001, max: 0.002 } }, text: "Span cost$0.001 – $0.002" },
  ]) {
    test(`${item.kind}: min and max`, async ({ page, state, snap }) => {
      const corpus = state.corpora.prod;
      await page.goto(searchUrl(corpus.tenant, corpus.namespace));
      await expectResultCount(page, corpus.traces);
      const bodies = searchBodies(page);
      const editor = await openAddFilter(page, item.kind);
      if (item.min) await editor.getByTestId("filter-min").fill(item.min);
      if (item.max) await editor.getByTestId("filter-max").fill(item.max);
      await applyFilter(page);
      await expect(chip(page, item.kind)).toHaveText(item.text);
      const total = await expectMatches(page, item.body);
      expect(total).toBeGreaterThan(0);
      expect(total).toBeLessThan(corpus.traces);
      expect(last(bodies)).toMatchObject(item.body);
      await snap(`search/filter-${item.kind}`);
    });
  }

  test("a range with the minimum above the maximum is refused", async ({ page, state }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    const editor = await openAddFilter(page, "tlat");
    await editor.getByTestId("filter-min").fill("500");
    await editor.getByTestId("filter-max").fill("100");
    await expect(page.getByTestId("filter-problem")).toHaveText("The minimum is above the maximum.");
    await expect(page.getByTestId("filter-apply")).toBeDisabled();
  });

  test("scores: some span's score, or the trace's highest, for a score name from the schema", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    let editor = await openAddFilter(page, "score");
    const names = await editor.getByTestId("filter-score-name").locator("option").allTextContents();
    expect(names).toEqual(["correctness", "diff_quality", "groundedness", "helpfulness", "relevance", "tests_passed", "user_feedback"]);
    await editor.getByTestId("filter-score-name").selectOption("helpfulness");
    await editor.getByTestId("filter-score-scope").selectOption("span");
    await editor.getByTestId("filter-min").fill("0.8");
    await snap("search/filter-score-editor");
    await applyFilter(page);
    await expect(chip(page, "score:0")).toContainText("helpfulness (some span) ≥ 0.8");
    await expectMatches(page, { scores: [{ name: "helpfulness", scope: "span", min: 0.8 }] });

    // A second score filter: both must hold.
    editor = await openAddFilter(page, "score");
    await editor.getByTestId("filter-score-name").selectOption("user_feedback");
    await editor.getByTestId("filter-score-scope").selectOption("trace");
    await editor.getByTestId("filter-min").fill("1");
    await applyFilter(page);
    await expect(chip(page, "score:1")).toContainText("user_feedback (trace) ≥ 1");
    await expectMatches(page, { scores: [{ name: "helpfulness", scope: "span", min: 0.8 }, { name: "user_feedback", scope: "trace", min: 1 }] });
    await snap("search/filter-scores");
    await chip(page, "score:0").getByTestId("chip-remove").click();
    await expectMatches(page, { scores: [{ name: "user_feedback", scope: "trace", min: 1 }] });
    // The trace's value is its highest score of that name: a maximum filters on it.
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { score: JSON.stringify([{ name: "groundedness", scope: "trace", max: 0.5 }]) }));
    await expectMatches(page, { scores: [{ name: "groundedness", scope: "trace", max: 0.5 }] });
  });
});

test.describe("custom filter", () => {
  interface Case {
    path: string;
    op: "eq" | "ne" | "lt" | "gt" | "contains" | "exists";
    opText: string;
    scope: "any" | "all" | "root" | "trace";
    value?: string;
    /** The value as sent: typed from the path's schema type. */
    sent?: string | number | boolean;
    chipText: string;
  }

  const CASES: Case[] = [
    { path: "attributes.channel", op: "eq", opText: "=", scope: "any", value: "web", sent: "web", chipText: 'attributes.channel · any span= "web"' },
    { path: "attributes.channel", op: "ne", opText: "!=", scope: "root", value: "web", sent: "web", chipText: 'attributes.channel · root span!= "web"' },
    { path: "attributes.attempt", op: "gt", opText: ">", scope: "any", value: "1", sent: 1, chipText: "attributes.attempt · any span> 1" },
    { path: "attributes.attempt", op: "lt", opText: "<", scope: "any", value: "3", sent: 3, chipText: "attributes.attempt · any span< 3" },
    { path: "attributes.app_version", op: "contains", opText: "contains", scope: "root", value: "beta", sent: "beta", chipText: 'attributes.app_version · root spancontains "beta"' },
    { path: "attributes.region", op: "exists", opText: "exists", scope: "all", chipText: "attributes.region · all spansexists" },
    { path: "attributes.app_version", op: "lt", opText: "<", scope: "trace", value: "2", sent: "2", chipText: 'attributes.app_version · whole trace, root span\'s attribute< "2"' },
    { path: "attributes.region", op: "contains", opText: "contains", scope: "trace", value: "us-", sent: "us-", chipText: 'attributes.region · whole trace, root span\'s attributecontains "us-"' },
    // The whole trace's own values.
    { path: "trace.duration_ms", op: "gt", opText: ">", scope: "trace", value: "60000", sent: 60000, chipText: "trace.duration_ms · whole trace> 60000" },
    { path: "trace.tool_calls", op: "gt", opText: ">", scope: "trace", value: "5", sent: 5, chipText: "trace.tool_calls · whole trace> 5" },
    { path: "trace.models", op: "contains", opText: "contains", scope: "trace", value: "gpt-4o", sent: "gpt-4o", chipText: 'trace.models · whole tracecontains "gpt-4o"' },
    { path: "trace.status", op: "eq", opText: "=", scope: "trace", value: "timeout", sent: "timeout", chipText: 'trace.status · whole trace= "timeout"' },
    { path: "trace.has_error", op: "eq", opText: "=", scope: "trace", value: "true", sent: true, chipText: "trace.has_error · whole trace= true" },
    { path: "trace.max_score", op: "lt", opText: "<", scope: "trace", value: "0.5", sent: 0.5, chipText: "trace.max_score · whole trace< 0.5" },
  ];

  for (const item of CASES) {
    test(`${item.path} ${item.opText} ${item.value ?? ""} on ${item.scope}`, async ({ page, state, snap }) => {
      const corpus = state.corpora.prod;
      await page.goto(searchUrl(corpus.tenant, corpus.namespace));
      await expectResultCount(page, corpus.traces);
      const bodies = searchBodies(page);
      const editor = await openAddFilter(page, "where");
      await expect(editor.getByTestId("schema-note")).toHaveAttribute("data-state", "loaded");
      // Paths come from the schema, attributes only, each with its type.
      const options = () => editor.getByTestId("custom-path").locator("option").evaluateAll((items) => items.map((option) => (option as HTMLOptionElement).value));
      // For spans: their attributes only. For the whole trace: its own values first, then the root span's attributes.
      const spanPaths = await options();
      expect(spanPaths.every((path) => path.startsWith("attributes"))).toBe(true);
      await editor.getByTestId("custom-scope").selectOption(item.scope);
      const paths = await options();
      if (item.scope === "trace") {
        expect(paths.filter((path) => path.startsWith("trace."))).toHaveLength(15);
        expect(paths.slice(15)).toEqual(spanPaths);
      } else {
        expect(paths).toEqual(spanPaths);
      }
      expect(paths).toContain(item.path);
      await editor.getByTestId("custom-path").selectOption(item.path);
      await editor.getByTestId("custom-op").selectOption(item.op);
      if (item.value === undefined) await expect(editor.getByTestId("custom-value")).toHaveCount(0);
      else if (item.path === "trace.has_error") await editor.getByTestId("custom-value").selectOption(item.value);
      else await editor.getByTestId("custom-value").fill(item.value);
      const name = `${item.op}-${item.path.startsWith("trace.") ? item.path.slice("trace.".length).replace(/_/g, "-") : item.scope}`;
      await snap(`search/custom-${name}-editor`);
      await applyFilter(page);
      await expect(chip(page, "where:0")).toHaveText(item.chipText);

      const path = item.scope === "trace" && !item.path.startsWith("trace.") ? `trace.${item.path}` : item.path;
      const predicate = { scope: item.scope, path, op: item.op, ...(item.sent === undefined ? {} : { value: item.sent }) };
      await expect.poll(() => last(bodies).filter).toEqual({ predicate });
      const total = await expectMatches(page, { filter: { predicate } });
      test.info().annotations.push({ type: "matches", description: `${total} of ${corpus.traces}` });
      await snap(`search/custom-${name}`);
    });
  }

  test("attribute paths in bracket form from the schema: keys with spaces, dots, digits first, other scripts", async ({ page, request, snap }) => {
    // Its own namespace, so the counts the other tests rely on never change.
    const namespace = "e2e-paths";
    const stamp = Date.now();
    const span = (traceId: string, attributes: Record<string, unknown>) => ({
      tenant_id: "acme",
      namespace,
      trace_id: traceId,
      span_id: "root",
      parent_span_id: null,
      span_type: "agent",
      name: "paths",
      start_time: new Date(stamp).toISOString(),
      end_time: new Date(stamp + 1000).toISOString(),
      status: "ok",
      attributes,
      input: null,
      output: null,
      tokens: null,
      cost_usd: null,
      model: null,
      provider: null,
      error: null,
    });
    const odd = { "space key": "a b", "dot.key": 7, "1digit": true, "ключ": "значение", plain: "x" };
    expect((await request.post("/v1/spans", { data: { spans: [span(`odd-keys-${stamp}`, odd), span(`plain-${stamp}`, { plain: "y" })] } })).ok()).toBeTruthy();
    const schema = (await (await request.get(`/v1/namespaces/acme/${namespace}/schema`)).json()) as { paths: Record<string, unknown> };
    const bracketed = ['attributes["1digit"]', 'attributes["dot.key"]', 'attributes["space key"]', 'attributes["ключ"]'];
    for (const path of bracketed) expect(Object.keys(schema.paths)).toContain(path);

    // Earlier runs leave their traces in the server's cached data: only this run's are looked for.
    const expectOnlyOddKeys = async () => {
      await resultCount(page);
      const ids = await page.getByTestId("result-row").evaluateAll((rows) => rows.map((row) => row.getAttribute("data-trace-id") ?? ""));
      expect(ids).toContain(`odd-keys-${stamp}`);
      expect(ids.every((id) => id.startsWith("odd-keys-"))).toBe(true);
    };
    await page.goto(searchUrl("acme", namespace));
    await resultCount(page);
    for (const path of bracketed) {
      const editor = await openAddFilter(page, "where");
      const offered = await editor.getByTestId("custom-path").locator("option").evaluateAll((items) => items.map((option) => (option as HTMLOptionElement).value));
      expect(offered).toContain(path);
      await editor.getByTestId("custom-path").selectOption(path);
      await editor.getByTestId("custom-op").selectOption("exists");
      await applyFilter(page);
      await expect(chip(page, "where:0")).toHaveText(`${path} · any spanexists`);
      await expectOnlyOddKeys();
      if (path === 'attributes["ключ"]') await snap("search/custom-bracket-path");
      // The link keeps it.
      await page.reload();
      await expect(chip(page, "where:0")).toHaveText(`${path} · any spanexists`);
      await expectOnlyOddKeys();
      await chip(page, "where:0").getByTestId("chip-remove").click();
      await expect(page.getByTestId("filter-chip")).toHaveCount(0);
    }
    // A value, typed by the path's type, and the root's attribute through the whole trace.
    const editor = await openAddFilter(page, "where");
    await editor.getByTestId("custom-scope").selectOption("trace");
    await editor.getByTestId("custom-path").selectOption('attributes["dot.key"]');
    await editor.getByTestId("custom-value").fill("7");
    await applyFilter(page);
    await expect(chip(page, "where:0")).toHaveText('attributes["dot.key"] · whole trace, root span\'s attribute= 7');
    await expectOnlyOddKeys();
  });

  test("several custom filters must all hold", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    let editor = await openAddFilter(page, "where");
    await editor.getByTestId("custom-path").selectOption("attributes.channel");
    await editor.getByTestId("custom-value").fill("web");
    await applyFilter(page);
    editor = await openAddFilter(page, "where");
    await editor.getByTestId("custom-path").selectOption("attributes.region");
    await editor.getByTestId("custom-op").selectOption("contains");
    await editor.getByTestId("custom-scope").selectOption("root");
    await editor.getByTestId("custom-value").fill("eu");
    await applyFilter(page);
    await expect(page.getByTestId("filter-chip")).toHaveCount(2);
    const total = await expectMatches(page, {
      filter: {
        and: [
          { predicate: { scope: "any", path: "attributes.channel", op: "eq", value: "web" } },
          { predicate: { scope: "root", path: "attributes.region", op: "contains", value: "eu" } },
        ],
      },
    });
    expect(total).toBeGreaterThan(0);
    await snap("search/custom-two-filters");
  });

  test("a value is typed by its path's schema type, and a number path refuses text", async ({ page, state }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    const editor = await openAddFilter(page, "where");
    await editor.getByTestId("custom-path").selectOption("attributes.attempt");
    await expect(editor.getByTestId("custom-path")).toContainText("attributes.attempt (i64)");
    await expect(editor.getByTestId("custom-value")).toHaveAttribute("type", "number");
    await editor.getByTestId("custom-value").fill("1.5");
    await expect(page.getByTestId("filter-problem")).toHaveText("Enter a whole number.");
    await expect(page.getByTestId("filter-apply")).toBeDisabled();
    await editor.getByTestId("custom-value").fill("2");
    await expect(editor.getByTestId("custom-preview")).toHaveText("attributes.attempt = 2 on any span");
    await applyFilter(page);
    await expect(page).toHaveURL(/%22value%22%3A2%7D/);
    await expectMatches(page, { filter: { predicate: { scope: "any", path: "attributes.attempt", op: "eq", value: 2 } } });
  });
});

test.describe("operators by type", () => {
  test("a path offers only the operators that can match its type, with a hint where they may surprise", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    const editor = await openAddFilter(page, "where");
    const ops = () => editor.getByTestId("custom-op").locator("option").allTextContents();
    await editor.getByTestId("custom-path").selectOption("attributes.attempt");
    expect(await ops()).toEqual(["=", "!=", "<", ">", "exists"]);
    await expect(editor.getByTestId("custom-hint")).toHaveCount(0);
    // Beyond 2^53 a whole number cannot be sent exactly: refused, not rounded.
    await editor.getByTestId("custom-value").fill("9007199254740993");
    await expect(page.getByTestId("filter-problem")).toContainText("cannot be sent exactly");
    await expect(page.getByTestId("filter-apply")).toBeDisabled();

    await editor.getByTestId("custom-path").selectOption("attributes.channel");
    expect(await ops()).toEqual(["=", "!=", "contains", "<", ">", "exists"]);
    await editor.getByTestId("custom-op").selectOption("lt");
    await expect(editor.getByTestId("custom-hint")).toContainText("Compares as text");
    await snap("search/custom-op-hint");

    await editor.getByTestId("custom-scope").selectOption("trace");
    await editor.getByTestId("custom-path").selectOption("trace.models");
    expect(await ops()).toEqual(["contains", "exists"]);
    // The operator chosen before does not apply to a list: the first one that does is used.
    await expect(editor.getByTestId("custom-op")).toHaveValue("contains");
    await editor.getByTestId("custom-path").selectOption("trace.has_error");
    expect(await ops()).toEqual(["=", "!=", "exists"]);
  });
});

test.describe("Back and Forward", () => {
  test("each filter, chip removal and sort is a step Back returns from, without leaving the namespace", async ({ page, state }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    await openAddFilter(page, "status");
    await page.getByTestId("filter-editor").getByLabel("error").check();
    await applyFilter(page);
    await expect(page).toHaveURL(/status=error/);
    const models = await openAddFilter(page, "model");
    await models.getByLabel("gpt-4o", { exact: true }).check();
    await applyFilter(page);
    await expect(page).toHaveURL(/model=gpt-4o/);
    await page.getByTestId("sort-duration").click();
    await expect(page).toHaveURL(/sort=duration/);
    // Typing, with pauses long enough for two searches: one step for the whole text.
    const box = page.getByTestId("filter-text");
    await box.pressSequentially("ref", { delay: 20 });
    await expect(page).toHaveURL(/q=ref(&|$)/);
    await box.pressSequentially("und", { delay: 20 });
    await expect(page).toHaveURL(/q=refund/);
    const view = async () => ({ chips: (await page.getByTestId("filter-chip").allInnerTexts()).length, text: await box.inputValue(), sorted: await page.getByTestId("sort-duration").getAttribute("data-sorted"), title: await page.getByTestId("namespace-title").innerText() });
    await expectResultCount(page, expectedSearch(PROD, { status: ["error"], models: ["gpt-4o"], text_query: "refund" }).total);

    await page.goBack();
    await expect.poll(view).toEqual({ chips: 2, text: "", sorted: "desc", title: corpus.namespace });
    await page.goBack();
    await expect.poll(view).toEqual({ chips: 2, text: "", sorted: "none", title: corpus.namespace });
    await expectResultCount(page, expectedSearch(PROD, { status: ["error"], models: ["gpt-4o"] }).total);
    await page.goBack();
    await expect.poll(view).toEqual({ chips: 1, text: "", sorted: "none", title: corpus.namespace });
    await page.goBack();
    await expect.poll(view).toEqual({ chips: 0, text: "", sorted: "none", title: corpus.namespace });
    await expectResultCount(page, corpus.traces);
    await page.goForward();
    await expect.poll(view).toEqual({ chips: 1, text: "", sorted: "none", title: corpus.namespace });

    // Removing a chip is a step too: Back brings it back, and stays in the namespace.
    await chip(page, "status").getByTestId("chip-remove").click();
    await expect(page.getByTestId("filter-chip")).toHaveCount(0);
    await page.goBack();
    await expect(chip(page, "status")).toContainText("error");
    await expect(page.getByTestId("namespace-title")).toHaveText(corpus.namespace);
    await expectResultCount(page, expectedSearch(PROD, { status: ["error"] }).total);
  });
});

test.describe("values typed into the address", () => {
  test("filters that cannot be read are left out and named; text that looks like a number stays text", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    const statuses: number[] = [];
    page.on("response", (response) => {
      if (new URL(response.url()).pathname === "/v1/traces/search") statuses.push(response.status());
    });
    const bodies = searchBodies(page);
    await page.goto(`${searchUrl(corpus.tenant, corpus.namespace)}?status=error&tlat=5000..100&from=2026-11-01T12:00:00Z&to=2026-11-01T06:00:00Z&score=${encodeURIComponent(JSON.stringify([{ name: "helpfulness", scope: "span", min: 0.9, max: 0.1 }]))}`);
    await expectMatches(page, { status: ["error"] });
    const note = page.getByTestId("url-ignored");
    await expect(note).toContainText("from (the date range ends before it starts)");
    await expect(note).toContainText("to (the date range ends before it starts)");
    await expect(note).toContainText("tlat (its minimum is above its maximum)");
    await expect(note).toContainText("score (a minimum above its maximum)");
    await expect(page.getByTestId("filter-chip")).toHaveCount(1);
    await expect(page.getByTestId("error-panel")).toHaveCount(0);
    expect(statuses.every((status) => status === 200), statuses.join(", ")).toBe(true);
    await snap("search/url-ignored");
    // Any change writes a clean address, and the note goes.
    await page.getByTestId("sort-cost").click();
    await expect(page.getByTestId("url-ignored")).toHaveCount(0);

    await page.goto(`${searchUrl(corpus.tenant, corpus.namespace)}?q=1e3`);
    await expect(page.getByTestId("filter-text")).toHaveValue("1e3");
    await expect.poll(() => bodies.at(-1)?.text_query).toBe("1e3");
    await resultCount(page);

    // Custom filters a link cannot send: an operator that cannot match the path's type (known
    // for a trace value at once, for an attribute from the schema), a number past 2^53.
    const where = [
      { path: "attributes.attempt", op: "contains", scope: "any", value: "1" },
      { path: "trace.models", op: "eq", scope: "trace", value: "gpt-4o" },
      { path: "attributes.attempt", op: "eq", scope: "any", value: 9007199254740993 },
      { path: "attributes.channel", op: "eq", scope: "any", value: "web" },
    ];
    const sent = bodies.length;
    await page.goto(`${searchUrl(corpus.tenant, corpus.namespace)}?status=bogus&where=${encodeURIComponent(JSON.stringify(where))}`);
    await expectMatches(page, { filter: { predicate: { scope: "any", path: "attributes.channel", op: "eq", value: "web" } } });
    await expect(note).toContainText("status (not ok, error or timeout)");
    await expect(note).toContainText("where (= cannot match trace.models, a []string value)");
    await expect(note).toContainText("where (a number too large to send exactly)");
    await expect(note).toContainText("where (contains cannot match attributes.attempt, a i64 value)");
    await expect(page.getByTestId("filter-chip")).toHaveCount(1);
    // Not one request went out with the filters that were left out.
    for (const body of bodies.slice(sent)) expect(JSON.stringify(body.filter)).toBe(JSON.stringify({ predicate: { scope: "any", path: "attributes.channel", op: "eq", value: "web" } }));
    await snap("search/url-ignored-custom");
  });

  test("a line under the box says that text is matched one span at a time, when it combines terms", async ({ page, state }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "refund" }));
    await resultCount(page);
    await expect(page.getByTestId("text-scope-note")).toHaveCount(0);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "refund OR invoice" }));
    await resultCount(page);
    await expect(page.getByTestId("text-scope-note")).toHaveCount(0);
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "refund -policy" }));
    await resultCount(page);
    await expect(page.getByTestId("text-scope-note")).toContainText("one span at a time");
    await expect(page.getByTestId("text-scope-note")).toContainText("NOT and -word leave out spans, not traces");
  });
});

test.describe("no results", () => {
  test("says so, names the filters that caused it, and each can be removed from there", async ({ page, state, snap }) => {
    const corpus = state.corpora.prod;
    const where = [{ path: "attributes.region", op: "exists", scope: "all" }];
    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "timeout", where: JSON.stringify(where) }));
    await expectMatches(page, { status: ["timeout"], filter: { predicate: { scope: "all", path: "attributes.region", op: "exists" } } });
    const empty = page.getByTestId("results-empty");
    await expect(empty).toContainText("No traces match");
    await expect(empty.getByTestId("filter-chip")).toHaveCount(2);
    await expect(empty.getByTestId("filter-chip").first()).toContainText("Status");
    await expect(page.getByTestId("results-count")).toHaveText("0");
    await snap("search/no-results");

    await empty.locator('[data-chip="where:0"]').getByTestId("chip-remove").click();
    await expectMatches(page, { status: ["timeout"] });
    await expect(page.getByTestId("filter-chip")).toHaveCount(1);

    await page.goto(searchUrl(corpus.tenant, corpus.namespace, { q: "zzzqqqxxx", sort: "cost" }));
    await expect(page.getByTestId("results-empty")).toBeVisible();
    await page.getByTestId("empty-clear").click();
    // Clear removes the filters and keeps the sort.
    await expect(page).toHaveURL(/\?sort=cost$/);
    await expectResultCount(page, corpus.traces);
    await expect(page.getByTestId("filter-text")).toHaveValue("");
  });
});

test.describe("a view in the URL", () => {
  test("every filter and the sort come back from a reload and from a pasted link", async ({ page, browser, state, snap }) => {
    const corpus = state.corpora.prod;
    await page.goto(searchUrl(corpus.tenant, corpus.namespace));
    await expectResultCount(page, corpus.traces);
    // Built by hand in the page...
    await page.getByTestId("filter-text").fill("refund OR invoice");
    await expect(page).toHaveURL(/q=/);
    await openAddFilter(page, "status");
    await page.getByTestId("filter-editor").getByLabel("ok", { exact: true }).check();
    await page.getByTestId("filter-editor").getByLabel("error", { exact: true }).check();
    await applyFilter(page);
    let editor = await openAddFilter(page, "model");
    await editor.getByLabel("gpt-4o", { exact: true }).check();
    await applyFilter(page);
    editor = await openAddFilter(page, "tcost");
    await editor.getByTestId("filter-min").fill("0.001");
    await applyFilter(page);
    editor = await openAddFilter(page, "where");
    await editor.getByTestId("custom-path").selectOption("attributes.region");
    await editor.getByTestId("custom-op").selectOption("ne");
    await editor.getByTestId("custom-scope").selectOption("trace");
    await editor.getByTestId("custom-value").fill("us-east-1");
    await applyFilter(page);
    await page.getByTestId("sort-duration").click();
    await expect(page).toHaveURL(/sort=duration/);
    const body: SearchBody = {
      text_query: "refund OR invoice",
      status: ["ok", "error"],
      models: ["gpt-4o"],
      trace_cost_usd: { min: 0.001 },
      filter: { predicate: { scope: "trace", path: "trace.attributes.region", op: "ne", value: "us-east-1" } },
      sort: { by: "duration", order: "desc" },
    };
    const expected = expectedSearch(PROD, body);
    await expectResultCount(page, expected.total);
    const view = async (target: Page) => ({
      chips: await target.getByTestId("filter-chip").allInnerTexts(),
      text: await target.getByTestId("filter-text").inputValue(),
      sorted: await target.getByTestId("sort-duration").getAttribute("data-sorted"),
      total: await resultCount(target),
      rows: await firstTraceIds(target, FIRST_ROWS),
    });
    const before = await view(page);
    expect(before.chips).toHaveLength(5);
    expect(before.rows).toEqual(expected.ids.slice(0, FIRST_ROWS));
    await snap("search/url-round-trip");

    // ...then reloaded...
    await page.reload();
    expect(await view(page)).toEqual(before);
    // ...and opened from the link in a new window.
    const link = page.url();
    const other = await browser.newContext({ baseURL: state.main.baseUrl, viewport: { width: 1440, height: 900 }, timezoneId: "UTC", locale: "en-US" });
    const pasted = await other.newPage();
    await pasted.goto(link);
    expect(await view(pasted)).toEqual(before);
    await other.close();
    expect((await resultTotal(page)).capped).toBe(false);
  });
});
