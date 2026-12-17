// The start page and the sidebar: tenants, namespaces, span counts, last write times.
import type { APIRequestContext, Page } from "@playwright/test";
import { expect, holdApi, test } from "./fixtures";
import { exact, searchUrl } from "./ui-helpers";

interface NamespaceEntry {
  tenant_id: string;
  namespace: string;
  span_count: number;
  last_write_time: string;
}

/** The sidebar refreshes its "… ago" labels every 15 s, so a label can be that much behind the clock. */
const LABEL_LAG_MS = 17_000;

async function listNamespaces(request: APIRequestContext): Promise<NamespaceEntry[]> {
  const response = await request.get("/v1/namespaces");
  expect(response.status()).toBe(200);
  return ((await response.json()) as { namespaces: NamespaceEntry[] }).namespaces;
}

/** "2026-11-23 21:10:54.574": how the viewer writes an instant. It uses the browser's time zone, which the tests set to UTC. */
function stamp(iso: string): string {
  return new Date(iso).toISOString().replace("T", " ").slice(0, 23);
}

/** How an age is worded: "just now", "42 s ago", "7 min ago", "3 h ago", "2 days ago". */
function ageText(ms: number): string {
  const seconds = Math.floor(Math.max(0, ms) / 1000);
  if (seconds < 10) return "just now";
  if (seconds < 60) return `${seconds} s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)} min ago`;
  if (seconds < 86_400) return `${Math.floor(seconds / 3600)} h ago`;
  const days = Math.floor(seconds / 86_400);
  return `${days} day${days === 1 ? "" : "s"} ago`;
}

/** Every wording that is right for a write `ageMs` ago, given that the label may lag a little. */
function acceptableAgeTexts(ageMs: number): string[] {
  const texts = new Set<string>();
  for (let lag = -1000; lag <= LABEL_LAG_MS; lag += 500) texts.add(ageText(ageMs - lag));
  return [...texts];
}

/** "1 span", "2,254 spans". */
const spansLabel = (count: number) => `${exact(count)} ${count === 1 ? "span" : "spans"}`;

/** The span counts a shortened label such as "2.3k spans" can stand for. */
function shortCountRange(label: string): [number, number] {
  const match = /^(\d+(\.\d)?)([kM]?) spans?$/.exec(label);
  if (!match) throw new Error(`"${label}" is not a span count`);
  const scale = match[3] === "M" ? 1_000_000 : match[3] === "k" ? 1000 : 1;
  const value = Number(match[1]) * scale;
  // Half of the last digit shown, either way.
  const slack = scale === 1 ? 0 : (match[2] ? scale / 10 : scale) / 2;
  return [value - slack, value + slack];
}

/**
 * Every namespace row agrees with what GET /v1/namespaces reports: the exact
 * span count and the exact last write time in the tooltips, a shortened count
 * and an age that fit them in the row. Retried, because the list refreshes itself.
 */
async function expectSidebarMatchesApi(page: Page, request: APIRequestContext): Promise<NamespaceEntry[]> {
  let entries: NamespaceEntry[] = [];
  await expect(async () => {
    entries = await listNamespaces(request);
    const rows = await page.getByTestId("namespace-row").evaluateAll((items) =>
      items.map((item) => {
        const spans = item.querySelector('[data-testid="namespace-spans"]');
        const lastWrite = item.querySelector('[data-testid="namespace-last-write"]');
        return {
          name: `${item.getAttribute("data-tenant")}/${item.getAttribute("data-namespace")}`,
          spans: spans?.textContent ?? "",
          spansTitle: spans?.getAttribute("title") ?? "",
          lastWrite: lastWrite?.textContent ?? "",
          lastWriteTitle: lastWrite?.getAttribute("title") ?? "",
        };
      }),
    );
    const readAt = Date.now();
    expect(rows.map((row) => row.name)).toEqual(entries.map((entry) => `${entry.tenant_id}/${entry.namespace}`));
    for (const [index, entry] of entries.entries()) {
      const row = rows[index];
      if (!row) throw new Error("fewer rows than namespaces");
      expect(row.spansTitle, `${row.name}: exact span count`).toBe(spansLabel(entry.span_count));
      const [low, high] = shortCountRange(row.spans);
      expect(entry.span_count, `${row.name}: "${row.spans}" for ${entry.span_count} spans`).toBeGreaterThanOrEqual(low);
      expect(entry.span_count, `${row.name}: "${row.spans}" for ${entry.span_count} spans`).toBeLessThanOrEqual(high);
      expect(row.lastWriteTitle, `${row.name}: exact last write time`).toBe(`Last write ${stamp(entry.last_write_time)}`);
      const age = readAt - Date.parse(entry.last_write_time);
      expect(acceptableAgeTexts(age), `${row.name}: last written ${Math.round(age / 1000)} s ago`).toContain(row.lastWrite);
    }

    // Each tenant row sums its namespaces' spans and carries the latest of their write times.
    const tenantRows = await page.getByTestId("tenant-row").evaluateAll((items) =>
      items.map((item) => ({
        name: item.querySelector(".tenant-name")?.textContent ?? "",
        spans: item.querySelector('[data-testid="tenant-spans"]')?.textContent ?? "",
        spansTitle: item.querySelector('[data-testid="tenant-spans"]')?.getAttribute("title") ?? "",
        lastWrite: item.querySelector('[data-testid="tenant-last-write"]')?.textContent ?? "",
        lastWriteTitle: item.querySelector('[data-testid="tenant-last-write"]')?.getAttribute("title") ?? "",
      })),
    );
    const tenantNames = [...new Set(entries.map((entry) => entry.tenant_id))];
    expect(tenantRows.map((row) => row.name)).toEqual(tenantNames);
    for (const row of tenantRows) {
      const own = entries.filter((entry) => entry.tenant_id === row.name);
      const total = own.reduce((sum, entry) => sum + entry.span_count, 0);
      const latest = own.map((entry) => entry.last_write_time).sort((left, right) => Date.parse(left) - Date.parse(right)).pop() ?? "";
      expect(row.spansTitle, `tenant ${row.name}: exact span count`).toBe(`${spansLabel(total)} in ${own.length} ${own.length === 1 ? "namespace" : "namespaces"}`);
      const [low, high] = shortCountRange(row.spans);
      expect(total).toBeGreaterThanOrEqual(low);
      expect(total).toBeLessThanOrEqual(high);
      expect(row.lastWriteTitle, `tenant ${row.name}: latest write of its namespaces`).toBe(`Last write ${stamp(latest)}`);
      expect(acceptableAgeTexts(readAt - Date.parse(latest)), `tenant ${row.name}: last written`).toContain(row.lastWrite);
    }
  }).toPass({ timeout: 20_000 });
  return entries;
}

test.describe("sidebar", () => {
  test("the start page lists every tenant and namespace with its span count and last write time", async ({ page, request, state, snap }) => {
    await page.goto("/ui");
    await expect(page.getByTestId("home")).toBeVisible();
    await expect(page).toHaveTitle("TraceLake");

    const tenants = page.getByTestId("tenant-row");
    await expect(tenants).toHaveCount(2);
    await expect(tenants.nth(0)).toContainText("acme");
    await expect(tenants.nth(1)).toContainText("globex");

    // Every row against the API: exact counts and times, not just their shape.
    const entries = await expectSidebarMatchesApi(page, request);
    expect(entries.length).toBeGreaterThanOrEqual(4);
    // The corpora were posted long before this test: none of them reads "just now".
    const synthetic = entries.find((entry) => entry.tenant_id === "acme" && entry.namespace === "synthetic");
    expect(synthetic?.span_count).toBe(state.corpora.synthetic.spans);

    for (const corpus of [state.corpora.edge, state.corpora.small, state.corpora.synthetic, state.corpora.prod]) {
      const row = page.locator(`[data-testid="namespace-row"][data-tenant="${corpus.tenant}"][data-namespace="${corpus.namespace}"]`);
      await expect(row).toBeVisible();
      // The exact count is in the tooltip; the row shows it shortened (112k).
      await expect(row.getByTestId("namespace-spans")).toHaveAttribute("title", spansLabel(corpus.spans));
      await expect(row.getByTestId("namespace-last-write")).toHaveText(/ago|just now/);
      await expect(row.getByTestId("namespace-last-write")).toHaveAttribute("title", /^Last write \d{4}-\d{2}-\d{2} /);
    }
    await snap("sidebar/start-page");
  });

  test("with no namespaces at all, the sidebar says how they get there", async ({ page, snap }) => {
    // The test server always holds data, so the empty answer is played back.
    await page.route("**/v1/namespaces*", (route) => route.fulfill({ json: { namespaces: [] } }));
    await page.goto("/ui");
    const note = page.getByTestId("sidebar-empty");
    await expect(note).toContainText("No namespaces yet");
    await expect(note).toContainText("/v1/spans");
    await expect(page.getByTestId("tenant-row")).toHaveCount(0);
    await expect(page.getByTestId("namespace-row")).toHaveCount(0);
    await expect(page.getByTestId("sidebar-loading")).toHaveCount(0);
    await expect(page.getByTestId("home")).toBeVisible();
    await snap("sidebar/empty");
  });

  test("while the list is loading, the sidebar says so", async ({ page, snap }) => {
    const hold = await holdApi(page, { match: "**/v1/namespaces*" });
    await page.goto("/ui");
    await expect(page.getByTestId("sidebar-loading")).toHaveText("Loading namespaces…");
    await expect(page.getByTestId("home")).toBeVisible();
    await snap("sidebar/loading");
    hold.release();
    await expect(page.getByTestId("namespace-row").first()).toBeVisible();
    await expect(page.getByTestId("sidebar-loading")).toHaveCount(0);
  });

  test("clicking a namespace opens its traces and marks it in the sidebar", async ({ page, snap }) => {
    await page.goto("/ui");
    const row = page.locator('[data-testid="namespace-row"][data-tenant="globex"][data-namespace="prod"]');
    await row.click();
    await expect(page).toHaveURL(/\/ui\/t\/globex\/prod$/);
    await expect(page.getByTestId("namespace-title")).toHaveText("prod");
    await expect(row).toHaveClass(/active/);
    await expect(page.getByTestId("result-row").first()).toBeVisible();
    await expect(page).toHaveTitle("globex/prod · TraceLake");
    await snap("sidebar/namespace-selected");
  });

  test("the brand link goes back to the start page", async ({ page }) => {
    await page.goto(searchUrl("acme", "small"));
    await expect(page.getByTestId("search-page")).toBeVisible();
    await page.getByTestId("brand").click();
    await expect(page.getByTestId("home")).toBeVisible();
    await expect(page).toHaveURL(/\/ui\/?$/);
  });

  test("a new write shows up: the span count grows and the last write time is now", async ({ page, request }) => {
    // Its own namespace, so the counts the other tests rely on never change.
    const namespace = "e2e-writes";
    const spanId = `span-${Date.now()}`;
    const span = {
      tenant_id: "acme",
      namespace,
      trace_id: "write-test",
      span_id: spanId,
      parent_span_id: null,
      span_type: "tool",
      name: "write",
      start_time: "2026-11-01T00:00:00Z",
      end_time: "2026-11-01T00:00:01Z",
      status: "ok",
      input: null,
      output: null,
      tokens: null,
      cost_usd: null,
      model: null,
      provider: null,
      error: null,
    };
    const spanCount = async () => {
      const list = await (await request.get("/v1/namespaces?tenant_id=acme")).json();
      const entry = list.namespaces.find((item: { namespace: string }) => item.namespace === namespace);
      return (entry?.span_count as number | undefined) ?? 0;
    };
    const before = await spanCount();
    expect((await request.post("/v1/spans", { data: { spans: [span] } })).ok()).toBeTruthy();

    await page.goto("/ui");
    const row = page.locator(`[data-testid="namespace-row"][data-tenant="acme"][data-namespace="${namespace}"]`);
    await expect(row.getByTestId("namespace-spans")).toHaveAttribute("title", spansLabel(before + 1));
    await expect(row.getByTestId("namespace-last-write")).toHaveText(/just now|\d+ s ago/);
    // The tooltip carries the time of this write, as the API reports it, and it is only seconds old.
    const written = (await expectSidebarMatchesApi(page, request)).find((entry) => entry.namespace === namespace);
    expect(Date.now() - Date.parse(written?.last_write_time ?? "")).toBeLessThan(60_000);

    // A second write is picked up by the sidebar's refresh button.
    expect((await request.post("/v1/spans", { data: { spans: [{ ...span, span_id: `${spanId}-b` }] } })).ok()).toBeTruthy();
    await page.getByRole("button", { name: "Refresh the list" }).click();
    await expect(row.getByTestId("namespace-spans")).toHaveAttribute("title", spansLabel(before + 2));
  });
});
