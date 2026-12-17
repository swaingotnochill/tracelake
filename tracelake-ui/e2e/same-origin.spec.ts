// The viewer needs nothing from the internet: every file and every request
// comes from the server that serves it, so it works on a closed network.
import fs from "node:fs";
import path from "node:path";
import { expect, failApi, restoreApi, test } from "./fixtures";
import { expectedSearch } from "./harness/expected";
import { expectResultCount, resultCount, searchUrl } from "./ui-helpers";

/**
 * Addresses that are written in the built files but are never fetched. An
 * address that is not listed here fails the test, so a new one gets looked at.
 */
const NOT_FETCHED: Record<string, string> = {
  "http://www.w3.org/2000/svg": "the name of the SVG namespace: React passes it to createElementNS, and favicon.svg declares it",
  "http://www.w3.org/1998/Math/MathML": "the name of the MathML namespace, in React DOM",
  "http://www.w3.org/1999/xlink": "the name of the XLink namespace, in React DOM",
  "http://www.w3.org/XML/1998/namespace": "the name of the XML namespace, in React DOM",
  "https://react.dev/errors/": "the start of the link React prints in an error message; text, not a request",
  "http://localhost": "a stand-in origin the router uses to parse a path when the window has none; never requested",
};

function filesUnder(dir: string): string[] {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const file = path.join(dir, entry.name);
    return entry.isDirectory() ? filesUnder(file) : [file];
  });
}

test("a tour of the viewer requests nothing outside its own server", async ({ page, state, baseURL }) => {
  const origin = new URL(baseURL ?? "").origin;
  const requested: string[] = [];
  page.context().on("request", (request) => requested.push(request.url()));
  page.on("websocket", (socket) => requested.push(socket.url()));
  const corpus = state.corpora.small;

  // Start page and sidebar.
  await page.goto("/ui");
  await expect(page.getByTestId("home")).toBeVisible();
  await page.locator(`[data-testid="namespace-row"][data-tenant="${corpus.tenant}"][data-namespace="${corpus.namespace}"]`).click();

  // Search, with filters.
  await expectResultCount(page, corpus.traces);
  await page.getByTestId("add-filter").click();
  await page.getByTestId("add-filter-status").click();
  await page.getByTestId("filter-editor").getByLabel("error").check();
  await page.getByTestId("filter-apply").click();
  await expectResultCount(page, expectedSearch("small", { status: ["error"] }).total);
  // A custom filter and a sort: the schema and a sorted search are local requests too.
  await page.getByTestId("add-filter").click();
  await page.getByTestId("add-filter-where").click();
  await page.getByTestId("custom-op").selectOption("exists");
  await page.getByTestId("filter-apply").click();
  await page.getByTestId("sort-cost").click();
  await expect(page).toHaveURL(/sort=cost/);
  await resultCount(page);
  await page.getByTestId("filter-text").fill(corpus.textTerm.term);
  await expect(page).toHaveURL(/q=/);
  await expect(page.getByTestId("results")).toBeVisible();
  await page.getByTestId("filter-clear").click();
  await expectResultCount(page, corpus.traces);

  // A trace: tree, waterfall, every detail tab.
  await page.getByTestId("result-row").first().click();
  await expect(page.getByTestId("span-row").first()).toBeVisible();
  await page.getByTestId("view-waterfall").click();
  await expect(page.getByTestId("bar").first()).toBeVisible();
  await page.getByTestId("span-row").nth(1).click();
  for (const tab of ["input", "output", "attributes", "raw", "overview"]) {
    await page.getByTestId(`tab-${tab}`).click();
    await expect(page.getByTestId(`panel-${tab}`)).toBeVisible();
  }

  // An error panel, and the page for an address that does not exist.
  await failApi(page, { match: "**/v1/traces/search", status: 500 });
  await page.goto(searchUrl(corpus.tenant, corpus.namespace, { status: "timeout" }));
  await expect(page.getByTestId("error-panel")).toBeVisible();
  await restoreApi(page);
  await page.getByTestId("retry").click();
  await expectResultCount(page, corpus.tracesWithStatus.timeout ?? -1);
  await page.goto("/ui/no/such/page");
  await expect(page.getByTestId("not-found")).toBeVisible();

  // The tour really loaded the app and talked to the API...
  const paths = requested.filter((url) => url.startsWith(origin)).map((url) => new URL(url).pathname);
  expect(paths.some((pathname) => pathname.startsWith("/ui/assets/") && pathname.endsWith(".js"))).toBe(true);
  expect(paths.some((pathname) => pathname.startsWith("/ui/assets/") && pathname.endsWith(".css"))).toBe(true);
  for (const api of ["/v1/namespaces", "/v1/traces/search", `/v1/traces/${corpus.tenant}/${corpus.namespace}/`]) {
    expect(paths.some((pathname) => pathname.startsWith(api)), `a request to ${api}`).toBe(true);
  }
  // ...and nothing else: no fonts, scripts, styles, images or calls to another host.
  const outside = requested.filter((url) => !url.startsWith("data:") && !url.startsWith("blob:") && new URL(url).origin !== origin);
  expect(outside, "requests to other servers").toEqual([]);
  test.info().annotations.push({ type: "requests", description: `${requested.length} requests, all to ${origin}` });
});

test("the built files point at no outside address", async ({ state }) => {
  // Source maps are left out: only developer tools fetch them, and they hold
  // the libraries' own sources, comments and links included.
  const files = filesUnder(state.ui.distDir).filter((file) => !file.endsWith(".map"));
  expect(files.some((file) => file.endsWith("index.html"))).toBe(true);

  const unexplained: string[] = [];
  for (const file of files) {
    const text = fs.readFileSync(file, "utf8");
    for (const match of text.matchAll(/https?:\/\/[^\s"'`<>)\\]*/g)) {
      if (!(match[0] in NOT_FETCHED)) unexplained.push(`${path.relative(state.ui.distDir, file)}: ${match[0]}`);
    }
    // A protocol-relative address ("//host/file") would leave the server just the same.
    if (file.endsWith(".html") || file.endsWith(".css")) {
      for (const match of text.matchAll(/(?:src|href)=["']([^"']*)["']|url\(\s*["']?([^"')]*)/g)) {
        const target = match[1] ?? match[2] ?? "";
        const local = target.startsWith("/ui/") || target.startsWith("data:") || target.startsWith("#");
        if (!local) unexplained.push(`${path.relative(state.ui.distDir, file)}: loads ${target}`);
      }
      expect(text, `${file} has no @import`).not.toContain("@import");
    }
  }
  expect(unexplained, "addresses in the built files that are not known to be harmless").toEqual([]);
});
