// Records the one-minute demo of trace debugging and trace comparison.
// Needs a server (DEMO_BASE, default http://127.0.0.1:8091) whose namespace
// DEMO_TENANT / DEMO_NAMESPACE holds: twin groups from tracelake-gen (--twins),
// the debugging trace of e2e/harness/debug-corpus.ts under the id
// DEMO_DEBUG_TRACE, and a small trace DEMO_SCRATCH_TRACE that the demo deletes.
// scripts/debug-demo-data.mjs fills such a server. Set-up and environment as in
// search-demo-setup.mjs.
//
//   PLAYWRIGHT_BROWSERS_PATH=$HOME/.cache/pw-browsers DEMO_NAMESPACE=agents node scripts/record-debug-demo.mjs
import { openDemo } from "./search-demo-setup.mjs";
const { page, context, browser, say, hush, moveTo, click, type, settled, slide, sleep, started, url, DEBUG } = await openDemo("/tmp/debug-demo-video", { pace: 0.2 });
const DEBUG_TRACE = process.env.DEMO_DEBUG_TRACE ?? "nightly-export-run";
const SCRATCH_TRACE = process.env.DEMO_SCRATCH_TRACE ?? "scratch-run";
const slides = DEBUG ?? (() => { throw new Error("the slides file has no 'debug' slides"); })();
const row = (id) => page.locator('[data-testid="result-row"][data-trace-id="' + id + '"]');
const spanRow = (id) => page.locator('[data-testid="span-row"][data-span-id="' + id + '"]');
const key = async (k, ms = 650) => { await page.keyboard.press(k); await sleep(ms); };

await slide(slides[0]);

// A failed trace: summary, per-model errors, jumping around.
await page.goto(url());
await settled();
await page.mouse.move(40, 40);
await click(row(DEBUG_TRACE));
await page.getByTestId("span-row").first().waitFor();
await say("A failed run. On top: run time, cost, tokens, errors — and per model, which calls failed and why", 3400);
await page.mouse.move(700, 520);
await say("e jumps to the next error, j and k step through the spans", 300);
await key("e", 650); await key("e", 650); await key("j", 450); await key("k", 450);
await click(page.getByTestId("jump-longest"));
await say("Straight to the slowest span, or the most costly one", 1000);
await click(page.getByTestId("jump-costliest"));
await sleep(900);
await hush();

// Span details.
await click(spanRow("debug-agent"));
await click(page.getByTestId("tab-attributes"));
await type(page.getByTestId("attributes-filter"), "tier", 35);
await say("Every attribute in a table you can filter", 1700);
await hush();
await click(spanRow("deep-payload"));
await click(page.getByTestId("tab-input"));
await say("Input and output as a JSON tree that folds and unfolds", 700);
const closed = page.getByTestId("json-closed").first();
if (await closed.count()) await click(closed);
await sleep(800);
await click(spanRow("big-output"));
await click(page.getByTestId("tab-output"));
await say("A 1.2 MB output: only its first 64 KB are drawn, so the page stays quick", 2300);
await hush();
await moveTo(page.getByTestId("rows-scroll"), { dy: 100, ms: 100 });
await page.mouse.wheel(0, 600);
await sleep(300);
await say("Spans whose parent never arrived are listed under “Parent not received”", 2100);
await hush();

// Compare two runs.
await click(page.getByTestId("back-to-results"));
await settled();
const pair = await page.getByTestId("result-row").evaluateAll((rows) => {
  const ids = rows.map((r) => r.getAttribute("data-trace-id") ?? "");
  const ok = ids.find((id) => id.endsWith("-ok") && ids.includes(id.replace(/-ok$/, "-fail")));
  return ok ? [ok, ok.replace(/-ok$/, "-fail")] : null;
});
if (!pair) throw new Error("no twin pair among the rows on screen");
await say("Two runs of the same task, one failed. Tick both and compare", 600);
await click(page.getByLabel("Compare trace " + pair[0], { exact: true }));
await click(page.getByLabel("Compare trace " + pair[1], { exact: true }));
await sleep(500);
await click(page.getByTestId("compare-go").first());
await page.locator('[data-testid="compare-row"][data-first="true"]').waitFor();
await say("Spans are paired by their route. The first difference in time is marked and scrolled to; steps only one run has are shown as such", 4200);
await click(page.locator('[data-testid="compare-row"][data-first="true"]'));
await page.getByTestId("pair-detail").waitFor();
const outTab = page.getByTestId("pair-tab-output");
if (await outTab.count()) await click(outTab);
await say("For each pair: status, run time, cost, tokens, and a line-by-line difference of input and output", 3400);
await hush();

// Delete.
await page.goto(url("/trace/" + SCRATCH_TRACE));
await page.getByTestId("span-row").first().waitFor();
await click(page.getByTestId("delete-trace"));
await say("Deleting a trace needs a write token. Once removed, it is gone from search", 1500);
await click(page.getByTestId("delete-confirm"));
await settled();
await sleep(1300);
await hush();

await slide(slides[1]);
console.log("recorded", Math.round((Date.now() - started) / 1000), "s");
const videoPath = await page.video().path();
await context.close();
await browser.close();
console.log("video", videoPath);
