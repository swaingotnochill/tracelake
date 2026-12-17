// Records the one-minute version of the search demo: the same walk as
// record-search-demo.mjs, cut down to the key points. Same environment
// variables; see search-demo-setup.mjs. No DEMO_INGEST_DIR is needed.
//
//   PLAYWRIGHT_BROWSERS_PATH=$HOME/.cache/pw-browsers DEMO_BASE=http://127.0.0.1:8091 node scripts/record-search-demo-short.mjs
import { openDemo } from "./search-demo-setup.mjs";
const { page, context, browser, say, hush, moveTo, click, type, settled, addFilter, apply, pick, wheel, slide, sleep, started, seen, BASE, NAMESPACE, FACTS, SHORT } = await openDemo("/tmp/search-demo-short-video", { pace: 0.3 });
const short = SHORT ?? (() => { throw new Error("the slides file has no 'short' slides"); })();

await slide(short[0]);

// The namespace and its first page.
await page.goto(BASE + "/ui");
await page.getByTestId("namespace-row").first().waitFor();
await page.mouse.move(40, 40);
await click(page.locator('[data-testid="namespace-row"][data-namespace="' + NAMESPACE + '"]'));
await settled();
await say("100,000 traces, one row each: root span, duration, cost, tokens, errors, models, previews — from per-segment summaries, never a payload decode. The badge shows each search's real time", 4200);

// Scroll.
await moveTo(page.getByTestId("results-scroll"), { dy: 160, ms: 150 });
await say("Pages arrive by cursor as you scroll; only the rows on screen exist in the page", 400);
await wheel(12, 900, 60);
await sleep(900);
await wheel(3, -9000, 60);
await sleep(300);

// Sort by errors.
await hush();
await click(page.getByTestId("sort-errors")); await settled();
await say("Sort by any column — new: by the number of failed spans", 2800);

// Chips from the schema.
await hush();
let editor = await addFilter("status");
await click(editor.getByLabel("error", { exact: true }));
await apply();
editor = await addFilter("model");
await click(editor.getByLabel(FACTS.model, { exact: true }));
await apply();
await say("Filters are chips; models, types and tags come from the namespace's schema", 3200);

// Pruning.
editor = await addFilter("date");
await editor.getByTestId("filter-from").fill(FACTS.from);
await editor.getByTestId("filter-to").fill(FACTS.to);
await apply();
await say("A date range: segments that cannot match are skipped — see the badge", 3200);
await hush();
await click(page.getByTestId("filter-clear")); await settled();

// Text.
await type(page.getByTestId("filter-text"), FACTS.text1, 40);
await settled();
await say("Free text with AND, OR, brackets and quotes; matches highlighted", 3200);
await hush();
await click(page.getByTestId("filter-clear")); await settled();

// Custom filter on a whole-trace value.
editor = await addFilter("where");
await pick(editor.getByTestId("custom-scope"), "trace");
await pick(editor.getByTestId("custom-path"), "trace.duration_ms");
await pick(editor.getByTestId("custom-op"), "gt");
await type(editor.getByTestId("custom-value"), "30000", 40);
await apply();
await say("Custom filters on any attribute path, or on whole-trace values — and everything lives in the address", 3200);
await hush();
await sleep(400);

await slide(short[1]);
console.log("recorded", Math.round((Date.now() - started) / 1000), "s");
console.log("searches seen", JSON.stringify(seen));
const videoPath = await page.video().path();
await context.close();
await browser.close();
console.log("video", videoPath);
