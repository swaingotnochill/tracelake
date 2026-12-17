// Records a demo of the redesigned Search page as a video, driving a real
// browser against a running server. Made for the 100,000-trace corpus that
// tracelake-gen/scripts/search-check.py loads (tenant acme, namespace
// search-check), but DEMO_TENANT / DEMO_NAMESPACE point it at any namespace
// written by tracelake-gen.
//
//   PLAYWRIGHT_BROWSERS_PATH=$HOME/.cache/pw-browsers DEMO_BASE=http://127.0.0.1:8091 node scripts/record-search-demo.mjs
//
// The badge in the top right corner is drawn by this script, not by the
// viewer: it shows, for the search request the page sent last, the time the
// browser measured for it and the segment counts from the server's answer.
// See record-demo.mjs for the ffmpeg link Playwright needs on this machine.
// The recording lands in DEMO_DIR (default /tmp/search-demo-video) as .webm.
import { openDemo } from "./search-demo-setup.mjs";
const { page, context, browser, fs, say, hush, moveTo, click, type, settled, addFilter, apply, pick, wheel, slide, sleep, started, url, seen, BASE, NAMESPACE, INGEST_DIR, FACTS, SLIDES } = await openDemo("/tmp/search-demo-video");

// 0. Title
await slide(0);

// 1. The namespace
await page.goto(BASE + "/ui");
await page.getByTestId("namespace-row").first().waitFor();
await page.mouse.move(40, 40);
await say("The TraceLake viewer. This namespace holds " + FACTS.corpus, 3400);
await click(page.locator('[data-testid="namespace-row"][data-namespace="' + NAMESPACE + '"]'));
await settled();
await say("The first page of 100,000 traces. The green badge (added for this video) shows what the server reported for each search", 4200);
await say("One row per trace: root span, duration, cost, tokens, span and error counts, models, score, and 512-byte previews", 3800);
await say("All of it comes from per-segment trace summaries. A search never decodes a span payload", 3400);

// 2. Infinite scroll
await moveTo(page.getByTestId("results-scroll"), { dy: 160, ms: 200 });
await say("Scrolling loads the next pages by cursor. Only the rows on screen are in the page", 800);
// Meanwhile, outside the browser: new traces are written to this namespace.
const ingest = INGEST_DIR ? (async () => {
  let spans = 0;
  for (const name of fs.readdirSync(INGEST_DIR).filter((file) => /^batch-\d+\.json$/.test(file)).sort()) {
    const answer = await fetch(BASE + "/v1/spans", { method: "POST", headers: { "content-type": "application/json" }, body: fs.readFileSync(INGEST_DIR + "/" + name) });
    if (!answer.ok) throw new Error("ingest " + name + ": " + answer.status);
    spans += (await answer.json()).written;
  }
  return { spans };
})() : null;
await wheel(70, 900, 70);
await sleep(500);
const rowsInDom = await page.getByTestId("result-row").count();
const loadedText = (await page.getByTestId("results-loaded").innerText().catch(() => "")).replace(/^[^0-9]+/, "");
await say("Thousands of rows scrolled (" + loadedText.replace(/,? more as you scroll/, "") + "); only " + rowsInDom + " rows exist in the page", 3400);
if (ingest) {
  const done = await ingest;
  console.log("ingested while scrolling", JSON.stringify(done));
  await say("While we scrolled, " + done.spans.toLocaleString("en-US") + " new spans were written to this namespace. The cursor neither repeated nor skipped a trace", 4600);
  await wheel(8, -9000, 80);
  await sleep(700);
  await page.getByTestId("newer-writes").waitFor({ timeout: 15000 }).catch(() => console.log("no newer-writes note"));
  await say("The list stays as loaded and notes that the namespace has been written to. Refresh shows the new traces", 3600);
  await click(page.getByTestId("results-refresh")); await settled();
  await say("Refreshed: the new traces are on top. They are still in the hot store (see the badge) and are searched at the same speed", 4200);
} else {
  await wheel(8, -9000, 80);
  await sleep(500);
}

// 3. Sorting
await say("Click a column to sort by it, click again to flip the order", 1600);
await click(page.getByTestId("sort-duration")); await settled();
await say("Longest traces first", 1700);
await click(page.getByTestId("sort-cost")); await settled();
await say("Most expensive first", 1700);
await click(page.getByTestId("sort-errors")); await settled();
await say("New: sort by number of errors — the traces with the most failed spans first", 3000);
await click(page.getByTestId("sort-errors")); await settled();
await say("…or the fewest", 1500);
await click(page.getByTestId("sort-score")); await settled();
await say("By score — traces without a value always come last", 2200);
await click(page.getByTestId("sort-date")); await settled();
await hush();

// 4. Filter chips
await say("Filters are added from one menu and shown as chips", 1200);
let editor = await addFilter("status");
await click(editor.getByLabel("error", { exact: true }));
await apply();
await say("Status: traces with a failed span", 2000);
editor = await addFilter("model");
await say("Models, span types and tags are listed from the namespace's schema", 2200);
await click(editor.getByLabel(FACTS.model, { exact: true }));
await apply();
editor = await addFilter("tag");
await click(editor.getByLabel(FACTS.tag, { exact: true }));
await apply();
await say("Three filters, AND-ed. Each chip can be changed or removed", 2400);
await click(page.locator('[data-chip="tag"] [data-testid="chip-remove"]')); await settled();
await sleep(700);

// 5. Pruning by date
editor = await addFilter("date");
await moveTo(editor.getByTestId("filter-from"), { ms: 200 });
await editor.getByTestId("filter-from").fill(FACTS.from);
await sleep(500);
await editor.getByTestId("filter-to").fill(FACTS.to);
await sleep(600);
await apply();
await say("A date range. Watch the badge: segments whose time range cannot match are skipped without being opened", 4600);
await hush();
await click(page.getByTestId("filter-clear")); await settled();
editor = await addFilter("model");
await click(editor.getByLabel(FACTS.rareModel, { exact: true }));
await apply();
await say("The same works for models, statuses, span types and tags: each segment's manifest entry lists what it contains. A rare model leaves almost nothing to read", 5000);
await hush();
await click(page.getByTestId("filter-clear")); await settled();

// 6. Text
await type(page.getByTestId("filter-text"), FACTS.text1);
await settled(); await sleep(600);
await say("Free text with AND, OR and brackets. Matches are highlighted in the name and the previews", 3800);
await hush();
await page.getByTestId("filter-text").fill("");
await type(page.getByTestId("filter-text"), FACTS.text2);
await settled(); await sleep(600);
await say("Quoted phrases and exclusions work too. Text runs on a Tantivy index per segment, plus one kept in memory for the hot spans", 4400);
await hush();
await click(page.getByTestId("filter-clear")); await settled();

// 7. Custom filter
editor = await addFilter("where");
await say("Custom filter: any attribute path the schema knows, with the operators that fit its type", 2600);
await pick(editor.getByTestId("custom-path"), FACTS.path);
await pick(editor.getByTestId("custom-op"), "eq");
await type(editor.getByTestId("custom-value"), FACTS.pathValue);
await sleep(500);
await apply();
await say("It can hold on any span, on all spans, or on the root span", 2400);
editor = await addFilter("where");
await pick(editor.getByTestId("custom-scope"), "trace");
await pick(editor.getByTestId("custom-path"), "trace.duration_ms");
await pick(editor.getByTestId("custom-op"), "gt");
await type(editor.getByTestId("custom-value"), "30000");
await sleep(500);
await apply();
await say("…or on values of the whole trace, like its duration. Here: slower than 30 seconds", 3200);

// 8. The address
await say("The whole view is in the address, so a reload or a pasted link shows the same thing", 1200);
await page.reload();
await settled();
await sleep(1500);
await say("Reloaded: same filters, same results", 1800);

// 9. No results
editor = await addFilter("tcost");
await type(editor.getByTestId("filter-min"), "999999");
await apply();
await say("When nothing matches, the page says which filters are in the way", 3000);
await click(page.getByTestId("empty-clear")); await settled();
await sleep(600);

// 10. A trace and back
await click(page.getByTestId("sort-errors")); await settled();
await say("Sorted by errors again. Click a trace to open it", 1600);
await click(page.getByTestId("result-row").first());
await page.getByTestId("span-row").first().waitFor();
await sleep(600);
const failed = page.locator('[data-testid="span-row"][data-status="error"]').first();
if (await failed.count()) await click(failed);
await say("The trace view: span tree, and the full input and output of the selected span", 3000);
await click(page.getByTestId("back-to-results"));
await settled();
await say("Back to the results, sort and position intact", 2000);
await hush();
await sleep(500);

// 11. Under the hood
for (let i = 1; i < SLIDES.length; i += 1) await slide(i);
console.log("recorded", Math.round((Date.now() - started) / 1000), "s");
console.log("searches seen", JSON.stringify(seen));
const videoPath = await page.video().path();
await context.close();
await browser.close();
console.log("video", videoPath);
