// Records a short demo of the viewer as a video, driving a real browser
// against a running server that holds the demo data (the one started by
// ~/tracelake-setup/viewer-demo.sh, or DEMO_BASE).
//
//   PLAYWRIGHT_BROWSERS_PATH=$HOME/.cache/pw-browsers node scripts/record-demo.mjs
//
// Playwright writes video through its own copy of ffmpeg, which it cannot
// download on this machine; a link to the system ffmpeg stands in for it:
//   mkdir -p ~/.cache/pw-browsers/ffmpeg-1013 && ln -sf /usr/bin/ffmpeg ~/.cache/pw-browsers/ffmpeg-1013/ffmpeg-linux
// The recording lands in DEMO_DIR (default /tmp/demo-video) as .webm;
// ffmpeg -i <file>.webm -c:v libx264 -pix_fmt yuv420p demo.mp4 makes an mp4.
import { chromium } from "@playwright/test";
import fs from "node:fs";
const chrome = "/home/claude/.cache/puppeteer/chrome/linux-131.0.6778.204/chrome-linux64/chrome";
const BASE = process.env.DEMO_BASE ?? "http://127.0.0.1:8090";
const OUT_DIR = process.env.DEMO_DIR ?? "/tmp/demo-video";
fs.rmSync(OUT_DIR, { recursive: true, force: true });
fs.mkdirSync(OUT_DIR, { recursive: true });
const W = 1440, H = 900;

const browser = await chromium.launch({ executablePath: chrome, args: ["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage"] });
const context = await browser.newContext({ viewport: { width: W, height: H }, recordVideo: { dir: OUT_DIR, size: { width: W, height: H } }, timezoneId: "UTC" });
const page = await context.newPage();
page.on("pageerror", (e) => console.log("PAGEERROR", e.message));

// A visible cursor and a caption bar, drawn on top of the app for the recording only.
await page.addInitScript(() => {
  const ready = () => {
    if (document.getElementById("demo-cursor")) return;
    const style = document.createElement("style");
    style.textContent = `
      #demo-cursor { position: fixed; left: 0; top: 0; width: 22px; height: 22px; margin: -4px 0 0 -4px; border-radius: 50%; background: rgba(37, 99, 235, 0.35); border: 2px solid #2563eb; pointer-events: none; z-index: 99999; transition: transform 0.08s; }
      #demo-cursor.down { background: rgba(220, 38, 38, 0.55); border-color: #b91c1c; transform: scale(0.8); }
      #demo-caption { position: fixed; left: 50%; bottom: 28px; transform: translateX(-50%); max-width: 70%; padding: 10px 18px; border-radius: 10px; background: rgba(18, 32, 47, 0.92); color: #fff; font: 500 17px/1.4 system-ui, sans-serif; box-shadow: 0 8px 30px rgba(0,0,0,0.35); pointer-events: none; z-index: 99998; opacity: 0; transition: opacity 0.25s; }
      #demo-caption.show { opacity: 1; }
    `;
    document.head.appendChild(style);
    const cursor = document.createElement("div"); cursor.id = "demo-cursor"; document.body.appendChild(cursor);
    const caption = document.createElement("div"); caption.id = "demo-caption"; document.body.appendChild(caption);
    document.addEventListener("mousemove", (e) => { cursor.style.left = e.clientX + "px"; cursor.style.top = e.clientY + "px"; }, true);
    document.addEventListener("mousedown", () => cursor.classList.add("down"), true);
    document.addEventListener("mouseup", () => cursor.classList.remove("down"), true);
  };
  if (document.body) ready(); else document.addEventListener("DOMContentLoaded", ready);
});

let cursorAt = { x: 40, y: 40 };
const sleep = (ms) => page.waitForTimeout(ms);
async function say(text, ms = 2200) {
  await page.evaluate((t) => { const c = document.getElementById("demo-caption"); if (c) { c.textContent = t; c.classList.add("show"); } }, text);
  await sleep(ms);
}
async function hush() { await page.evaluate(() => document.getElementById("demo-caption")?.classList.remove("show")); }
async function moveTo(locator, { dx = 0, dy = 0, ms = 500 } = {}) {
  const box = await locator.boundingBox();
  if (!box) throw new Error("not on screen: " + locator);
  const x = box.x + Math.min(box.width / 2, 80) + dx, y = box.y + box.height / 2 + dy;
  const steps = Math.max(8, Math.round(Math.hypot(x - cursorAt.x, y - cursorAt.y) / 25));
  await page.mouse.move(x, y, { steps });
  cursorAt = { x, y };
  await sleep(ms);
  return { x, y };
}
async function click(locator, opts) { await moveTo(locator, { ms: 300, ...opts }); await page.mouse.down(); await sleep(90); await page.mouse.up(); await sleep(500); }
async function type(locator, text) { await click(locator); await page.keyboard.type(text, { delay: 70 }); }
async function dragHandle(locator, dx, dy) {
  const { x, y } = await moveTo(locator, { ms: 300 });
  await page.mouse.down(); await sleep(120);
  await page.mouse.move(x + dx, y + dy, { steps: 30 });
  cursorAt = { x: x + dx, y: y + dy };
  await sleep(200); await page.mouse.up(); await sleep(400);
}
const started = Date.now();

// 1. Start page and sidebar
await page.goto(BASE + "/ui");
await page.getByTestId("namespace-row").first().waitFor();
await page.mouse.move(40, 40);
await say("TraceLake viewer — tenants and their namespaces, each with a span count and last write time", 3200);
await click(page.locator('[data-testid="namespace-row"][data-namespace="agents"]'));
await page.getByTestId("result-row").first().waitFor();
await say("A namespace: its traces, newest first — 10,060 of them here; only the rows on screen are drawn", 2800);
await moveTo(page.getByTestId("results-scroll"), { dy: 120, ms: 200 });
for (let i = 0; i < 14; i += 1) { await page.mouse.wheel(0, 600); await sleep(110); }
await sleep(400);
for (let i = 0; i < 5; i += 1) { await page.mouse.wheel(0, -1800); await sleep(90); }
await sleep(500);

// 2. Filters
await say("Filters: status, model, time range and text", 1600);
await click(page.getByTestId("filter-status"));
await page.getByTestId("filter-status").selectOption("error");
await page.keyboard.press("Escape");
await say("Status: traces with a failed span", 2000);
await page.getByTestId("filter-model").locator('option[value="gpt-4o"]').waitFor({ state: "attached" });
await click(page.getByTestId("filter-model"));
await page.getByTestId("filter-model").selectOption("gpt-4o");
await page.keyboard.press("Escape");
await say("Model: a dropdown of the models that occur in this namespace", 2400);
await click(page.getByTestId("filter-from"));
await page.getByTestId("filter-from").fill("2026-11-01T12:00");
await page.keyboard.press("Tab");
await say("Time range: spans starting from 1 Nov 2026, noon", 2200);
await type(page.getByTestId("filter-text"), "rate limit");
await say('Text: every word must appear in a span — "rate" and "limit" here; punctuation is ignored', 3200);
await hush();
await sleep(600);

// 3. A trace
await say("Click a trace to open it", 1200);
await click(page.getByTestId("result-row").first());
await page.getByTestId("span-row").first().waitFor();
await say("The span tree: an icon per span type, colours per status", 2600);
await say("Spans fold and unfold, one at a time or all at once", 600);
const twisty = page.getByTestId("span-row").nth(1).getByTestId("twisty");
if (await twisty.count()) { await click(twisty); await sleep(700); await click(twisty); }
await click(page.getByTestId("collapse-all")); await sleep(700);
await click(page.getByTestId("expand-all")); await sleep(500);
const failed = page.locator('[data-testid="span-row"][data-status="error"]').first();
await click(failed);
await say("The detail panel: error, model, tokens, cost, tags, input and output of the selected span", 3000);
await click(page.getByTestId("tab-input")); await sleep(1200);
await click(page.getByTestId("tab-output")); await sleep(1200);
await click(page.getByTestId("tab-overview")); await sleep(400);
await click(page.getByTestId("view-waterfall"));
await say("The waterfall: every span on the trace's time axis", 2600);
await type(page.getByTestId("find-input"), "edit");
await say("Find in trace narrows the spans shown", 2200);
await page.getByTestId("find-input").fill("");
await sleep(400);

// 4. Panes
await say("The panes can be dragged: the span details …", 1400);
await dragHandle(page.getByTestId("splitter-detail"), -260, 0);
await say("… and the namespace list", 1200);
await dragHandle(page.getByTestId("splitter-sidebar"), -90, 0);
await sleep(800);
await dragHandle(page.getByTestId("splitter-detail"), 260, 0);
await dragHandle(page.getByTestId("splitter-sidebar"), 90, 0);

// 5. The URL
await say("Everything is in the address: filters, selected span, view, folding — a reload or a pasted link opens the same view", 3200);
await page.reload();
await page.getByTestId("span-detail").waitFor();
await sleep(1800);
await click(page.getByTestId("back-to-results"));
await page.getByTestId("result-row").first().waitFor();
await say("Back to the results, filters intact", 2400);
await say("Clear drops every filter", 300);
await click(page.getByTestId("filter-clear"));
await sleep(1200);
await say("TraceLake viewer — thanks for watching", 2400);
await hush();
await sleep(800);
console.log("recorded", Math.round((Date.now() - started) / 1000), "s");
const videoPath = await page.video().path();
await context.close();
await browser.close();
console.log("video", videoPath);
