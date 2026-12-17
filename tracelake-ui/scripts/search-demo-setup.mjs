// Shared set-up of the search demo recordings (record-search-demo.mjs and
// record-search-demo-short.mjs): the browser with video recording, the cursor,
// caption and request badge drawn over the app, and the helpers that drive it.
// Settings come from the environment: DEMO_BASE (default http://127.0.0.1:8091),
// DEMO_TENANT / DEMO_NAMESPACE (acme / search-check, the corpus that
// tracelake-gen/scripts/search-check.py loads), DEMO_DIR for the .webm,
// DEMO_SLIDES for the slides file, DEMO_INGEST_DIR (optional) for batch files
// to post during the recording.
import { chromium } from "@playwright/test";
import fs from "node:fs";

export async function openDemo(defaultOutDir, { pace = 1 } = {}) {
  // pace scales the small waits between actions (1 = the long demo, smaller = brisker).
  const paced = (ms) => Math.round(ms * pace);
  const chrome = "/home/claude/.cache/puppeteer/chrome/linux-131.0.6778.204/chrome-linux64/chrome";
  const BASE = process.env.DEMO_BASE ?? "http://127.0.0.1:8091";
  const TENANT = process.env.DEMO_TENANT ?? "acme";
  const NAMESPACE = process.env.DEMO_NAMESPACE ?? "search-check";
  const OUT_DIR = process.env.DEMO_DIR ?? defaultOutDir;
  // Optional: a folder of tracelake-gen batch files (for this namespace, newer than its data) to post while the list is scrolled.
  const INGEST_DIR = process.env.DEMO_INGEST_DIR;
  // Slides and the values typed into the filters (they depend on the data) come from a file beside this one.
  const { slides: SLIDES, short: SHORT, debug: DEBUG, facts: FACTS } = JSON.parse(fs.readFileSync(new URL(process.env.DEMO_SLIDES ?? "./search-demo-slides.json", import.meta.url), "utf8"));
  fs.rmSync(OUT_DIR, { recursive: true, force: true });
  fs.mkdirSync(OUT_DIR, { recursive: true });
  const W = 1440, H = 900;

  const browser = await chromium.launch({ executablePath: chrome, args: ["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage"] });
  const context = await browser.newContext({ viewport: { width: W, height: H }, recordVideo: { dir: OUT_DIR, size: { width: W, height: H } }, timezoneId: "UTC" });
  const page = await context.newPage();
  page.on("pageerror", (e) => console.log("PAGEERROR", e.message));

  // A visible cursor, a caption bar and the request badge, drawn on top of the app for the recording only.
  await page.addInitScript(() => {
    const ready = () => {
      if (document.getElementById("demo-cursor")) return;
      const style = document.createElement("style");
      style.textContent = `
        #demo-cursor { position: fixed; left: 0; top: 0; width: 22px; height: 22px; margin: -4px 0 0 -4px; border-radius: 50%; background: rgba(37, 99, 235, 0.35); border: 2px solid #2563eb; pointer-events: none; z-index: 99999; transition: transform 0.08s; }
        #demo-cursor.down { background: rgba(220, 38, 38, 0.55); border-color: #b91c1c; transform: scale(0.8); }
        #demo-caption { position: fixed; left: 50%; bottom: 26px; transform: translateX(-50%); max-width: 76%; padding: 11px 20px; border-radius: 10px; background: rgba(18, 32, 47, 0.94); color: #fff; font: 500 18px/1.4 system-ui, sans-serif; box-shadow: 0 8px 30px rgba(0,0,0,0.35); pointer-events: none; z-index: 99998; opacity: 0; transition: opacity 0.25s; text-align: center; }
        #demo-caption.show { opacity: 1; }
        #demo-badge { position: fixed; right: 150px; top: 6px; padding: 5px 12px; border-radius: 8px; background: #0f766e; color: #fff; font: 600 13px/1.35 ui-monospace, monospace; pointer-events: none; z-index: 99997; opacity: 0; transition: opacity 0.2s, background 0.4s; white-space: nowrap; }
        #demo-badge.show { opacity: 1; }
        #demo-badge.flash { background: #f59e0b; }
      `;
      document.head.appendChild(style);
      for (const id of ["demo-cursor", "demo-caption", "demo-badge"]) { const el = document.createElement("div"); el.id = id; document.body.appendChild(el); }
      const cursor = document.getElementById("demo-cursor");
      document.addEventListener("mousemove", (e) => { cursor.style.left = e.clientX + "px"; cursor.style.top = e.clientY + "px"; }, true);
      document.addEventListener("mousedown", () => cursor.classList.add("down"), true);
      document.addEventListener("mouseup", () => cursor.classList.remove("down"), true);
    };
    if (document.body) ready(); else document.addEventListener("DOMContentLoaded", ready);
  });

  // The badge: timing and segment counts of the page's own search requests.
  const seen = [];
  let lastBadge = "";
  page.on("requestfinished", async (request) => {
    if (!request.url().endsWith("/v1/traces/search")) return;
    try {
      const response = await request.response();
      const body = await response.json();
      const timing = request.timing();
      const ms = Math.max(1, Math.round(timing.responseEnd));
      const sent = JSON.parse(request.postData() ?? "{}");
      const entry = { ms, total: body.total, capped: body.total_capped, segments: body.segments_total, pruned: body.segments_pruned, hot: body.hot_traces, cursor: Boolean(sent.cursor), rows: body.traces?.length ?? 0 };
      seen.push(entry);
      const total = entry.capped ? "10,000+" : Number(entry.total).toLocaleString("en-US");
      lastBadge = (entry.cursor ? "next page: " : "search: ") + ms + " ms · " + total + " traces · segments " + (entry.segments - entry.pruned) + " read, " + entry.pruned + " skipped of " + entry.segments + " · " + Number(entry.hot).toLocaleString("en-US") + " hot traces";
      await page.evaluate((text) => { const b = document.getElementById("demo-badge"); if (!b) return; b.textContent = text; b.classList.add("show", "flash"); setTimeout(() => b.classList.remove("flash"), 500); }, lastBadge).catch(() => {});
    } catch { /* the page moved on */ }
  });

  let cursorAt = { x: 40, y: 40 };
  const sleep = (ms) => page.waitForTimeout(ms);
  async function say(text, ms = 2400) {
    await page.evaluate((t) => { const c = document.getElementById("demo-caption"); if (c) { c.textContent = t; c.classList.add("show"); } }, text);
    await sleep(ms);
  }
  async function hush() { await page.evaluate(() => document.getElementById("demo-caption")?.classList.remove("show")); }
  async function moveTo(locator, { dx = 0, dy = 0, ms = paced(450) } = {}) {
    await locator.scrollIntoViewIfNeeded().catch(() => {});
    const box = await locator.boundingBox();
    if (!box) throw new Error("not on screen: " + locator);
    const x = box.x + Math.min(box.width / 2, 80) + dx, y = box.y + box.height / 2 + dy;
    const steps = Math.max(4, Math.round(Math.hypot(x - cursorAt.x, y - cursorAt.y) / (25 / Math.min(1, pace * 2))));
    await page.mouse.move(x, y, { steps });
    cursorAt = { x, y };
    await sleep(ms);
    return { x, y };
  }
  async function click(locator, opts) { await moveTo(locator, { ms: paced(280), ...opts }); await page.mouse.down(); await sleep(90); await page.mouse.up(); await sleep(paced(450)); }
  async function type(locator, text, delay = 55) { await click(locator); await page.keyboard.type(text, { delay }); }
  /** Waits until the list shows a finished search. */
  async function settled() {
    await page.getByTestId("results").waitFor();
    await page.waitForFunction(() => document.querySelector('[data-testid="results"]')?.getAttribute("data-stale") === "false" && !document.querySelector('[data-testid="results-updating"]'), null, { timeout: 60000 });
    await sleep(paced(350));
  }
  async function addFilter(kind) {
    await click(page.getByTestId("add-filter"));
    await sleep(paced(500));
    await click(page.getByTestId("add-filter-" + kind));
    await page.getByTestId("filter-editor").waitFor();
    await sleep(paced(400));
    return page.getByTestId("filter-editor");
  }
  async function apply() { await click(page.getByTestId("filter-apply")); await settled(); }
  async function pick(select, value) { await moveTo(select, { ms: paced(250) }); await select.selectOption(value); await sleep(paced(650)); }
  async function wheel(times, dy, gap = 90) { for (let i = 0; i < times; i += 1) { await page.mouse.wheel(0, dy); await sleep(gap); } }
  async function slide(index, ms) {
    const s = typeof index === "object" ? index : SLIDES[index];
    await page.goto("about:blank");
    await page.setContent(`<html><body style="margin:0;background:#0f1c2b;color:#e8eef5;font:400 22px/1.5 system-ui,sans-serif;display:flex;align-items:center;justify-content:center;height:100vh">
      <div style="width:1120px"><div style="color:#5eead4;font:600 15px system-ui;letter-spacing:.12em;text-transform:uppercase;margin-bottom:10px">${s.kicker ?? ""}</div>
      <h1 style="font:700 44px/1.15 system-ui;margin:0 0 26px">${s.title}</h1>
      ${s.lines ? '<ul style="margin:0;padding-left:26px">' + s.lines.map((l) => '<li style="margin:9px 0">' + l + "</li>").join("") + "</ul>" : ""}
      ${s.table ? '<table style="border-collapse:collapse;width:100%;font-size:22px">' + s.table.map((row, i) => "<tr>" + row.map((cell, j) => '<td style="padding:10px 14px;border-bottom:1px solid #29405a;' + (j > 0 ? "white-space:nowrap;" : "") + (i === 0 ? "color:#9fb3c8;font-size:16px;text-transform:uppercase;letter-spacing:.06em;" : "") + (j === row.length - 1 && i > 0 ? "color:#5eead4;font-weight:700;" : "") + '">' + cell + "</td>").join("") + "</tr>").join("") + "</table>" : ""}
      ${s.foot ? '<p style="color:#9fb3c8;font-size:17px;margin-top:24px">' + s.foot + "</p>" : ""}</div></body></html>`);
    await page.mouse.move(1400, 880);
    await sleep(ms ?? s.ms ?? 6000);
  }
  const started = Date.now();
  const url = (params = "") => BASE + "/ui/t/" + TENANT + "/" + NAMESPACE + params;
  return { page, context, browser, fs, say, hush, moveTo, click, type, settled, addFilter, apply, pick, wheel, slide, sleep, started, url, seen, BASE, TENANT, NAMESPACE, INGEST_DIR, FACTS, SLIDES, SHORT, DEBUG };
}
