// Drives a visible Chrome through an agent trace for the OTLP demo video.
// The screen itself is recorded by examples/otlp-agent/record-demo.sh (ffmpeg
// on a virtual X display); this script only opens the page, moves a visible
// cursor and shows captions.
//
//   DISPLAY=:7 DEMO_LINK=http://127.0.0.1:<port>/ui/t/<tenant>/<ns>/trace/<id> node scripts/record-otlp-demo.mjs
import { chromium } from "@playwright/test";
import fs from "node:fs";

const LINK = process.env.DEMO_LINK;
if (!LINK) throw new Error("DEMO_LINK is not set");
const chromeDir = ["/home/claude/.cache/puppeteer/chrome", (process.env.HOME ?? "") + "/.cache/puppeteer/chrome"].find((dir) => fs.existsSync(dir));
const chrome = process.env.CHROME_PATH ?? (chromeDir ? chromeDir + "/" + fs.readdirSync(chromeDir).sort().pop() + "/chrome-linux64/chrome" : undefined);
const W = Number(process.env.DEMO_WIDTH ?? 1440), H = Number(process.env.DEMO_HEIGHT ?? 900);

const browser = await chromium.launch({ headless: false, executablePath: chrome, args: ["--no-sandbox", "--disable-gpu", "--window-position=0,0", "--window-size=" + W + "," + H, "--hide-crash-restore-bubble", "--no-first-run"] });
// The page takes the window's size (the browser's own bars included), so the captions stay on screen.
const context = await browser.newContext({ viewport: null, timezoneId: "UTC" });
const page = await context.newPage();
await page.addInitScript(() => {
  const ready = () => {
    if (document.getElementById("demo-cursor")) return;
    const style = document.createElement("style");
    style.textContent = "#demo-cursor{position:fixed;left:0;top:0;width:22px;height:22px;margin:-4px 0 0 -4px;border-radius:50%;background:rgba(37,99,235,.35);border:2px solid #2563eb;pointer-events:none;z-index:99999}#demo-cursor.down{background:rgba(220,38,38,.55);border-color:#b91c1c}#demo-caption{position:fixed;left:50%;bottom:26px;transform:translateX(-50%);max-width:76%;padding:11px 20px;border-radius:10px;background:rgba(18,32,47,.94);color:#fff;font:500 18px/1.4 system-ui,sans-serif;box-shadow:0 8px 30px rgba(0,0,0,.35);pointer-events:none;z-index:99998;opacity:0;transition:opacity .25s;text-align:center}#demo-caption.show{opacity:1}";
    document.head.appendChild(style);
    for (const id of ["demo-cursor", "demo-caption"]) { const el = document.createElement("div"); el.id = id; document.body.appendChild(el); }
    const cursor = document.getElementById("demo-cursor");
    document.addEventListener("mousemove", (e) => { cursor.style.left = e.clientX + "px"; cursor.style.top = e.clientY + "px"; }, true);
    document.addEventListener("mousedown", () => cursor.classList.add("down"), true);
    document.addEventListener("mouseup", () => cursor.classList.remove("down"), true);
  };
  if (document.body) ready(); else document.addEventListener("DOMContentLoaded", ready);
});
let at = { x: 40, y: 40 };
const sleep = (ms) => page.waitForTimeout(ms);
const say = async (text, ms) => { await page.evaluate((t) => { const c = document.getElementById("demo-caption"); if (c) { c.textContent = t; c.classList.add("show"); } }, text); await sleep(ms); };
const hush = () => page.evaluate(() => document.getElementById("demo-caption")?.classList.remove("show"));
async function moveTo(locator, ms = 150) {
  await locator.scrollIntoViewIfNeeded().catch(() => {});
  const box = await locator.boundingBox();
  if (!box) throw new Error("not on screen: " + locator);
  const x = box.x + Math.min(box.width / 2, 80), y = box.y + box.height / 2;
  await page.mouse.move(x, y, { steps: Math.max(6, Math.round(Math.hypot(x - at.x, y - at.y) / 40)) });
  at = { x, y };
  await sleep(ms);
}
async function click(locator) { await moveTo(locator); await page.mouse.down(); await sleep(80); await page.mouse.up(); await sleep(250); }
const spanNamed = (text) => page.locator('[data-testid="span-row"]').filter({ hasText: text }).first();

await page.goto(LINK);
await page.getByTestId("span-row").first().waitFor();
await page.mouse.move(40, 40);
await say("The agent's run as TraceLake stored it from OTLP: span types, models, tokens and cost come from the GenAI attributes", 4200);
await click(spanNamed("chat"));
await say("A chat call: model, provider, tokens and cost — mapped from gen_ai.* and tracelake.* attributes", 3200);
await click(page.getByTestId("tab-input"));
await say("gen_ai.input.messages became the span's input", 2400);
await click(page.getByTestId("tab-attributes"));
await page.getByTestId("attributes-filter").click();
await page.keyboard.type("resource", { delay: 40 });
await say("Everything else is kept as attributes; the resource under resource.*", 3000);
await hush();
await click(page.getByTestId("view-waterfall"));
await say("The waterfall, with the critical path marked", 2400);
const next = page.getByTestId("next-error");
if (await next.isEnabled().catch(() => false)) {
  await click(next);
  await say("The next error: OTLP status ERROR, with its message from the status or from a recorded exception", 3200);
}
await hush();
await click(page.getByTestId("back-to-results"));
await page.getByTestId("result-row").first().waitFor();
await say("All the agent's runs in this namespace — exported over OTLP/HTTP and checked by examples/otlp-agent/verify.py", 3800);
await hush();
await sleep(600);
await browser.close();
