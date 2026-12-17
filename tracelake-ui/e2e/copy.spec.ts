// The Copy button of the detail panel, on https/localhost and on a plain-http address.
import { expect, test } from "./fixtures";
import { traceUrl } from "./ui-helpers";

test.describe("copying a span's input or output", () => {
  test("Copy puts the whole text on the clipboard and says so", async ({ page, context, state, snap }) => {
    await context.grantPermissions(["clipboard-read", "clipboard-write"]);
    const huge = state.corpora.edge.hugePayload;
    await page.goto(traceUrl("acme", "edge", huge.traceId, { span: huge.spanId, tab: "output" }));
    const button = page.getByTestId("panel-output").getByTestId("json-copy");
    await button.click();
    await expect(button).toContainText("Copied");
    await snap("trace/copied", { fullPage: false });
    const copied = await page.evaluate(() => navigator.clipboard.readText());
    // All of it, not just the part that is drawn.
    expect(copied.length).toBeGreaterThanOrEqual(huge.outputChars);
    await expect(button).toContainText("Copy", { timeout: 5_000 });
  });

  test("Copy also works where the browser has no clipboard API (plain http on another host)", async ({ page, context, state }) => {
    await context.grantPermissions(["clipboard-read", "clipboard-write"]);
    // What a browser looks like on http://some-host:8080: no navigator.clipboard, not a secure context.
    await page.addInitScript(() => {
      Object.defineProperty(Navigator.prototype, "clipboard", { get: () => undefined, configurable: true });
      Object.defineProperty(window, "isSecureContext", { get: () => false, configurable: true });
    });
    const unicode = state.corpora.edge.unicode;
    await page.goto(traceUrl("acme", "edge", unicode.traceId));
    await page.getByTestId("span-row").first().click();
    await page.getByTestId("tab-input").click();
    const panel = page.getByTestId("panel-input");
    const expected = await panel.locator("pre").innerText();
    expect(await page.evaluate(() => navigator.clipboard === undefined)).toBe(true);

    await panel.getByTestId("json-copy").focus();
    await page.keyboard.press("Enter");
    await expect(panel.getByTestId("json-copy")).toContainText("Copied");
    // The keyboard focus is still on the button, not lost to the page.
    await expect(panel.getByTestId("json-copy")).toBeFocused();
    // Paste it somewhere to see what was copied.
    const box = page.getByTestId("find-input");
    await box.focus();
    await page.keyboard.press("Control+V");
    // A one-line box turns each line break into a space; compare without regard to spacing.
    const squeeze = (text: string) => text.replace(/\s+/g, " ").trim();
    await expect.poll(async () => squeeze(await box.inputValue())).toBe(squeeze(expected));
    expect(squeeze(expected)).toContain("Schöne Grüße aus Köln");
  });

  test("when copying is impossible the button says so instead of doing nothing", async ({ page, state, snap }) => {
    await page.addInitScript(() => {
      Object.defineProperty(Navigator.prototype, "clipboard", { get: () => undefined, configurable: true });
      document.execCommand = () => false;
    });
    const unicode = state.corpora.edge.unicode;
    await page.goto(traceUrl("acme", "edge", unicode.traceId));
    await page.getByTestId("span-row").first().click();
    await page.getByTestId("tab-input").click();
    const button = page.getByTestId("panel-input").getByTestId("json-copy");
    await button.click();
    await expect(button).toContainText("Could not copy");
    await snap("trace/could-not-copy", { fullPage: false });
  });
});
