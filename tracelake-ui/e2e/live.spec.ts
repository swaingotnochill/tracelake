// Data that changes while a page is open.
import { expect, test } from "./fixtures";
import { traceUrl } from "./ui-helpers";

test.describe("a trace that is still being written", () => {
  test("Refresh on the trace page loads the spans written since it was opened", async ({ page, request }) => {
    // Its own namespace, so the counts the other tests rely on never change.
    const namespace = "e2e-live";
    const traceId = `growing-${Date.now()}`;
    const started = Date.now();
    const span = (id: string, parent: string | null, offsetMs: number) => ({
      tenant_id: "acme",
      namespace,
      trace_id: traceId,
      span_id: id,
      parent_span_id: parent,
      span_type: parent === null ? "agent" : "tool",
      name: id,
      start_time: new Date(started + offsetMs).toISOString(),
      end_time: parent === null ? null : new Date(started + offsetMs + 50).toISOString(),
      status: "ok",
      input: null,
      output: null,
      tokens: null,
      cost_usd: null,
      model: null,
      provider: null,
      error: null,
    });
    expect((await request.post("/v1/spans", { data: { spans: [span("root", null, 0)] } })).ok()).toBeTruthy();
    await page.goto(traceUrl("acme", namespace, traceId, { span: "root" }));
    await expect(page.getByTestId("span-row")).toHaveCount(1);
    await expect(page.getByTestId("stat-spans")).toHaveText("1");

    expect((await request.post("/v1/spans", { data: { spans: [span("step-1", "root", 100), span("step-2", "root", 200)] } })).ok()).toBeTruthy();
    await page.getByTestId("trace-refresh").click();
    await expect(page.getByTestId("span-row")).toHaveCount(3);
    await expect(page.getByTestId("stat-spans")).toHaveText("3");
    // The selection and the address are as they were.
    await expect(page.getByTestId("span-detail")).toHaveAttribute("data-span-id", "root");
    expect(new URL(page.url()).searchParams.get("span")).toBe("root");
  });
});
