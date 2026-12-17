import { describe, expect, it } from "vitest";
import type { Span } from "../api/types";
import { compareTraces } from "../lib/compare";
import { cost, duration, exactCount } from "../lib/format";
import { differenceText, placeText, signed } from "./CompareRows";

describe("signed", () => {
  it("writes B minus A with its sign, = for no difference, and a dash when there is nothing to subtract", () => {
    expect(signed(518, duration)).toBe("+518 ms");
    expect(signed(-57_900, duration)).toBe("−57.9 s");
    expect(signed(-513, exactCount)).toBe("−513");
    expect(signed(0.0017, cost)).toBe("+$0.0017");
    expect(signed(0, duration)).toBe("=");
    expect(signed(null, duration)).toBe("–");
    expect(signed(Number.NaN, duration)).toBe("–");
  });

  it("takes the rounding of summed costs for no difference", () => {
    expect(signed(0.1 + 0.2 - 0.3, cost)).toBe("=");
  });
});

describe("differenceText", () => {
  const span = (id: string, extra: Partial<Span> = {}): Span => ({ tenant_id: "t", namespace: "n", trace_id: "x", span_id: id, parent_span_id: null, span_type: "tool", name: id, start_time: "2026-11-01T00:00:00Z", end_time: "2026-11-01T00:00:01Z", status: "ok", input: null, output: null, tokens: null, cost_usd: null, model: null, provider: null, error: null, ...extra });

  it("says same, what differs, or which trace has the span", () => {
    const result = compareTraces([span("same"), span("changed"), span("gone")], [span("same"), span("changed", { status: "error", error: "boom" }), span("new")]);
    expect(result.rows.map(differenceText).sort()).toEqual(["differs: status, error", "only in A", "only in B", "same"]);
  });
});

describe("placeText", () => {
  const span = (id: string, parent: string | null, name: string, at: number, input: unknown = null): Span => ({ tenant_id: "t", namespace: "n", trace_id: "x", span_id: id, parent_span_id: parent, span_type: "tool", name, start_time: new Date(Date.UTC(2026, 10, 1) + at).toISOString(), end_time: new Date(Date.UTC(2026, 10, 1) + at + 1).toISOString(), status: "ok", input, output: null, tokens: null, cost_usd: null, model: null, provider: null, error: null });

  it("is empty for the first span of a name, #n for a later one, and both places where the traces differ", () => {
    const a = [span("r", null, "agent", 0), span("s1", "r", "step", 1, "q1"), span("s2", "r", "step", 2, "q2")];
    const b = [span("r", null, "agent", 0), span("s1", "r", "step", 1, "q1"), span("new", "r", "step", 2, "other"), span("s2", "r", "step", 3, "q2")];
    const places = (rows: ReturnType<typeof compareTraces>["rows"]) => rows.map((row) => `${row.a?.span.span_id ?? "-"}/${row.b?.span.span_id ?? "-"}: ${placeText(row)}`);
    expect(places(compareTraces(a, a).rows)).toEqual(["r/r: ", "s1/s1: ", "s2/s2: #2"]);
    expect(places(compareTraces(a, b).rows)).toEqual(["r/r: ", "s1/s1: ", "-/new: #2", "s2/s2: #2 in A, #3 in B"]);
  });
});
