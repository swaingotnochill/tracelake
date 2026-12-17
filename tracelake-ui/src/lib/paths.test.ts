import { describe, expect, it } from "vitest";
import { TRACE_FIELDS, isAttributePath, traceField } from "./paths";

describe("isAttributePath", () => {
  it("takes attribute paths in dotted and bracket form, as the schema lists them", () => {
    for (const path of ["attributes.user_id", "attributes.customer.tier", 'attributes["ключ"]', 'attributes["space key"]', 'attributes["dot.key"]', 'attributes["1digit"]', "attributes.items[].name"]) {
      expect(isAttributePath(path), path).toBe(true);
    }
  });

  it("refuses other roots and an empty key", () => {
    for (const path of ["attributes", "attributes.", "attributes[", "attributesX", "input.text", "output.x", "trace.duration_ms", "trace.attributes.x", ""]) {
      expect(isAttributePath(path), path).toBe(false);
    }
  });
});

describe("trace fields", () => {
  it("knows the trace's own values with their types", () => {
    expect(traceField("trace.duration_ms")?.fieldType).toBe("i64");
    expect(traceField("trace.has_error")?.fieldType).toBe("bool");
    expect(traceField("trace.models")?.fieldType).toBe("[]string");
    expect(traceField("trace.attributes.x")).toBeUndefined();
    expect(new Set(TRACE_FIELDS.map((field) => field.path)).size).toBe(15);
  });
});
