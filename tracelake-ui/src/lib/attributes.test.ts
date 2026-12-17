import { describe, expect, it } from "vitest";
import { byteLength, filterAttributes, firstBytes, flattenAttributes, jsonKey } from "./attributes";

describe("flattenAttributes", () => {
  it("gives one row per leaf, with its path, its value as JSON and its type", () => {
    const rows = flattenAttributes({ customer: { tier: "enterprise", seats: 40, trial: false, manager: null }, region: "eu" });
    expect(rows).toEqual([
      { path: "customer.tier", value: '"enterprise"', type: "string", plain: "enterprise" },
      { path: "customer.seats", value: "40", type: "number" },
      { path: "customer.trial", value: "false", type: "boolean" },
      { path: "customer.manager", value: "null", type: "null" },
      { path: "region", value: '"eu"', type: "string", plain: "eu" },
    ]);
  });

  it("numbers the items of lists and brackets keys that are not plain names", () => {
    const rows = flattenAttributes({ items: [{ name: "a" }, { name: "b" }], "space key": 1, "a.b": 2, "": 3 });
    expect(rows.map((row) => row.path)).toEqual(["items[0].name", "items[1].name", '["space key"]', '["a.b"]', '[""]']);
  });

  it("lists empty objects and lists, so nothing that was sent is missing", () => {
    expect(flattenAttributes({ a: {}, b: [] })).toEqual([
      { path: "a", value: "{}", type: "empty object" },
      { path: "b", value: "[]", type: "empty list" },
    ]);
  });

  it("has no rows for a span without attributes, and one for attributes that are not an object", () => {
    expect(flattenAttributes(null)).toEqual([]);
    expect(flattenAttributes(undefined)).toEqual([]);
    expect(flattenAttributes({})).toEqual([]);
    expect(flattenAttributes([])).toEqual([{ path: "(value)", value: "[]", type: "empty list" }]);
    expect(flattenAttributes("just text")).toEqual([{ path: "(value)", value: '"just text"', type: "string", plain: "just text" }]);
  });

  it("survives very deep and very wide values", () => {
    let deep: unknown = 1;
    for (let level = 0; level < 5000; level += 1) deep = { k: deep };
    expect(flattenAttributes(deep)).toHaveLength(1);
    expect(flattenAttributes(Object.fromEntries(Array.from({ length: 20_000 }, (_, index) => [`k${index}`, index])))).toHaveLength(20_000);
  });
});

describe("filterAttributes", () => {
  const rows = flattenAttributes({ customer: { tier: "enterprise", plan: "Annual" }, retries: 3, region: "eu-west" });

  it("keeps the rows whose path or value has the text, in any letter case", () => {
    expect(filterAttributes(rows, "CUSTOMER").map((row) => row.path)).toEqual(["customer.tier", "customer.plan"]);
    expect(filterAttributes(rows, "annual").map((row) => row.path)).toEqual(["customer.plan"]);
    expect(filterAttributes(rows, "3").map((row) => row.path)).toEqual(["retries"]);
    expect(filterAttributes(rows, " eu ").map((row) => row.path)).toEqual(["region"]);
  });

  it("finds a text value by what it says, not only by how JSON writes it", () => {
    const awkward = flattenAttributes({ note: 'say "hi"\nthen leave', path: "C:\\temp", other: "x" });
    expect(filterAttributes(awkward, 'say "hi"').map((row) => row.path)).toEqual(["note"]);
    expect(filterAttributes(awkward, 'say \\"hi\\"').map((row) => row.path)).toEqual(["note"]);
    expect(filterAttributes(awkward, '"hi"\nthen').map((row) => row.path)).toEqual(["note"]);
    expect(filterAttributes(awkward, "c:\\temp").map((row) => row.path)).toEqual(["path"]);
  });

  it("keeps everything for an empty text and nothing when nothing matches", () => {
    expect(filterAttributes(rows, "  ")).toBe(rows);
    expect(filterAttributes(rows, "zzz")).toEqual([]);
  });
});

describe("jsonKey", () => {
  it("joins the steps with / and escapes / and ~ inside a key", () => {
    expect(jsonKey(jsonKey("input", "messages"), 0)).toBe("input/messages/0");
    expect(jsonKey("output", "a/b~c")).toBe("output/a~1b~0c");
  });
});

describe("firstBytes", () => {
  it("cuts at a byte count, never inside a character", () => {
    expect(firstBytes("abcdef", 4)).toBe("abcd");
    expect(firstBytes("ééé", 3)).toBe("é");
    expect(firstBytes("a😀b", 4)).toBe("a");
    expect(firstBytes("a😀b", 5)).toBe("a😀");
    expect(firstBytes("short", 100)).toBe("short");
  });

  it("gives exactly 64 KB of a 2 MB text", () => {
    const cut = firstBytes("z".repeat(2_000_000), 65_536);
    expect(cut.length).toBe(65_536);
    expect(byteLength("é".repeat(10))).toBe(20);
  });
});
