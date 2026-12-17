import { describe, expect, it } from "vitest";
import { parseCompareSearch, parseResultsSearch, parseSearchValue, parseTraceSearch, resultsOf, toggleTicked } from "./search";

describe("ticked traces in the address", () => {
  it("keeps at most two distinct ids, in the order they were ticked", () => {
    expect(parseResultsSearch({ cmp: ["b", "a"] }).cmp).toEqual(["b", "a"]);
    expect(parseResultsSearch({ cmp: ["a", "a", "b", "c"] }).cmp).toEqual(["a", "b"]);
    expect(parseResultsSearch({ cmp: "only" }).cmp).toEqual(["only"]);
    // An id that looks like a number arrives as one.
    expect(parseResultsSearch({ cmp: [42, "x"] }).cmp).toEqual(["42", "x"]);
  });

  it("leaves the parameter out when nothing is ticked or it cannot be read", () => {
    expect("cmp" in parseResultsSearch({})).toBe(false);
    expect("cmp" in parseResultsSearch({ cmp: [] })).toBe(false);
    expect("cmp" in parseResultsSearch({ cmp: [{}, null, ""] })).toBe(false);
  });

  it("comes after the filters and the sort, and travels to a trace page and back", () => {
    const results = parseResultsSearch({ cmp: ["a", "b"], top: 7, sort: "cost", q: "refund" });
    expect(Object.keys(results)).toEqual(["q", "sort", "top", "cmp"]);
    expect(resultsOf(parseTraceSearch({ ...results, span: "s1" }))).toEqual(results);
  });

  it("ticks, unticks, and refuses a third", () => {
    expect(toggleTicked([], "a")).toEqual(["a"]);
    expect(toggleTicked(["a"], "b")).toEqual(["a", "b"]);
    expect(toggleTicked(["a", "b"], "c")).toEqual(["a", "b"]);
    expect(toggleTicked(["a", "b"], "a")).toEqual(["b"]);
    expect(toggleTicked(["a"], "a")).toEqual([]);
  });
});

describe("parseCompareSearch", () => {
  it("reads the two traces and the state of the page", () => {
    expect(parseCompareSearch({ a: "t1", b: "t2", row: "a:span-7", show: "diff", tab: "output", scroll: 120, lines: "all" })).toEqual({ a: "t1", b: "t2", row: "a:span-7", show: "diff", tab: "output", scroll: 120, lines: "all" });
    expect(parseCompareSearch({ a: 1234, b: true })).toEqual({ a: "1234", b: "true" });
  });

  it("copes with one trace, or none", () => {
    expect(parseCompareSearch({ a: "t1" })).toEqual({ a: "t1" });
    expect(parseCompareSearch({})).toEqual({});
    expect(parseCompareSearch({ a: "", b: ["x"] })).toEqual({});
  });

  it("drops defaults and what it cannot read", () => {
    expect(parseCompareSearch({ a: "t1", b: "t2", tab: "fields", show: "all", lines: "some", row: "span-7", scroll: -3 })).toEqual({ a: "t1", b: "t2" });
    expect(parseCompareSearch({ tab: "raw", row: "c:x" })).toEqual({});
    expect(parseCompareSearch({ row: "b:" })).toEqual({});
  });

  it("keeps a row whose span id is made of URL syntax", () => {
    for (const id of ["sp ?x=1&y=2", "100%", "null", '"q"', "{}", "a:b", "line\nbreak"]) expect(parseCompareSearch({ row: `b:${id}` }).row).toBe(`b:${id}`);
    // In the address the value is never mistaken for JSON, thanks to its prefix.
    expect(parseSearchValue("a:{}")).toBe("a:{}");
    expect(parseSearchValue('a:"q"')).toBe('a:"q"');
  });

  it("keeps scroll=0: at the top, where no value means at the first difference", () => {
    expect(parseCompareSearch({ scroll: 0 }).scroll).toBe(0);
    expect("scroll" in parseCompareSearch({})).toBe(false);
    expect(parseCompareSearch({ scroll: "12" }).scroll).toBe(12);
    expect("scroll" in parseCompareSearch({ scroll: 1.5 })).toBe(false);
  });

  it("carries the results page's state along, for the way back", () => {
    const search = parseCompareSearch({ a: "t1", b: "t2", q: "refund", status: "error", sort: "cost", top: 40, cmp: ["t1", "t2"] });
    expect(parseResultsSearch(search as Record<string, unknown>)).toEqual({ q: "refund", status: "error", sort: "cost", top: 40, cmp: ["t1", "t2"] });
    expect(Object.keys(search)).toEqual(["q", "status", "sort", "top", "cmp", "a", "b"]);
  });
});
