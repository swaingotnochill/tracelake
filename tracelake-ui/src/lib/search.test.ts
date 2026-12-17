import { describe, expect, it } from "vitest";
import { formatRange, ignoredParams, listOf, parseFilters, parseRange, parseResultsSearch, parseSearchValue, parseSort, parseTraceSearch, resultsOf, toggleJsonKey } from "./search";

describe("parseFilters", () => {
  it("keeps well-formed filters", () => {
    const filters = {
      q: "refund",
      status: ["error", "timeout"],
      model: "gpt-4o",
      type: ["llm", "custom:judge"],
      tag: "support",
      root: ["support-", "rag"],
      from: "2026-11-01T00:00:00.000Z",
      to: "2026-11-02T00:00:00.000Z",
      slat: "100..",
      tlat: "..2500",
      scost: "0.001..0.5",
      tcost: "0..1",
      score: [{ name: "helpfulness", scope: "trace", min: 0.5, max: 1 }, { name: "groundedness", scope: "span" }],
      where: [
        { path: "attributes.channel", op: "eq", scope: "any", value: "web" },
        { path: "attributes.attempt", op: "gt", scope: "all", value: 1 },
        { path: "attributes.flag", op: "ne", scope: "root", value: true },
        { path: "attributes.region", op: "exists", scope: "trace" },
        { path: 'attributes["space key"]', op: "eq", scope: "any", value: "a b" },
        { path: 'attributes["ключ"]', op: "exists", scope: "trace" },
        { path: "trace.duration_ms", op: "gt", scope: "trace", value: 60000 },
      ],
    };
    expect(parseFilters(filters)).toEqual(filters);
  });

  it("takes a trace value only for the whole trace", () => {
    expect(parseFilters({ where: [{ path: "trace.duration_ms", op: "gt", scope: "any", value: 1 }, { path: "trace.nothing", op: "exists", scope: "trace" }, { path: "trace.attributes.x", op: "exists", scope: "trace" }] })).toEqual({});
  });

  it("drops anything malformed", () => {
    expect(parseFilters({ status: "weird", from: "yesterday", q: "", model: [], type: [{}], slat: "fast", tlat: "..", scost: "1..2..3", tcost: 5 })).toEqual({});
    expect(parseFilters({ score: [{ name: "x" }, { name: "", scope: "span" }, { name: "y", scope: "all" }, "z"], where: "attributes.x" })).toEqual({});
    expect(parseFilters({ where: [{ path: "input.text", op: "eq", scope: "any", value: "x" }, { path: "attributes.", op: "exists", scope: "any" }] })).toEqual({});
    expect(parseFilters({ where: [{ path: "attributes.x", op: "like", scope: "any", value: "x" }, { path: "attributes.x", op: "eq", scope: "some", value: "x" }] })).toEqual({});
    expect(parseFilters({ where: [{ path: "attributes.x", op: "eq", scope: "any" }, { path: "attributes.x", op: "eq", scope: "any", value: { a: 1 } }] })).toEqual({});
  });

  it("keeps only the valid values of a list, without repeats, and writes a list of one as the value", () => {
    expect(parseFilters({ status: ["error", "bogus", "error"] })).toEqual({ status: "error" });
    expect(parseFilters({ model: ["a", "b", "a"] })).toEqual({ model: ["a", "b"] });
  });

  it("drops a value that exists does not take, and repeated filters", () => {
    const exists = { path: "attributes.x", op: "exists", scope: "any" };
    expect(parseFilters({ where: [{ ...exists, value: 3 }, exists] })).toEqual({ where: [exists] });
  });

  it("turns numbers and booleans the router parsed back into text", () => {
    expect(parseFilters({ q: 42, model: true, tag: [7] })).toEqual({ q: "42", model: "true", tag: "7" });
  });

  it("ignores the old result limit, so old links still open", () => {
    expect(parseResultsSearch({ limit: 5000, status: "error" })).toEqual({ status: "error" });
  });
});

describe("ranges", () => {
  it("reads and writes min..max with either side open", () => {
    expect(parseRange("100..500")).toEqual({ min: 100, max: 500 });
    expect(parseRange("0.5..")).toEqual({ min: 0.5 });
    expect(parseRange("..-1.25")).toEqual({ max: -1.25 });
    expect(parseRange("..")).toBeUndefined();
    expect(parseRange("1e3..")).toBeUndefined();
    expect(parseRange("5..1")).toBeUndefined();
    expect(parseRange("1..1")).toEqual({ min: 1, max: 1 });
    expect(parseRange(100)).toBeUndefined();
    expect(formatRange({ min: 100, max: 500 })).toBe("100..500");
    expect(formatRange({ max: 0.5 })).toBe("..0.5");
    expect(formatRange({ min: 0.0000001 })).toBe("0.0000001..");
    expect(formatRange({})).toBeUndefined();
    expect(formatRange({ min: Number.NaN })).toBeUndefined();
  });

  it("reads one-or-many values as a list", () => {
    expect(listOf(undefined)).toEqual([]);
    expect(listOf("a")).toEqual(["a"]);
    expect(listOf(["a", "b"])).toEqual(["a", "b"]);
  });
});

describe("values a person typed into the address", () => {
  it("reads lists, objects and quoted text as JSON, and keeps anything else as the text it is", () => {
    expect(parseSearchValue("1e3")).toBe("1e3");
    expect(parseSearchValue('"1e3"')).toBe("1e3");
    expect(parseSearchValue("true")).toBe("true");
    expect(parseSearchValue("-5")).toBe("-5");
    expect(parseSearchValue("null")).toBe("null");
    expect(parseSearchValue('["a","b"]')).toEqual(["a", "b"]);
    expect(parseSearchValue('[{"name":"x","scope":"span"}]')).toEqual([{ name: "x", scope: "span" }]);
    expect(parseSearchValue("refund")).toBe("refund");
    expect(parseSearchValue("[broken")).toBe("[broken");
  });

  it("leaves out, and names, what cannot be sent: ranges and dates the wrong way round, unknown values", () => {
    const search = { tlat: "5..1", slat: "1..5", from: "2026-11-02T00:00:00Z", to: "2026-11-01T00:00:00Z", score: [{ name: "a", scope: "span", min: 0.9, max: 0.1 }, { name: "b", scope: "trace" }], status: ["error", "bogus"], sort: "size", order: "desc", limit: 50 };
    expect(parseFilters(search)).toEqual({ slat: "1..5", score: [{ name: "b", scope: "trace" }], status: "error" });
    expect(ignoredParams(search)).toEqual([
      { param: "status", reason: "not ok, error or timeout" },
      { param: "from", reason: "the date range ends before it starts" },
      { param: "to", reason: "the date range ends before it starts" },
      { param: "tlat", reason: "its minimum is above its maximum" },
      { param: "score", reason: "a minimum above its maximum" },
      { param: "sort", reason: "not a column to sort by" },
    ]);
    expect(ignoredParams({ q: "refund", tlat: "1..", sort: "date", order: "desc" })).toEqual([]);
    expect(ignoredParams({ from: "yesterday", slat: "fast", order: "up" })).toEqual([
      { param: "from", reason: "not a date" },
      { param: "slat", reason: "not a min..max range" },
      { param: "order", reason: "not asc or desc" },
    ]);
  });

  it("leaves out custom filters a link cannot send: numbers past 2^53, operators that cannot match a trace value", () => {
    const tooBig = { path: "attributes.id", op: "eq", scope: "any", value: 9007199254740992 };
    const listEq = { path: "trace.models", op: "eq", scope: "trace", value: "gpt-4o" };
    const fine = { path: "trace.models", op: "contains", scope: "trace", value: "gpt-4o" };
    expect(parseFilters({ where: [tooBig, listEq, fine] })).toEqual({ where: [fine] });
    expect(ignoredParams({ where: [tooBig, listEq, fine] })).toEqual([
      { param: "where", reason: "a number too large to send exactly" },
      { param: "where", reason: "= cannot match trace.models, a []string value" },
    ]);
    expect(ignoredParams({ where: [tooBig] })).toEqual([{ param: "where", reason: "a number too large to send exactly" }]);
    expect(ignoredParams({ where: [listEq] })).toEqual([{ param: "where", reason: "= cannot match trace.models, a []string value" }]);
    expect(parseFilters({ where: [{ ...tooBig, value: 9007199254740991 }, { ...tooBig, value: 0.5 }] }).where).toHaveLength(2);
  });
});

describe("parseSort", () => {
  it("keeps a sort other than the default, and the ascending order", () => {
    expect(parseSort({ sort: "duration", order: "asc" })).toEqual({ sort: "duration", order: "asc" });
    expect(parseSort({ sort: "errors" })).toEqual({ sort: "errors" });
    expect(parseSort({ sort: "score", sname: "helpfulness" })).toEqual({ sort: "score", sname: "helpfulness" });
    expect(parseSort({ order: "asc" })).toEqual({ order: "asc" });
  });

  it("leaves out the default, and what does not apply", () => {
    expect(parseSort({ sort: "date", order: "desc" })).toEqual({});
    expect(parseSort({ sort: "size", order: "up" })).toEqual({});
    expect(parseSort({ sort: "cost", sname: "helpfulness" })).toEqual({ sort: "cost" });
  });
});

describe("parseTraceSearch", () => {
  it("reads the whole view state", () => {
    const search = { span: "span-0006", view: "waterfall", fold: "all", x: ["span-0001", 7], tab: "output", find: "tests", status: "error" };
    expect(parseTraceSearch(search)).toEqual({ span: "span-0006", view: "waterfall", fold: "all", x: ["span-0001", "7"], tab: "output", find: "tests", status: "error" });
  });

  it("leaves defaults out so links stay short", () => {
    expect(parseTraceSearch({ view: "tree", fold: "none", tab: "overview", x: [] })).toEqual({});
  });

  it("separates the results page's part from the trace state", () => {
    expect(resultsOf({ span: "s", view: "waterfall", q: "refund", sort: "cost", top: 40, scroll: 7, full: true })).toEqual({ q: "refund", sort: "cost", top: 40 });
  });

  it("reads list positions and 'show all', and drops nonsense", () => {
    expect(parseTraceSearch({ top: 40, scroll: 7, full: true })).toEqual({ top: 40, scroll: 7, full: true });
    expect(parseTraceSearch({ top: 0, scroll: -3, full: "yes" })).toEqual({});
    expect(parseTraceSearch({ top: 1.5, scroll: "abc", full: false })).toEqual({});
    expect(parseResultsSearch({ top: true, scroll: 9, span: "s" })).toEqual({});
  });

  it("keeps one fixed order, whatever order the link had", () => {
    const shuffled = parseTraceSearch({
      critical: "off",
      zoom: "10..20",
      full: true,
      scroll: 3,
      bymodel: "hide",
      j: ["input/a"],
      attr: "tier",
      find: "a",
      tab: "raw",
      x: ["b"],
      fold: "all",
      view: "waterfall",
      span: "s",
      top: 2,
      sname: "h",
      order: "asc",
      sort: "score",
      where: [{ path: "attributes.a", op: "exists", scope: "any" }],
      score: [{ name: "h", scope: "span" }],
      tcost: "1..",
      scost: "1..",
      tlat: "1..",
      slat: "1..",
      q: "t",
      to: "2026-11-02T00:00:00.000Z",
      from: "2026-11-01T00:00:00.000Z",
      root: "r",
      tag: "t",
      type: "llm",
      model: "m",
      status: "ok",
    });
    expect(Object.keys(shuffled)).toEqual(["q", "status", "model", "type", "tag", "root", "from", "to", "slat", "tlat", "scost", "tcost", "score", "where", "sort", "order", "sname", "top", "span", "view", "fold", "x", "tab", "find", "scroll", "full", "attr", "j", "bymodel", "zoom", "critical"]);
  });

  it("reads the debugging state: the attribute filter, opened JSON nodes, the per-model table", () => {
    expect(parseTraceSearch({ attr: "tier", j: ["input/messages/0", "output/text", "input/messages/0", 7], bymodel: "hide" })).toEqual({ attr: "tier", j: ["input/messages/0", "output/text", "7"], bymodel: "hide" });
    expect(parseTraceSearch({ attr: "", j: "input", bymodel: "maybe" })).toEqual({});
    expect(parseTraceSearch({ j: [], bymodel: "show" })).toEqual({ bymodel: "show" });
    expect(parseTraceSearch({ j: Array.from({ length: 500 }, (_, index) => `input/${index}`) }).j).toHaveLength(200);
    expect(resultsOf({ q: "refund", attr: "tier", j: ["input/a"], bymodel: "show" })).toEqual({ q: "refund" });
  });

  it("reads the waterfall's zoom, rounded, and whether the critical path is turned off", () => {
    expect(parseTraceSearch({ zoom: "1200.4..3400.6", critical: "off" })).toEqual({ zoom: "1200..3401", critical: "off" });
    expect(parseTraceSearch({ zoom: "12.25..14.5" })).toEqual({ zoom: "12.25..14.5" });
    expect(parseTraceSearch({ zoom: "3400..1200", critical: "on" })).toEqual({});
    expect(parseTraceSearch({ zoom: "1..", critical: true })).toEqual({});
    expect(parseTraceSearch({ zoom: 5 })).toEqual({});
    expect(resultsOf({ q: "refund", zoom: "1..2", critical: "off" })).toEqual({ q: "refund" });
  });

  it("flips one JSON node in the list, and keeps the list bounded", () => {
    expect(toggleJsonKey([], "input/a")).toEqual(["input/a"]);
    expect(toggleJsonKey(["input/a", "input/b"], "input/a")).toEqual(["input/b"]);
    const full = Array.from({ length: 200 }, (_, index) => `input/${index}`);
    const next = toggleJsonKey(full, "output/new");
    expect(next).toHaveLength(200);
    expect(next.at(-1)).toBe("output/new");
    expect(next[0]).toBe("input/1");
  });
});
