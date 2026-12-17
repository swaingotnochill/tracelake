import { describe, expect, it } from "vitest";
import type { SearchFilters } from "../api/types";
import { PAGE_SIZE, chipsOf, customPredicate, filterTree, fitToTypes, opHint, opsFor, searchRequest, sortSpec, typedValue, withoutChip } from "./filters";
import { parseFilters } from "./search";

const everything: SearchFilters = {
  q: 'refund OR "late delivery"',
  status: ["error", "timeout"],
  model: "gpt-4o",
  type: ["llm", "custom:judge"],
  tag: "support",
  root: "support-",
  from: "2026-11-01T06:00:00.000Z",
  to: "2026-11-01T08:24:00.000Z",
  slat: "100..",
  tlat: "..2500",
  scost: "0.001..0.5",
  tcost: "0..1",
  score: [{ name: "helpfulness", scope: "trace", min: 0.5 }],
  where: [
    { path: "attributes.channel", op: "eq", scope: "any", value: "web" },
    { path: "attributes.region", op: "exists", scope: "trace" },
  ],
};

describe("searchRequest", () => {
  it("maps every filter to the request field the server reads", () => {
    expect(searchRequest("acme", "prod", everything, {})).toEqual({
      tenant_id: "acme",
      namespace: "prod",
      limit: PAGE_SIZE,
      sort: { by: "date", order: "desc" },
      status: ["error", "timeout"],
      models: ["gpt-4o"],
      span_types: ["llm", "custom:judge"],
      tags: ["support"],
      root_name_prefix: ["support-"],
      time_start: "2026-11-01T06:00:00.000Z",
      time_end: "2026-11-01T08:24:00.000Z",
      span_latency_ms: { min: 100 },
      trace_latency_ms: { max: 2500 },
      span_cost_usd: { min: 0.001, max: 0.5 },
      trace_cost_usd: { min: 0, max: 1 },
      scores: [{ name: "helpfulness", scope: "trace", min: 0.5 }],
      text_query: 'refund OR "late delivery"',
      filter: {
        and: [
          { predicate: { scope: "any", path: "attributes.channel", op: "eq", value: "web" } },
          { predicate: { scope: "trace", path: "trace.attributes.region", op: "exists" } },
        ],
      },
    });
  });

  it("sends only the tenant, namespace, page size and sort without filters", () => {
    expect(searchRequest("acme", "prod", {}, {})).toEqual({ tenant_id: "acme", namespace: "prod", limit: PAGE_SIZE, sort: { by: "date", order: "desc" } });
  });

  it("leaves out text with nothing to search for", () => {
    expect(searchRequest("a", "b", { q: "--- ?" }, {}).text_query).toBeUndefined();
  });

  it("maps the sort, with the score name only for a score sort", () => {
    expect(sortSpec({})).toEqual({ by: "date", order: "desc" });
    expect(sortSpec({ order: "asc" })).toEqual({ by: "date", order: "asc" });
    expect(sortSpec({ sort: "cost" })).toEqual({ by: "cost", order: "desc" });
    expect(sortSpec({ sort: "score", sname: "helpfulness", order: "asc" })).toEqual({ by: "score", order: "asc", score_name: "helpfulness" });
    expect(sortSpec({ sort: "score" })).toEqual({ by: "score", order: "desc" });
  });
});

describe("custom filter", () => {
  it("maps every operator, and every scope; the whole trace reads the root's attributes through trace.attributes", () => {
    const ops = ["eq", "ne", "lt", "gt", "contains"] as const;
    for (const op of ops) expect(customPredicate({ path: "attributes.a", op, scope: "any", value: 1 })).toEqual({ predicate: { scope: "any", path: "attributes.a", op, value: 1 } });
    expect(customPredicate({ path: "attributes.a", op: "exists", scope: "all" })).toEqual({ predicate: { scope: "all", path: "attributes.a", op: "exists" } });
    expect(customPredicate({ path: "attributes.a.b", op: "eq", scope: "root", value: true })).toEqual({ predicate: { scope: "root", path: "attributes.a.b", op: "eq", value: true } });
    expect(customPredicate({ path: "attributes.a.b", op: "ne", scope: "trace", value: "x" })).toEqual({ predicate: { scope: "trace", path: "trace.attributes.a.b", op: "ne", value: "x" } });
    expect(customPredicate({ path: 'attributes["space key"]', op: "eq", scope: "trace", value: "x" })).toEqual({ predicate: { scope: "trace", path: 'trace.attributes["space key"]', op: "eq", value: "x" } });
    expect(customPredicate({ path: 'attributes["ключ"]', op: "exists", scope: "any" })).toEqual({ predicate: { scope: "any", path: 'attributes["ключ"]', op: "exists" } });
  });

  it("sends a trace value of the whole trace as it is", () => {
    expect(customPredicate({ path: "trace.duration_ms", op: "gt", scope: "trace", value: 5000 })).toEqual({ predicate: { scope: "trace", path: "trace.duration_ms", op: "gt", value: 5000 } });
    expect(customPredicate({ path: "trace.models", op: "contains", scope: "trace", value: "gpt-4o" })).toEqual({ predicate: { scope: "trace", path: "trace.models", op: "contains", value: "gpt-4o" } });
  });

  it("is one predicate alone, an and of several, and nothing without any", () => {
    expect(filterTree(undefined)).toBeUndefined();
    expect(filterTree([])).toBeUndefined();
    expect(filterTree([{ path: "attributes.a", op: "exists", scope: "any" }])).toEqual({ predicate: { scope: "any", path: "attributes.a", op: "exists" } });
  });

  it("types the value from the path's schema type", () => {
    expect(typedValue("42", "i64")).toEqual({ value: 42 });
    expect(typedValue("4.5", "i64")).toEqual({ error: "Enter a whole number." });
    expect(typedValue("4.5", "f64")).toEqual({ value: 4.5 });
    expect(typedValue("-3", "[]f64")).toEqual({ value: -3 });
    expect(typedValue("abc", "f64")).toEqual({ error: "Enter a number." });
    expect(typedValue("", "f64")).toEqual({ error: "Enter a number." });
    expect(typedValue("true", "bool")).toEqual({ value: true });
    expect(typedValue("false", "bool")).toEqual({ value: false });
    expect(typedValue("yes", "bool")).toEqual({ error: "Pick true or false." });
    expect(typedValue("42", "string")).toEqual({ value: "42" });
    expect(typedValue("42", "[]string")).toEqual({ value: "42" });
    expect(typedValue("2026-11-01", "timestamp")).toEqual({ value: "2026-11-01" });
    expect(typedValue("x", undefined)).toEqual({ value: "x" });
  });

  it("refuses whole numbers it could not send exactly", () => {
    expect(typedValue("9007199254740991", "i64")).toEqual({ value: 9007199254740991 });
    expect(typedValue("9007199254740993", "i64")).toEqual({ error: "Whole numbers beyond ±9,007,199,254,740,991 cannot be sent exactly." });
    expect(typedValue("-9007199254740993", "f64")).toEqual({ error: "Whole numbers beyond ±9,007,199,254,740,991 cannot be sent exactly." });
    expect(typedValue("1e300", "f64")).toEqual({ error: "Whole numbers beyond ±9,007,199,254,740,991 cannot be sent exactly." });
    expect(typedValue("0.1", "f64")).toEqual({ value: 0.1 });
  });

  it("sends a number or true/false to a path of mixed types when the text reads as one", () => {
    expect(typedValue("42", "json")).toEqual({ value: 42 });
    expect(typedValue("4.5", "json")).toEqual({ value: 4.5 });
    expect(typedValue("true", "json")).toEqual({ value: true });
    expect(typedValue("forty-two", "json")).toEqual({ value: "forty-two" });
    expect(typedValue("", "json")).toEqual({ value: "" });
    expect(typedValue("12345678901234567890", "json")).toEqual({ error: "Whole numbers beyond ±9,007,199,254,740,991 cannot be sent exactly." });
  });

  it("offers only the operators that can match the path's type, with a hint where they may surprise", () => {
    expect(opsFor("[]string")).toEqual(["contains", "exists"]);
    expect(opsFor("i64")).toEqual(["eq", "ne", "lt", "gt", "exists"]);
    expect(opsFor("f64")).toEqual(["eq", "ne", "lt", "gt", "exists"]);
    expect(opsFor("bool")).toEqual(["eq", "ne", "exists"]);
    expect(opsFor("string")).toEqual(["eq", "ne", "contains", "lt", "gt", "exists"]);
    expect(opsFor("json")).toEqual(["eq", "ne", "contains", "lt", "gt", "exists"]);
    expect(opHint("string", "lt")).toContain("Compares as text");
    expect(opHint("i64", "lt")).toBeUndefined();
    expect(opHint("json", "eq")).toContain("mixed types");
    expect(opHint("[]string", "contains")).toContain("element");
    expect(opHint("string", "eq")).toBeUndefined();
  });
});

describe("fitToTypes", () => {
  it("leaves out custom filters whose operator cannot match the path's type, and says which", () => {
    const listEq = { path: "attributes.tags", op: "eq" as const, scope: "any" as const, value: "x" };
    const fine = { path: "attributes.tags", op: "contains" as const, scope: "any" as const, value: "x" };
    const unknown = { path: "attributes.other", op: "lt" as const, scope: "any" as const, value: 1 };
    const types: Record<string, string> = { "attributes.tags": "[]string" };
    const fitted = fitToTypes({ status: "error", where: [listEq, fine, unknown] }, (path) => types[path]);
    expect(fitted.filters).toEqual({ status: "error", where: [fine, unknown] });
    expect(fitted.dropped).toEqual([{ param: "where", reason: "= cannot match attributes.tags, a []string value" }]);
    expect(fitToTypes({ where: [listEq] }, (path) => types[path]).filters).toEqual({});
    const untouched = { q: "x" };
    expect(fitToTypes(untouched, () => undefined).filters).toBe(untouched);
  });
});

describe("chips", () => {
  it("shows one chip per filter, one per score and custom filter, in URL order", () => {
    const chips = chipsOf(everything);
    expect(chips.map((chip) => chip.id)).toEqual(["q", "status", "model", "type", "tag", "root", "date", "slat", "tlat", "scost", "tcost", "score:0", "where:0", "where:1"]);
    const text = Object.fromEntries(chips.map((chip) => [chip.id, `${chip.label}: ${chip.value}`]));
    expect(text.status).toBe("Status: error or timeout");
    expect(text.root).toBe('Root name starts with: "support-"');
    expect(text.slat).toBe("Span latency: ≥ 100 ms");
    expect(text.tlat).toBe("Trace latency: ≤ 2.50 s");
    expect(text.scost).toBe("Span cost: $0.001 – $0.5000");
    expect(text["score:0"]).toBe("Score: helpfulness (trace) ≥ 0.5");
    expect(text["where:0"]).toBe('attributes.channel · any span: = "web"');
    expect(text["where:1"]).toBe("attributes.region · whole trace, root span's attribute: exists");
    expect(chipsOf({ where: [{ path: "trace.duration_ms", op: "gt", scope: "trace", value: 60000 }] })[0]?.label).toBe("trace.duration_ms · whole trace");
  });

  it("removes exactly the filter a chip stands for", () => {
    const chips = chipsOf(everything);
    for (const chip of chips) {
      const left = chipsOf(withoutChip(everything, chip)).map((item) => item.id);
      if (chip.kind === "where") expect(left.filter((id) => id.startsWith("where"))).toHaveLength(1);
      else expect(left).not.toContain(chip.id);
      expect(left).toHaveLength(chips.length - 1);
    }
    expect(withoutChip(everything, { kind: "date" })).not.toHaveProperty("from");
    expect(withoutChip({ score: everything.score }, { kind: "score", index: 0 })).toEqual({});
    expect(withoutChip(everything, { kind: "where", index: 0 }).where).toEqual([everything.where?.[1]]);
  });

  it("round-trips through the URL: what is parsed back makes the same request", () => {
    const parsed = parseFilters(JSON.parse(JSON.stringify(everything)) as Record<string, unknown>);
    expect(parsed).toEqual(everything);
    expect(searchRequest("a", "b", parsed, { sort: "tokens", order: "asc" })).toEqual(searchRequest("a", "b", everything, { sort: "tokens", order: "asc" }));
  });
});
