// @vitest-environment happy-dom
import { defaultStringifySearch } from "@tanstack/react-router";
import { describe, expect, it } from "vitest";
import { compareHref } from "./TraceActions";

describe("compareHref", () => {
  it("is the compare page of the namespace, with this trace as a and the picked one as b", () => {
    expect(compareHref("/ui", defaultStringifySearch, "acme", "prod", "trace-1", "trace-2")).toBe("/ui/t/acme/prod/compare?a=trace-1&b=trace-2");
    expect(compareHref("/", defaultStringifySearch, "acme", "prod", "x", "y")).toBe("/t/acme/prod/compare?a=x&b=y");
  });

  it("carries the results the trace was opened from, for the comparison's way back", () => {
    const url = new URL(compareHref("/ui", defaultStringifySearch, "acme", "prod", "t1", "t2", { q: "refund", status: "error", sort: "cost", top: 40 }), "http://localhost");
    expect(Object.fromEntries(url.searchParams)).toEqual({ q: "refund", status: "error", sort: "cost", top: "40", a: "t1", b: "t2" });
  });

  it("keeps ids made of URL syntax whole", () => {
    const href = compareHref("/ui", defaultStringifySearch, "tén ant #1?", "n s%20", "a b#?&=%", "100% é");
    const url = new URL(href, "http://localhost");
    expect(decodeURIComponent(url.pathname)).toBe("/ui/t/tén ant #1?/n s%20/compare");
    expect(url.searchParams.get("a")).toBe("a b#?&=%");
    expect(url.searchParams.get("b")).toBe("100% é");
  });

  it("writes an id that looks like a number or JSON so that it is read back as the same text", () => {
    const url = new URL(compareHref("/ui", defaultStringifySearch, "t", "n", "123", "true"), "http://localhost");
    // The router quotes what would otherwise be read as a number or a boolean.
    expect(JSON.parse(url.searchParams.get("a") ?? "")).toBe("123");
    expect(JSON.parse(url.searchParams.get("b") ?? "")).toBe("true");
  });
});
