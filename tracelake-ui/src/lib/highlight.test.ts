import { describe, expect, it } from "vitest";
import { highlightParts } from "./highlight";
import { textTerms } from "./textQuery";

const marked = (text: string, typed: string) =>
  highlightParts(text, textTerms(typed))
    .map((part) => (part.hit ? `[${part.text}]` : part.text))
    .join("");

describe("highlightParts", () => {
  it("marks whole words in any letter case", () => {
    expect(marked("Refund for order 7: refund issued", "refund")).toBe("[Refund] for order 7: [refund] issued");
    expect(marked("refunded refunds", "refund")).toBe("refunded refunds");
    expect(marked("apply-patch failed", "patch")).toBe("apply-[patch] failed");
  });

  it("marks every word of every term, whatever the operators", () => {
    expect(marked("a refund or an invoice", "refund OR invoice")).toBe("a [refund] or an [invoice]");
    expect(marked("policy and refund", "refund AND policy")).toBe("[policy] and [refund]");
  });

  it("marks a phrase only where its words stand together, in order", () => {
    expect(marked("the refund policy; policy refund", '"refund policy"')).toBe("the [refund policy]; policy refund");
    expect(marked('{"q":"Refund, policy"}', '"refund policy"')).toBe('{"q":"[Refund, policy]"}');
  });

  it("does not mark excluded words", () => {
    expect(marked("refund policy", "refund -policy")).toBe("[refund] policy");
    expect(marked("refund policy", "NOT refund")).toBe("refund policy");
  });

  it("merges overlapping matches", () => {
    expect(marked("refund policy", 'refund "refund policy"')).toBe("[refund policy]");
  });

  it("keeps the text whole, including letters of any script", () => {
    const text = "Schöne Grüße aus Köln — 你好";
    const parts = highlightParts(text, textTerms("köln 你好"));
    expect(parts.map((part) => part.text).join("")).toBe(text);
    expect(parts.filter((part) => part.hit).map((part) => part.text)).toEqual(["Köln", "你好"]);
  });

  it("leaves the text alone when there is nothing to mark", () => {
    expect(highlightParts("text", [])).toEqual([{ text: "text", hit: false }]);
    expect(highlightParts("", ["x"])).toEqual([]);
    expect(highlightParts("no match here", ["zzz"])).toEqual([{ text: "no match here", hit: false }]);
  });
});
