import { describe, expect, it } from "vitest";
import { MAX_TERMS, combinesTerms, parseText, sentTerms, textTerms, toTextQuery } from "./textQuery";

/**
 * Checks a query the way the server reads it: only words, "phrases", AND, OR,
 * NOT, * and balanced brackets; at most 16 opening brackets, 8 deep; an
 * operator between every two terms; and never a group of only exclusions.
 */
function expectValid(query: string): void {
  const pieces = query.match(/"[^"]*"|\(|\)|[^\s()]+/g) ?? [];
  let depth = 0;
  let deepest = 0;
  let expectTerm = true;
  for (const piece of pieces) {
    if (piece === "(") {
      expect(expectTerm, query).toBe(true);
      depth += 1;
      deepest = Math.max(deepest, depth);
    } else if (piece === ")") {
      expect(expectTerm, query).toBe(false);
      depth -= 1;
    } else if (piece === "AND" || piece === "OR") {
      expect(expectTerm, query).toBe(false);
      expectTerm = true;
    } else if (piece === "NOT") {
      expect(expectTerm, query).toBe(true);
    } else {
      expect(piece, query).toMatch(/^(?:[\p{Alphabetic}\p{N}]+|"[\p{Alphabetic}\p{N}]+(?: [\p{Alphabetic}\p{N}]+)+"|\*)$/u);
      expect(expectTerm, query).toBe(true);
      expectTerm = false;
    }
    expect(depth, query).toBeGreaterThanOrEqual(0);
  }
  expect(depth, query).toBe(0);
  expect(expectTerm, query).toBe(false);
  expect(deepest, query).toBeLessThanOrEqual(8);
  expect((query.match(/\(/g) ?? []).length, query).toBeLessThanOrEqual(16);
  expect(new TextEncoder().encode(query).length, query).toBeLessThanOrEqual(900);
  // Every group that excludes also looks for something.
  expect(query, query).not.toMatch(/^NOT |\(NOT |OR NOT /);
}

describe("toTextQuery", () => {
  it("asks for every word", () => {
    expect(toTextQuery("refund")).toBe("refund");
    expect(toTextQuery("refund timeout")).toBe("refund AND timeout");
    expect(toTextQuery("  refund   timeout  ")).toBe("refund AND timeout");
  });

  it("keeps a quoted part together, in order", () => {
    expect(toTextQuery('"refund the order"')).toBe('"refund the order"');
    expect(toTextQuery('please "refund the order" now')).toBe('please AND "refund the order" AND now');
    expect(toTextQuery('"refund"')).toBe("refund");
    expect(toTextQuery('"" refund')).toBe("refund");
  });

  it("makes pasted log text safe", () => {
    expect(toTextQuery("apply-patch: upstream returned HTTP 503")).toBe("apply AND patch AND upstream AND returned AND HTTP AND 503");
    expect(toTextQuery("it's")).toBe("it AND s");
    expect(toTextQuery('"refund')).toBe("refund");
    expect(toTextQuery("foo:")).toBe("foo");
    expect(toTextQuery("[1] {2} ~3 ^4 \\5 *6 +7 !8")).toBe("1 AND 2 AND 3 AND 4 AND 5 AND 6 AND 7 AND 8");
    expect(toTextQuery('say "hello world" and "unfinished')).toBe('say AND "hello world" AND and AND unfinished');
    expect(toTextQuery("a - b")).toBe("a AND b");
  });

  it("reads AND before OR: words side by side are AND-ed, OR separates alternatives", () => {
    expect(toTextQuery("refund OR timeout")).toBe("refund OR timeout");
    expect(toTextQuery("refund policy OR invoice")).toBe("(refund AND policy) OR invoice");
    expect(toTextQuery("a AND b OR c")).toBe("(a AND b) OR c");
    expect(toTextQuery("a OR b AND c")).toBe("a OR (b AND c)");
    expect(toTextQuery("a OR b c OR d")).toBe("a OR (b AND c) OR d");
    expect(toTextQuery("a OR b OR c")).toBe("a OR b OR c");
    expect(toTextQuery('"refund policy" OR invoice')).toBe('"refund policy" OR invoice');
  });

  it("honours brackets, nested ones too", () => {
    expect(toTextQuery("(refund AND policy) OR invoice")).toBe("(refund AND policy) OR invoice");
    expect(toTextQuery("refund (policy OR invoice)")).toBe("refund AND (policy OR invoice)");
    expect(toTextQuery("(refund OR invoice) policy")).toBe("(refund OR invoice) AND policy");
    expect(toTextQuery("((a OR b) AND c) OR d")).toBe("((a OR b) AND c) OR d");
    expect(toTextQuery("((a))")).toBe("a");
    expect(toTextQuery("(a b) (c d)")).toBe("a AND b AND c AND d");
  });

  it("excludes what follows NOT or a leading dash", () => {
    expect(toTextQuery("refund -policy")).toBe("refund AND NOT policy");
    expect(toTextQuery("refund NOT policy")).toBe("refund AND NOT policy");
    expect(toTextQuery("refund AND NOT policy")).toBe("refund AND NOT policy");
    expect(toTextQuery('refund -"late delivery"')).toBe('refund AND NOT "late delivery"');
    expect(toTextQuery("refund -(policy OR invoice)")).toBe("refund AND NOT (policy OR invoice)");
    expect(toTextQuery("-apply-patch refund")).toBe("refund AND NOT (apply AND patch)");
    expect(toTextQuery("NOT NOT refund")).toBe("refund");
    expect(textTerms("refund -policy")).toEqual(["refund"]);
  });

  it("looks for everything but the excluded when nothing else is asked for", () => {
    // The server refuses a query of only exclusions; "*" is every span.
    expect(toTextQuery("-policy")).toBe("* AND NOT policy");
    expect(toTextQuery("NOT (a OR b)")).toBe("* AND NOT (a OR b)");
    expect(toTextQuery("a OR -b")).toBe("a OR (* AND NOT b)");
    expect(toTextQuery("-5")).toBe("* AND NOT 5");
  });

  it("drops what cannot be read: unmatched brackets and quotes, operators with nothing on one side", () => {
    expect(toTextQuery("(refund")).toBe("refund");
    expect(toTextQuery("refund)")).toBe("refund");
    expect(toTextQuery("((a OR b)")).toBe("a OR b");
    expect(toTextQuery("a) OR (b")).toBe("a OR b");
    expect(toTextQuery("refund AND")).toBe("refund");
    expect(toTextQuery("refund OR")).toBe("refund");
    expect(toTextQuery("OR refund")).toBe("refund");
    expect(toTextQuery("a AND NOT")).toBe("a");
    expect(toTextQuery("AND")).toBeUndefined();
    expect(toTextQuery("OR OR")).toBeUndefined();
    expect(toTextQuery("NOT")).toBeUndefined();
    expect(toTextQuery("a OR OR b")).toBe("a OR b");
    expect(toTextQuery("a OR AND b")).toBe("a OR b");
    expect(toTextQuery("refund (OR) timeout")).toBe("refund AND timeout");
  });

  it("treats the other operator words, and operators in lower case or glued to punctuation, as words", () => {
    expect(toTextQuery("refund or timeout")).toBe("refund AND or AND timeout");
    expect(toTextQuery("IN TO")).toBe("in AND to");
    expect(toTextQuery("name:chat")).toBe("name AND chat");
    expect(toTextQuery('"a OR b"')).toBe('"a or b"');
    expect(toTextQuery("not refund")).toBe("not AND refund");
  });

  it("keeps letters and digits of any script", () => {
    expect(toTextQuery("Ünïcode café 東京")).toBe("Ünïcode AND café AND 東京");
  });

  it("leaves letter case to the server, which lower-cases after splitting words", () => {
    // "İ".toLowerCase() is "i" plus a combining dot, which the server would split into two words.
    expect(toTextQuery("İstanbul")).toBe("İstanbul");
    expect(toTextQuery("Refund REFUND")).toBe("Refund AND REFUND");
    expect(toTextQuery("in to In TO")).toBe("in AND to AND In AND to");
  });

  it("has nothing to send when there are no letters or digits", () => {
    expect(toTextQuery("")).toBeUndefined();
    expect(toTextQuery(" --- ")).toBeUndefined();
    expect(toTextQuery('""')).toBeUndefined();
    expect(toTextQuery('"')).toBeUndefined();
    expect(toTextQuery("(:)")).toBeUndefined();
  });

  it("always writes a valid query within the server's limits, whatever is typed", () => {
    const pieces = ["refund", "policy", "Köln", "AND", "OR", "NOT", "-", "(", ")", '"', "-x", "a:b", "it's", "*", "~2", "^3", "\\", "+y", "((", "))", "-(", '"a b"', "İ", "--", "IN", "TO", "{", "[", "!", "z", "x".repeat(45)];
    let seed = 11;
    const random = () => {
      seed = (seed * 1103515245 + 12345) % 2147483648;
      return seed / 2147483648;
    };
    for (let round = 0; round < 1000; round += 1) {
      const length = 1 + Math.floor(random() * 24);
      const typed = Array.from({ length }, () => pieces[Math.floor(random() * pieces.length)]).join(random() < 0.3 ? "" : " ");
      const query = toTextQuery(typed);
      if (query !== undefined) expectValid(query);
      for (const term of textTerms(typed)) expect(["AND", "OR", "NOT", "IN", "TO"]).not.toContain(term);
    }
    // A thousand random texts: seconds on a busy machine.
  }, 30_000);

  it("keeps within the server's bracket and depth limits", () => {
    const pairs = Array.from({ length: 30 }, (_, index) => `a${index} OR b${index}`).join(" ");
    const { query, leftOut } = sentTerms(pairs);
    expectValid(query ?? "");
    expect((query ?? "").split("(").length - 1).toBe(15);
    expect(leftOut).toBe(60 - 32);
    const deep = "((((((((((a OR b) c) OR d) e) OR f) g) OR h) i) OR j) k) OR l";
    const cut = sentTerms(deep);
    expectValid(cut.query ?? "");
    expect(cut.query).toBe("((((((((a OR b) AND c) OR d) AND e) OR f) AND g) OR h) AND i) OR j");
    expect(cut.leftOut).toBe(2);
  });

  it("knows when the text combines terms, which the server judges one span at a time", () => {
    for (const typed of ["refund policy", "refund -policy", "NOT refund", "(a b) OR c", '"a b" c']) expect(combinesTerms(typed), typed).toBe(true);
    for (const typed of ["refund", '"refund policy"', "refund OR invoice", "", "---"]) expect(combinesTerms(typed), typed).toBe(false);
  });

  it("parses into a tree of terms", () => {
    expect(parseText("refund -policy OR invoice")).toEqual({ or: [{ and: [{ term: "refund" }, { not: { term: "policy" } }] }, { term: "invoice" }] });
    expect(parseText("--- (?) ---")).toBeUndefined();
  });

  it("sends only the first words of a very long paste", () => {
    const words = Array.from({ length: 500 }, (_, index) => `w${index}`);
    const { terms, leftOut } = sentTerms(words.join(" "));
    expect(terms).toEqual(words.slice(0, MAX_TERMS));
    expect(leftOut).toBe(500 - MAX_TERMS);
    expect(toTextQuery(words.join(" "))).toBe(words.slice(0, MAX_TERMS).join(" AND "));
    expect(sentTerms("refund policy")).toEqual({ terms: ["refund", "policy"], leftOut: 0, unindexed: [], query: "refund AND policy" });
    expect(sentTerms("refund -policy")).toEqual({ terms: ["refund"], leftOut: 0, unindexed: [], query: "refund AND NOT policy" });
  });

  it("keeps the query short in bytes whatever the words are", () => {
    const long = Array.from({ length: 40 }, (_, index) => `${"é".repeat(18)}${index}`).join(" ");
    const query = toTextQuery(long) ?? "";
    expect(new TextEncoder().encode(query).length).toBeLessThanOrEqual(900);
    expect(sentTerms(long).leftOut).toBeGreaterThan(0);
  });

  it("leaves out words the server's index cannot hold, and says which", () => {
    const id = "0123456789abcdef".repeat(4);
    // 39 bytes are indexed, 40 are not.
    expect(toTextQuery("a".repeat(39))).toBe("a".repeat(39));
    expect(toTextQuery("a".repeat(40))).toBeUndefined();
    expect(toTextQuery("é".repeat(20))).toBeUndefined();
    expect(sentTerms(`request ${id} failed`)).toEqual({ terms: ["request", "failed"], leftOut: 0, unindexed: [id], query: "request AND failed" });
    expect(sentTerms(`"request ${id}"`).unindexed).toEqual([`"request ${id}"`]);
    expect(sentTerms("x".repeat(5000))).toEqual({ terms: [], leftOut: 0, unindexed: ["x".repeat(5000)], query: undefined });
  });
});
