// @vitest-environment happy-dom
import { cleanup, fireEvent, render } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { AttributeTable } from "./AttributeTable";
import { MAX_LINES, treeLines } from "./JsonTree";
import { HUGE_SHOWN_BYTES, JsonView } from "./JsonView";

afterEach(() => cleanup());

const squeeze = (text: string | null | undefined) => (text ?? "").replace(/\s+/g, "");

function view(value: unknown, options: { showAll?: boolean; toggled?: string[] } = {}) {
  const toggles: string[] = [];
  const result = render(<JsonView value={value} label="input" showAll={options.showAll ?? false} onShowAll={() => toggles.push("(show all)")} toggled={new Set(options.toggled ?? [])} onToggle={(key) => toggles.push(key)} />);
  const q = (testId: string) => [...result.container.querySelectorAll<HTMLElement>(`[data-testid="${testId}"]`)];
  return { ...result, toggles, q };
}

describe("JsonView: the tree", () => {
  const value = { messages: [{ role: "user", content: "Where is my order?" }], temperature: 0.2, stream: false, stop: null, meta: {} };

  it("reads like the pretty-printed JSON it stands for", () => {
    const { container } = view(value);
    expect(squeeze(container.querySelector("pre")?.textContent)).toBe(squeeze(JSON.stringify(value, null, 2)));
  });

  it("starts with the first three levels open and deeper ones closed, with what they hold", () => {
    const deep = { a: { b: { c: { d: 1, e: 2 }, list: [1, 2, 3] } } };
    const { q, container } = view(deep);
    expect(q("json-closed").map((node) => node.getAttribute("data-summary"))).toEqual(["2 keys", "3 items"]);
    expect(container.querySelector("pre")?.textContent).not.toContain('"d"');
  });

  it("asks to flip a node by its address when its fold mark or its summary is pressed", () => {
    const { q, toggles } = view({ a: { b: { c: { d: 1 } } } });
    fireEvent.click(q("json-closed")[0] as HTMLElement);
    const folds = q("json-fold");
    expect(folds.map((fold) => fold.getAttribute("data-key"))).toEqual(["input", "input/a", "input/a/b", "input/a/b/c"]);
    fireEvent.click(folds[1] as HTMLElement);
    expect(toggles).toEqual(["input/a/b/c", "input/a"]);
  });

  it("draws the nodes named in the list the other way round", () => {
    const { container, q } = view({ a: { b: { c: { d: 1 } } }, z: [1] }, { toggled: ["input/a/b/c", "input/z"] });
    expect(container.querySelector("pre")?.textContent).toContain('"d"');
    expect(q("json-closed").map((node) => node.getAttribute("data-summary"))).toEqual(["1 item"]);
  });

  it("cuts a long text until it is asked for, by itself or with everything", () => {
    const long = "x".repeat(5000);
    const cut = view({ text: long });
    expect(cut.container.querySelector(".json-string")?.textContent?.length).toBeLessThan(2100);
    expect(cut.q("json-more-text")[0]?.textContent).toContain("5,000 characters");
    fireEvent.click(cut.q("json-more-text")[0] as HTMLElement);
    fireEvent.click(cut.q("json-show-all")[0] as HTMLElement);
    expect(cut.toggles).toEqual(["input/text", "(show all)"]);
    cleanup();
    expect(view({ text: long }, { toggled: ["input/text"] }).container.querySelector(".json-string")?.textContent).toBe(JSON.stringify(long));
    cleanup();
    const all = view({ text: long }, { showAll: true });
    expect(all.container.querySelector(".json-string")?.textContent).toBe(JSON.stringify(long));
    expect(all.q("json-show-all")).toHaveLength(0);
  });

  it("shows the first hundred entries of a long list until the rest is asked for", () => {
    const list = Array.from({ length: 250 }, (_, index) => index);
    const cut = view({ list });
    expect(cut.container.querySelectorAll(".json-number")).toHaveLength(100);
    expect(cut.q("json-more-entries")[0]?.textContent).toContain("150");
    fireEvent.click(cut.q("json-more-entries")[0] as HTMLElement);
    expect(cut.toggles).toEqual(["input/list/*"]);
    cleanup();
    expect(view({ list }, { toggled: ["input/list/*"] }).container.querySelectorAll(".json-number")).toHaveLength(250);
  });

  it("draws markup in keys and values as text", () => {
    const { container } = view({ "<b>key</b>": "<script>alert(1)</script>" });
    expect(container.querySelector("b, script")).toBeNull();
    expect(container.querySelector("pre")?.textContent).toContain("<script>alert(1)</script>");
  });

  it("shows scalars, empty values and plain text", () => {
    expect(squeeze(view(0).container.querySelector("pre")?.textContent)).toBe("0");
    cleanup();
    expect(squeeze(view(false).container.querySelector("pre")?.textContent)).toBe("false");
    cleanup();
    expect(view("").container.querySelector("pre")?.textContent).toBe("");
    cleanup();
    expect(view("plain text, not JSON").container.querySelector("pre")?.textContent).toBe("plain text, not JSON");
    cleanup();
    expect(view(null).q("json-empty")[0]?.textContent).toContain("no input");
  });
});

describe("JsonView: a payload with very many entries", () => {
  // 917 KB of JSON: under the 1 MB limit, so it is a tree.
  const numbers = Array.from({ length: 150_000 }, (_, index) => index % 10);

  it("never draws more than a few thousand lines, whatever is opened, and says that it stopped", () => {
    const started = performance.now();
    const { container, q } = view(numbers, { showAll: true });
    expect(performance.now() - started).toBeLessThan(3000);
    expect(container.querySelectorAll(".json-line")).toHaveLength(MAX_LINES);
    expect(q("json-stopped-note")[0]?.textContent).toContain("3,000 lines");
    expect(q("json-stopped-note")[0]?.textContent).toContain("Copy copies all");
    cleanup();
    // The same for one list opened by hand, and for many keys.
    expect(view({ list: numbers }, { toggled: ["input/list/*"] }).container.querySelectorAll(".json-line")).toHaveLength(MAX_LINES);
    cleanup();
    const wide = Object.fromEntries(numbers.slice(0, 20_000).map((_, index) => [`k${index}`, { a: index }]));
    expect(view(wide, { showAll: true }).container.querySelectorAll(".json-line")).toHaveLength(MAX_LINES);
    // Three drawings of 3,000 lines in the test's slow stand-in for a browser; the real one is timed in e2e/debug.spec.ts.
  }, 30_000);

  it("works the lines out quickly and without recursion", () => {
    const started = performance.now();
    expect(treeLines(numbers, "input", new Set(), true)).toMatchObject({ stopped: true });
    expect(treeLines(numbers, "input", new Set(), true).lines).toHaveLength(MAX_LINES);
    // Cut, it is the first hundred, the "show the other" line and the two brackets.
    expect(treeLines(numbers, "input", new Set(), false)).toMatchObject({ stopped: false });
    expect(treeLines(numbers, "input", new Set(), false).lines).toHaveLength(103);
    let deep: unknown = 1;
    for (let level = 0; level < 20_000; level += 1) deep = [deep];
    const open = new Set<string>();
    let path = "input";
    for (let level = 0; level < 20_000; level += 1) {
      open.add(path);
      path += "/0";
    }
    // Everything below the third level opened by hand: still bounded.
    expect(treeLines(deep, "input", open, true).lines.length).toBeLessThanOrEqual(MAX_LINES);
    expect(performance.now() - started).toBeLessThan(2000);
  });

  it("a tree that fits is drawn whole, with no note", () => {
    const { q, container } = view(Array.from({ length: 2000 }, (_, index) => index), { showAll: true });
    expect(container.querySelectorAll(".json-line")).toHaveLength(2002);
    expect(q("json-stopped-note")).toHaveLength(0);
  });
});

describe("JsonView: a payload over 1 MB", () => {
  it("shows only the first 64 KB, as text, with a note that gives the full size", () => {
    const value = { blob: "z".repeat(1_100_000) };
    const { container, q } = view(value);
    const shown = container.querySelector("pre")?.textContent ?? "";
    expect(new TextEncoder().encode(shown).length).toBe(HUGE_SHOWN_BYTES);
    expect(shown.startsWith('{\n  "blob": "zzz')).toBe(true);
    expect(q("json-huge-note")[0]?.textContent).toContain("1,100,011 bytes of JSON (1.0 MB)");
    expect(q("json-huge-note")[0]?.textContent).toContain("64.0 KB");
    expect(q("json-tree")).toHaveLength(0);
    expect(q("json-show-all")).toHaveLength(0);
  });

  it("does the same whatever 'show all' says, and for plain text", () => {
    const { container, q } = view("é".repeat(600_000), { showAll: true });
    expect(q("json-huge-note")).toHaveLength(1);
    expect(container.querySelector("pre")?.textContent).toBe("é".repeat(HUGE_SHOWN_BYTES / 2));
  });

  it("measures a text as its JSON, quotes included, like everything else", () => {
    // 1,048,575 characters are 1,048,577 bytes of JSON: over.
    expect(view("z".repeat(1_048_575)).q("json-huge-note")[0]?.textContent).toContain("1,048,577 bytes");
    cleanup();
    expect(view("z".repeat(1_048_574)).q("json-huge-note")).toHaveLength(0);
  });

  it("draws a payload of exactly 1 MB whole: the limit is 'over'", () => {
    // {"b":"..."} is 8 bytes of JSON around the text.
    const { q } = view({ b: "z".repeat(1_048_576 - 8) });
    expect(q("json-huge-note")).toHaveLength(0);
    expect(q("json-tree")).toHaveLength(1);
    cleanup();
    expect(view({ b: "z".repeat(1_048_576 - 7) }).q("json-huge-note")).toHaveLength(1);
  });
});

describe("AttributeTable", () => {
  const attributes = { customer: { tier: "enterprise", seats: 40 }, region: "eu" };
  const table = (filter: string) => {
    const result = render(<AttributeTable attributes={attributes} filter={filter} onFilter={() => undefined} />);
    const rows = [...result.container.querySelectorAll('[data-testid="attribute-row"]')].map((row) => [...row.querySelectorAll("td")].map((cell) => cell.textContent));
    return { ...result, rows, count: result.container.querySelector('[data-testid="attributes-count"]')?.textContent };
  };

  it("lists path, value and type of every attribute", () => {
    const { rows, count } = table("");
    expect(rows).toEqual([
      ["customer.tier", '"enterprise"', "string"],
      ["customer.seats", "40", "number"],
      ["region", '"eu"', "string"],
    ]);
    expect(count).toBe("3 attributes");
  });

  it("narrows the rows by the filter text and says how many are left", () => {
    const { rows, count } = table("customer");
    expect(rows.map((row) => row[0])).toEqual(["customer.tier", "customer.seats"]);
    expect(count).toBe("2 of 3 attributes");
  });

  it("says so when nothing matches, and when there are no attributes at all", () => {
    expect(table("zzz").container.querySelector('[data-testid="attributes-no-match"]')?.textContent).toContain("zzz");
    cleanup();
    const empty = render(<AttributeTable attributes={null} filter="" onFilter={() => undefined} />);
    expect(empty.container.querySelector('[data-testid="attributes-empty"]')).not.toBeNull();
  });
});
