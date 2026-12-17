// @vitest-environment happy-dom
import { cleanup, render } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { TraceRow } from "../api/types";
import { Highlighted, scoreOf, totalText } from "./ResultsTable";

afterEach(() => cleanup());

describe("totalText", () => {
  it("writes the total exactly, with a + past the server's count limit", () => {
    expect(totalText(1234, false)).toBe("1,234");
    expect(totalText(0, false)).toBe("0");
    expect(totalText(10_000, true)).toBe("10,000+");
    expect(totalText(10_000, false)).toBe("10,000");
  });
});

describe("scoreOf", () => {
  const row = { scores: [{ name: "a", min: 0.1, max: 0.4, count: 2 }, { name: "b", min: 0.7, max: 0.9, count: 1 }] } as TraceRow;

  it("is the chosen score's highest value, or the highest of any", () => {
    expect(scoreOf(row, "a")).toBe(0.4);
    expect(scoreOf(row, undefined)).toBe(0.9);
  });

  it("is null when the trace has no such score", () => {
    expect(scoreOf(row, "c")).toBeNull();
    expect(scoreOf({ scores: [] as TraceRow["scores"] } as TraceRow, undefined)).toBeNull();
  });
});

describe("Highlighted", () => {
  const marks = (container: HTMLElement) => [...container.querySelectorAll("mark")].map((mark) => mark.textContent);

  it("marks the matching words and keeps the text whole", () => {
    const { container } = render(<Highlighted text="Refund for order 7: refund issued" terms={["refund"]} />);
    expect(container.textContent).toBe("Refund for order 7: refund issued");
    expect(marks(container)).toEqual(["Refund", "refund"]);
  });

  it("draws the text as text, never as markup", () => {
    const { container } = render(<Highlighted text="<b>refund</b> <script>x</script>" terms={["refund"]} />);
    expect(container.querySelector("b, script")).toBeNull();
    expect(marks(container)).toEqual(["refund"]);
  });

  it("with focus, starts a long text shortly before its first match", () => {
    const text = `${"word ".repeat(30)}the refund was issued`;
    const { container } = render(<Highlighted text={text} terms={["refund"]} focus />);
    expect(container.textContent?.startsWith("…")).toBe(true);
    expect(container.textContent?.endsWith("the refund was issued")).toBe(true);
    expect((container.textContent ?? "").length).toBeLessThan(text.length);
    expect(marks(container)).toEqual(["refund"]);
  });

  it("without terms, or without a match, is the text itself", () => {
    expect(render(<Highlighted text="plain" terms={[]} />).container.innerHTML).toBe("plain");
    const { container } = render(<Highlighted text={"word ".repeat(40)} terms={["zzz"]} focus />);
    expect(container.textContent).toBe("word ".repeat(40));
  });
});
