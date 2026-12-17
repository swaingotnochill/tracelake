// @vitest-environment happy-dom
import { act, cleanup, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useDebouncedText, useScrollPosition } from "./hooks";

const PAUSE_MS = 300;

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

/** A search box bound to a value "in the URL": commits write it, as the page does. */
function box(initial: string) {
  const commits: string[] = [];
  const view = renderHook(({ committed }) => useDebouncedText(committed, (value) => commits.push(value), PAUSE_MS), { initialProps: { committed: initial } });
  const type = (draft: string) => act(() => view.result.current[1](draft));
  const pause = (ms = PAUSE_MS) => act(() => vi.advanceTimersByTime(ms));
  /** What the page does after a commit: the URL changes and the hook sees the new value. */
  const urlFollows = () => view.rerender({ committed: commits[commits.length - 1] ?? initial });
  return { commits, view, type, pause, urlFollows, draft: () => view.result.current[0] };
}

describe("useDebouncedText", () => {
  it("commits once typing pauses, not on every keystroke", () => {
    const field = box("");
    field.type("r");
    field.pause(100);
    field.type("re");
    field.pause(100);
    field.type("ref");
    expect(field.commits).toEqual([]);
    field.pause();
    expect(field.commits).toEqual(["ref"]);
  });

  it("keeps a trailing space in the box while committing the trimmed text", () => {
    const field = box("");
    field.type("refund ");
    field.pause();
    field.urlFollows();
    expect(field.commits).toEqual(["refund"]);
    expect(field.draft()).toBe("refund ");
    // The next word joins after the space instead of being glued to the first.
    field.type("refund policy");
    field.pause();
    field.urlFollows();
    expect(field.commits).toEqual(["refund", "refund policy"]);
    expect(field.draft()).toBe("refund policy");
  });

  it("does not commit again when only spaces were added", () => {
    const field = box("refund");
    field.type("refund  ");
    field.pause();
    expect(field.commits).toEqual([]);
  });

  it("follows a change that came from outside, such as Back or Clear", () => {
    const field = box("refund");
    field.view.rerender({ committed: "" });
    expect(field.draft()).toBe("");
    field.pause();
    expect(field.commits).toEqual([]);
  });

  it("does not let a late answer from the URL overwrite newer typing", () => {
    const field = box("");
    field.type("ab");
    field.pause();
    field.type("abc");
    field.urlFollows();
    expect(field.draft()).toBe("abc");
    field.pause();
    expect(field.commits).toEqual(["ab", "abc"]);
  });
});

describe("useScrollPosition", () => {
  const ROW_PX = 10;

  function list(position: number, ready = true) {
    const element = document.createElement("div");
    document.body.appendChild(element);
    const reported: number[] = [];
    const view = renderHook(({ at, isReady, key, box }) => useScrollPosition(isReady ? (box ?? element) : null, ROW_PX, at, (index) => reported.push(index), key), {
      initialProps: { at: position, isReady: ready, key: "a", box: undefined as HTMLElement | undefined },
    });
    const scrollTo = (top: number) =>
      act(() => {
        element.scrollTop = top;
        element.dispatchEvent(new Event("scroll"));
      });
    return { element, reported, view, scrollTo };
  }

  it("moves the list to the position in the URL once the rows are there", () => {
    const { element, view } = list(40, false);
    expect(element.scrollTop).toBe(0);
    view.rerender({ at: 40, isReady: true, key: "a", box: undefined });
    expect(element.scrollTop).toBe(400);
  });

  it("reports the first row shown after scrolling pauses, once", () => {
    const { reported, scrollTo } = list(0);
    scrollTo(120);
    scrollTo(254);
    expect(reported).toEqual([]);
    act(() => vi.advanceTimersByTime(200));
    expect(reported).toEqual([25]);
  });

  it("does not report or move when the list is already where the URL says", () => {
    const { element, reported, scrollTo, view } = list(0);
    scrollTo(254);
    act(() => vi.advanceTimersByTime(200));
    view.rerender({ at: 25, isReady: true, key: "a", box: undefined });
    // Not snapped to the row's edge: the list stays exactly where the user left it.
    expect(element.scrollTop).toBe(254);
    scrollTo(252);
    act(() => vi.advanceTimersByTime(200));
    expect(reported).toEqual([25]);
  });

  it("does not pull the list back when the URL catches up with a place it has already left", () => {
    const { element, reported, scrollTo, view } = list(0);
    scrollTo(100);
    act(() => vi.advanceTimersByTime(200));
    expect(reported).toEqual([10]);
    // The page moves the list on (a button brings a row into view) before the address says 10.
    act(() => {
      element.scrollTop = 500;
    });
    view.rerender({ at: 10, isReady: true, key: "a", box: undefined });
    expect(element.scrollTop).toBe(500);
    // A place the address names on its own (Back, a pasted link) is still applied.
    view.rerender({ at: 30, isReady: true, key: "a", box: undefined });
    expect(element.scrollTop).toBe(300);
    view.rerender({ at: 10, isReady: true, key: "a", box: undefined });
    expect(element.scrollTop).toBe(100);
  });

  it("follows a new scrolling box when the old one is replaced (an error shown in between)", () => {
    const { reported, view } = list(5);
    const replacement = document.createElement("div");
    document.body.appendChild(replacement);
    view.rerender({ at: 5, isReady: true, key: "a", box: replacement });
    // The new box is put where the URL says, and its scrolling is reported.
    expect(replacement.scrollTop).toBe(50);
    act(() => {
      replacement.scrollTop = 300;
      replacement.dispatchEvent(new Event("scroll"));
    });
    act(() => vi.advanceTimersByTime(200));
    expect(reported).toEqual([30]);
  });

  it("goes back to the top when the filters change", () => {
    const { element, view, scrollTo } = list(0);
    scrollTo(300);
    view.rerender({ at: 0, isReady: true, key: "b", box: undefined });
    expect(element.scrollTop).toBe(0);
  });
});
