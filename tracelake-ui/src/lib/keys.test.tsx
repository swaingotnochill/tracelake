// @vitest-environment happy-dom
import { cleanup, renderHook } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { closeOpenPopup, focusPanel, hasOwnEnter, pageKey, useKeys } from "./keys";

afterEach(() => {
  cleanup();
  document.body.innerHTML = "";
});

/** A key press on `target`, as the browser sends it. */
function press(target: EventTarget, key: string, init: KeyboardEventInit = {}): KeyboardEvent {
  const event = new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true, ...init });
  target.dispatchEvent(event);
  return event;
}

function element<T extends HTMLElement>(html: string): T {
  const holder = document.createElement("div");
  holder.innerHTML = html;
  document.body.append(holder);
  return holder.firstElementChild as T;
}

describe("pageKey", () => {
  const keyOf = (key: string, init: KeyboardEventInit = {}, target: HTMLElement = document.body) => {
    let seen: string | undefined = "(not seen)";
    const listener = (event: KeyboardEvent) => {
      seen = pageKey(event);
    };
    window.addEventListener("keydown", listener);
    press(target, key, init);
    window.removeEventListener("keydown", listener);
    return seen;
  };

  it("names a letter in lower case, so Caps Lock does not matter, and other keys by their name", () => {
    expect(keyOf("j")).toBe("j");
    expect(keyOf("J")).toBe("j");
    expect(keyOf("S", { shiftKey: true })).toBe("s");
    expect(keyOf("0")).toBe("0");
    expect(keyOf("Enter")).toBe("Enter");
    expect(keyOf("Escape")).toBe("Escape");
    expect(keyOf("ArrowDown")).toBe("ArrowDown");
  });

  it("leaves presses with Ctrl, Alt or Meta to the browser", () => {
    expect(keyOf("j", { ctrlKey: true })).toBeUndefined();
    expect(keyOf("s", { altKey: true })).toBeUndefined();
    expect(keyOf("Enter", { metaKey: true })).toBeUndefined();
  });

  it("leaves typing alone: text boxes, text areas, selects and editable text", () => {
    expect(keyOf("s", {}, element("<input type='search' />"))).toBeUndefined();
    expect(keyOf("Escape", {}, element("<textarea></textarea>"))).toBeUndefined();
    expect(keyOf("ArrowDown", {}, element("<select><option>a</option></select>"))).toBeUndefined();
    expect(keyOf("j", {}, element("<div contenteditable='true'>x</div>"))).toBeUndefined();
  });

  it("a tick box is not a text box: letters, Enter, Esc and the up and down arrows on it are the page's; radio buttons keep their arrows", () => {
    const box = element("<input type='checkbox' />");
    expect(keyOf("j", {}, box)).toBe("j");
    expect(keyOf("Enter", {}, box)).toBe("Enter");
    expect(keyOf("Escape", {}, box)).toBe("Escape");
    expect(keyOf("ArrowDown", {}, box)).toBe("ArrowDown");
    expect(keyOf("ArrowDown", {}, element("<input type='radio' />"))).toBeUndefined();
    expect(keyOf("Enter", {}, element("<input type='submit' />"))).toBeUndefined();
    expect(keyOf("j", {}, element("<input />"))).toBeUndefined();
  });

  it("leaves Enter to links, buttons and summaries, which have their own; other keys on them are the page's", () => {
    expect(keyOf("Enter", {}, element("<a href='/x'>x</a>"))).toBeUndefined();
    expect(keyOf("Enter", {}, element("<button><span id='inner'>x</span></button>").querySelector("span") as HTMLElement)).toBeUndefined();
    expect(keyOf("Enter", {}, element("<details><summary>Keys</summary></details>").querySelector("summary") as HTMLElement)).toBeUndefined();
    expect(keyOf("j", {}, element("<button>x</button>"))).toBe("j");
    expect(keyOf("Enter", {}, element("<div tabindex='0' role='tree'>rows</div>"))).toBe("Enter");
  });

  it("stays quiet while a dialog or a menu is open", () => {
    const dialog = element<HTMLDialogElement>("<dialog open><button>OK</button></dialog>");
    expect(keyOf("Escape")).toBeUndefined();
    dialog.remove();
    expect(keyOf("Escape")).toBe("Escape");
    element("<div class='popover'>menu</div>");
    expect(keyOf("j")).toBeUndefined();
  });

  it("is undefined for a press something else has already taken", () => {
    const box = element("<div tabindex='0'></div>");
    box.addEventListener("keydown", (event) => event.preventDefault());
    expect(keyOf("Escape", {}, box)).toBeUndefined();
  });
});

describe("hasOwnEnter", () => {
  it("is true inside links, buttons, summaries and tabs, false elsewhere", () => {
    expect(hasOwnEnter(element("<a href='/x'><b>x</b></a>").querySelector("b"))).toBe(true);
    expect(hasOwnEnter(element("<button role='tab'>Overview</button>"))).toBe(true);
    expect(hasOwnEnter(element("<div role='tree'></div>"))).toBe(false);
    expect(hasOwnEnter(element("<a>no href</a>"))).toBe(false);
    expect(hasOwnEnter(null)).toBe(false);
  });
});

describe("useKeys", () => {
  it("runs the action of a key, says whether Shift was held, and takes the press", () => {
    const calls: string[] = [];
    renderHook(() => useKeys({ e: (shift) => calls.push(shift ? "E" : "e"), Escape: () => calls.push("esc") }));
    const first = press(document.body, "e");
    press(document.body, "E", { shiftKey: true });
    press(document.body, "E");
    const other = press(document.body, "x");
    expect(calls).toEqual(["e", "E", "e"]);
    expect(first.defaultPrevented).toBe(true);
    expect(other.defaultPrevented).toBe(false);
  });

  it("Escape first closes an open popup list, and only the next Escape is the page's; the other keys wait while it is open", () => {
    const calls: string[] = [];
    renderHook(() => useKeys({ Escape: () => calls.push("back"), j: () => calls.push("j") }));
    const details = element<HTMLDetailsElement>("<details class='popup' open><summary>Keys</summary><p>j next</p></details>");
    press(document.body, "j");
    expect(calls).toEqual([]);
    press(document.body, "Escape");
    expect(details.open).toBe(false);
    expect(calls).toEqual([]);
    press(document.body, "j");
    press(document.body, "Escape");
    expect(calls).toEqual(["j", "back"]);
    expect(closeOpenPopup()).toBe(false);
  });
});

describe("focusPanel", () => {
  it("puts the focus on the panel's open tab, or on the panel itself", () => {
    const panel = element("<aside tabindex='-1'><button role='tab' aria-selected='false'>A</button><button role='tab' aria-selected='true'>B</button></aside>");
    expect(focusPanel(panel)).toBe(true);
    expect(document.activeElement?.textContent).toBe("B");
    const plain = element("<aside tabindex='-1'>text</aside>");
    expect(focusPanel(plain)).toBe(true);
    expect(document.activeElement).toBe(plain);
    expect(focusPanel(null)).toBe(false);
  });
});
