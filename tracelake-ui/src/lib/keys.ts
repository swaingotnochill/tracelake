// Single-key shortcuts of the pages (j, k, e, s, 0, /, Enter, Esc, ↑, ↓):
// which key a press is, and when a press is not meant for the page.

import { useEffect, useRef } from "react";

/** Inputs that take no typing: letters, Enter, Esc and the up and down arrows pressed on them are the page's (Space still ticks a box). */
const NOT_TYPED = new Set(["checkbox", "button", "submit", "reset", "image", "file", "color"]);

/** Whether a key press belongs to a field the user is typing into (or moving within, as with radio buttons and sliders). */
export function isTyping(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  if (target instanceof HTMLInputElement) return !NOT_TYPED.has(target.type);
  return target.isContentEditable || target instanceof HTMLTextAreaElement || target instanceof HTMLSelectElement;
}

/** Whether Enter on this element already does something of its own: follows a link, presses a button, opens a summary. */
export function hasOwnEnter(target: EventTarget | null): boolean {
  if (!(target instanceof Element)) return false;
  return target.closest("a[href], button, summary, [role='button'], [role='tab'], [role='link'], input[type='button'], input[type='submit'], input[type='reset'], input[type='image'], input[type='file']") !== null;
}

/** An open modal dialog, popup menu or list (such as the Keys list) holds the page's keys back. */
function somethingOpen(): boolean {
  return document.querySelector("dialog[open], .popover, details.popup[open]") !== null;
}

/**
 * The page's name for a key press: the key's own text in lower case for a
 * single character ("j", "/", "0"), so Caps Lock does not matter; otherwise
 * the key's name ("Enter", "Escape", "ArrowDown"). Undefined for a press
 * that is not the page's: with Ctrl, Alt or Meta, while typing in a text box,
 * while a dialog or menu is open, or taken already by what has the focus.
 */
export function pageKey(event: KeyboardEvent): string | undefined {
  if (event.defaultPrevented || event.ctrlKey || event.metaKey || event.altKey || event.isComposing) return undefined;
  if (isTyping(event.target) || somethingOpen()) return undefined;
  if (event.key === "Enter" && hasOwnEnter(event.target)) return undefined;
  return event.key.length === 1 ? event.key.toLowerCase() : event.key;
}

/**
 * Escape first closes an open "details" popup (such as the Keys list);
 * says whether it did, in which case the press is used up.
 */
export function closeOpenPopup(): boolean {
  const open = document.querySelector<HTMLDetailsElement>("details[open].popup");
  if (!open) return false;
  open.open = false;
  // The focus leaves the list's button too, so that Enter is the page's again (on the button it would reopen the list).
  if (document.activeElement instanceof HTMLElement && open.contains(document.activeElement)) document.activeElement.blur();
  return true;
}

/**
 * Single-key shortcuts for a page, by the names `pageKey` gives; the action
 * is told whether Shift is held. They stay out of the way of typing, of the
 * browser's own shortcuts and of open dialogs, menus and popup lists; Escape
 * closes an open popup list before it does anything else.
 */
export function useKeys(keys: Record<string, (shift: boolean) => void>): void {
  const latest = useRef(keys);
  latest.current = keys;
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      // Escape first closes an open popup list (the other keys are held back while it is open).
      if (event.key === "Escape" && !event.defaultPrevented && !isTyping(event.target) && closeOpenPopup()) {
        event.preventDefault();
        return;
      }
      const key = pageKey(event);
      if (key === undefined) return;
      const action = Object.hasOwn(latest.current, key) ? latest.current[key] : undefined;
      if (!action) return;
      event.preventDefault();
      action(event.shiftKey);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);
}

/** Moves the focus into a details panel (its open tab, else the panel itself) and brings it into view. */
export function focusPanel(panel: HTMLElement | null): boolean {
  if (!panel) return false;
  const target = panel.querySelector<HTMLElement>("[role='tab'][aria-selected='true']") ?? panel;
  target.focus();
  panel.scrollIntoView({ block: "nearest" });
  return document.activeElement === target;
}
