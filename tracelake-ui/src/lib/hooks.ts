import { useEffect, useLayoutEffect, useRef, useState } from "react";

/** The current time, refreshed on an interval, for "3 min ago" labels. */
export function useNow(intervalMs: number): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), intervalMs);
    return () => window.clearInterval(timer);
  }, [intervalMs]);
  return now;
}

/**
 * A text field that follows `committed` (the value in the URL) but lets the
 * user type freely. `commit` is called with the trimmed text once typing
 * pauses, so the URL and the server are not hit on every keystroke. The box
 * itself keeps exactly what was typed, including a space before the next word.
 */
export function useDebouncedText(committed: string, commit: (value: string) => void, delayMs: number) {
  const [draft, setDraft] = useState(committed);
  /** The last value this field sent; a change of `committed` to anything else came from outside. */
  const lastSent = useRef(committed);
  const commitRef = useRef(commit);
  commitRef.current = commit;

  // The URL changed from outside (back button, pasted link, "Clear"): follow it.
  useEffect(() => {
    if (committed !== lastSent.current) {
      lastSent.current = committed;
      setDraft(committed);
    }
  }, [committed]);

  useEffect(() => {
    const value = draft.trim();
    if (value === lastSent.current) return;
    const timer = window.setTimeout(() => {
      lastSent.current = value;
      commitRef.current(value);
    }, delayMs);
    return () => window.clearTimeout(timer);
  }, [draft, delayMs]);

  return [draft, setDraft] as const;
}

/** Sets the browser tab's title while the page is shown. */
export function useTitle(title: string): void {
  useEffect(() => {
    document.title = title ? `${title} · TraceLake` : "TraceLake";
    return () => {
      document.title = "TraceLake";
    };
  }, [title]);
}

const SCROLL_PAUSE_MS = 150;

/**
 * Keeps how far a list of fixed-height rows is scrolled in step with `position`,
 * the index of the first row shown, which lives in the URL. The list moves to
 * `position` when it appears and whenever `position` or `resetKey` changes
 * (a pasted link, Back, new filters); `onChange` is called with the new index
 * once scrolling pauses. `element` is the scrolling box itself, null while it
 * is not in the page: when the box is replaced, the new one is followed.
 */
export function useScrollPosition(element: HTMLElement | null, rowPx: number, position: number, onChange: (index: number) => void, resetKey = ""): void {
  const onChangeRef = useRef(onChange);
  onChangeRef.current = onChange;
  const positionRef = useRef(position);
  positionRef.current = position;
  // The last index this hook reported itself. When the address catches up with it, the list is not
  // moved again: by then the user, or the page, may have scrolled on, and that newer place wins.
  const reportedRef = useRef<number | null>(null);

  // Whatever was reported is forgotten when the list is replaced, so its first position is applied.
  useLayoutEffect(() => {
    reportedRef.current = null;
  }, [element, resetKey]);
  useLayoutEffect(() => {
    if (!element) return;
    if (position === reportedRef.current) return;
    reportedRef.current = null;
    if (Math.round(element.scrollTop / rowPx) !== position) element.scrollTop = position * rowPx;
  }, [element, position, rowPx, resetKey]);

  useEffect(() => {
    if (!element) return;
    let timer: number | undefined;
    const report = () => {
      const index = Math.round(element.scrollTop / rowPx);
      if (index !== positionRef.current) {
        reportedRef.current = index;
        onChangeRef.current(index);
      }
    };
    const onScroll = () => {
      window.clearTimeout(timer);
      timer = window.setTimeout(report, SCROLL_PAUSE_MS);
    };
    element.addEventListener("scroll", onScroll, { passive: true });
    return () => {
      window.clearTimeout(timer);
      element.removeEventListener("scroll", onScroll);
    };
  }, [element, rowPx]);
}

/** The window's inner size, refreshed on resize. */
export function useWindowSize(): { width: number; height: number } {
  const [size, setSize] = useState(() => ({ width: window.innerWidth, height: window.innerHeight }));
  useEffect(() => {
    const onResize = () => setSize({ width: window.innerWidth, height: window.innerHeight });
    window.addEventListener("resize", onResize);
    return () => window.removeEventListener("resize", onResize);
  }, []);
  return size;
}

/** Whether a media query matches, kept up to date. */
export function useMediaQuery(query: string): boolean {
  const [matches, setMatches] = useState(() => window.matchMedia(query).matches);
  useEffect(() => {
    const list = window.matchMedia(query);
    const onChange = () => setMatches(list.matches);
    list.addEventListener("change", onChange);
    setMatches(list.matches);
    return () => list.removeEventListener("change", onChange);
  }, [query]);
  return matches;
}
