// Sizes of the panes the user can drag: the sidebar, and the detail panel of
// the trace page. They are a preference of this browser, kept in local
// storage, not part of the view in the URL.

import { useCallback, useSyncExternalStore } from "react";

export type PaneName = "sidebar" | "detail" | "detail-stacked" | "compare-detail";

export interface PaneLimits {
  /** The size before the user has dragged, from the window's size. */
  fallback: (windowSize: number) => number;
  min: number;
  /** A fraction of the window's width (or height for a stacked pane) the pane may not exceed. */
  maxFraction: number;
}

export const PANES: Record<PaneName, PaneLimits> = {
  sidebar: { fallback: (width) => (width <= 1100 ? 200 : width <= 1280 ? 224 : 270), min: 160, maxFraction: 0.5 },
  detail: { fallback: (width) => (width <= 1280 ? 340 : Math.min(470, Math.max(340, Math.round(width * 0.28)))), min: 280, maxFraction: 0.7 },
  "detail-stacked": { fallback: (height) => Math.round(height * 0.45), min: 120, maxFraction: 0.8 },
  // The selected pair's details on the comparison page, below the rows: a height.
  "compare-detail": { fallback: (height) => Math.round(height * 0.4), min: 120, maxFraction: 0.8 },
};

const STORAGE_KEY = "tracelake.panes";
const listeners = new Set<() => void>();
let sizes: Partial<Record<PaneName, number>> = read();

function read(): Partial<Record<PaneName, number>> {
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    const parsed: unknown = raw === null ? {} : JSON.parse(raw);
    const result: Partial<Record<PaneName, number>> = {};
    if (parsed && typeof parsed === "object") {
      for (const name of Object.keys(PANES) as PaneName[]) {
        const value = (parsed as Record<string, unknown>)[name];
        if (typeof value === "number" && Number.isFinite(value)) result[name] = value;
      }
    }
    return result;
  } catch {
    return {};
  }
}

function write(): void {
  try {
    window.localStorage.setItem(STORAGE_KEY, JSON.stringify(sizes));
  } catch {
    // Storage can be unavailable (private mode); the size then lasts until reload.
  }
  listeners.forEach((listener) => listener());
}

/** The largest size a pane may take right now, from the window's size. */
export function paneMax(name: PaneName, windowSize: number): number {
  return Math.max(PANES[name].min, Math.floor(windowSize * PANES[name].maxFraction));
}

export function clampPane(name: PaneName, size: number, windowSize: number): number {
  return Math.min(paneMax(name, windowSize), Math.max(PANES[name].min, Math.round(size)));
}

export const paneStore = {
  subscribe(listener: () => void): () => void {
    listeners.add(listener);
    return () => listeners.delete(listener);
  },
  get(name: PaneName, windowSize: number): number {
    return sizes[name] ?? PANES[name].fallback(windowSize);
  },
  set(name: PaneName, size: number): void {
    sizes = { ...sizes, [name]: size };
    write();
  },
  /** Back to the default size. */
  reset(name: PaneName): void {
    const { [name]: _dropped, ...rest } = sizes;
    sizes = rest;
    write();
  },
  /** For tests. */
  clear(): void {
    sizes = {};
    write();
  },
};

/** The pane's size in pixels, and a setter that clamps it to what the window allows. */
export function usePaneSize(name: PaneName, windowSize: number): [number, (size: number) => void, () => void] {
  const size = useSyncExternalStore(paneStore.subscribe, () => paneStore.get(name, windowSize));
  const set = useCallback((next: number) => paneStore.set(name, clampPane(name, next, windowSize)), [name, windowSize]);
  const reset = useCallback(() => paneStore.reset(name), [name]);
  return [clampPane(name, size, windowSize), set, reset];
}
