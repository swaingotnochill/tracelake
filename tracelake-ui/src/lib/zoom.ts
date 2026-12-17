// The waterfall's zoom: a stretch of the trace's time, kept in the address as
// "<start>..<end>", both in ms after the trace's start. Pure functions.

import { duration } from "./format";

/** The shortest stretch one can zoom into: span times are whole milliseconds. */
export const MIN_ZOOM_MS = 1;

export interface Zoom {
  /** Ms after the trace's start. */
  start: number;
  end: number;
}

const ZOOM = /^(-?\d+(?:\.\d+)?)\.\.(-?\d+(?:\.\d+)?)$/;

/** Reads "start..end" from the address; undefined when it is not that, or shorter than the shortest zoom. */
export function parseZoom(value: unknown): Zoom | undefined {
  const match = typeof value === "string" ? ZOOM.exec(value) : null;
  if (!match) return undefined;
  const start = Number(match[1]);
  const end = Number(match[2]);
  return Number.isFinite(start) && Number.isFinite(end) && end - start >= MIN_ZOOM_MS ? { start, end } : undefined;
}

/**
 * Writes a zoom for the address, rounded to about a thousandth of its width
 * (whole ms for anything over a second, at most three decimals), so links stay short.
 */
export function formatZoom(zoom: Zoom): string {
  const width = zoom.end - zoom.start;
  const decimals = Math.min(3, Math.max(0, Math.ceil(-Math.log10(width / 1000))));
  const round = (value: number) => {
    const written = value.toFixed(decimals);
    return written.includes(".") ? written.replace(/\.?0+$/, "") : written;
  };
  const fixed = (value: string) => (value === "-0" ? "0" : value);
  return `${fixed(round(zoom.start))}..${fixed(round(zoom.end))}`;
}

/**
 * The stretch a drag from one point to another asks for, in ms after the
 * trace's start, kept inside the trace and at least MIN_ZOOM_MS long.
 */
export function zoomBetween(from: number, to: number, totalMs: number): Zoom {
  let start = Math.max(0, Math.min(from, to));
  let end = Math.min(totalMs, Math.max(from, to));
  if (end - start < MIN_ZOOM_MS) {
    const middle = (start + end) / 2;
    start = Math.max(0, Math.min(totalMs - MIN_ZOOM_MS, middle - MIN_ZOOM_MS / 2));
    end = start + MIN_ZOOM_MS;
  }
  return parseZoom(formatZoom({ start, end })) ?? { start, end };
}

/**
 * The stretch the waterfall shows for a zoom from the address: the part of it
 * inside the trace. Undefined (the whole trace) without a zoom, or when the
 * zoom covers the whole trace, or lies outside it.
 */
export function visibleStretch(zoom: Zoom | undefined, totalMs: number): Zoom | undefined {
  if (!zoom) return undefined;
  const start = Math.max(0, zoom.start);
  const end = Math.min(totalMs, zoom.end);
  if (end - start < MIN_ZOOM_MS || (start <= 0 && end >= totalMs)) return undefined;
  return { start, end };
}

/** Where a bar from `start` to `end` (ms after the trace's start) is drawn in a window, as percentages, and which ends are cut off. */
export interface Placement {
  /** The whole bar lies before or after the window: it is not drawn, only marked at that edge. */
  outside: "before" | "after" | null;
  left: number;
  width: number;
  cutStart: boolean;
  cutEnd: boolean;
}

export function place(start: number, end: number, window: Zoom): Placement {
  const width = window.end - window.start;
  if (end < window.start || (end === window.start && end > start)) return { outside: "before", left: 0, width: 0, cutStart: true, cutEnd: true };
  if (start > window.end) return { outside: "after", left: 100, width: 0, cutStart: true, cutEnd: true };
  const from = Math.max(start, window.start);
  const to = Math.min(end, window.end);
  return { outside: null, left: ((from - window.start) / width) * 100, width: ((to - from) / width) * 100, cutStart: start < window.start, cutEnd: end > window.end };
}

const pad = (value: number, digits: number) => String(value).padStart(digits, "0");

/**
 * A time after the trace's start written finely enough to tell apart times
 * `resolution` ms apart: "0.33 ms", "12.3457 s", "4h 59m 59.9997 s".
 */
export function preciseTime(ms: number, resolution: number): string {
  const digits = (unitMs: number, least: number) => Math.min(6, Math.max(least, Math.ceil(-Math.log10(resolution / unitMs))));
  const sign = ms < 0 ? "-" : "";
  const value = Math.abs(ms);
  if (value < 1000) return `${sign}${value.toFixed(digits(1, 0))} ms`;
  const decimals = digits(1000, 1);
  if (value < 60_000) return `${sign}${(value / 1000).toFixed(decimals)} s`;
  // Whole minutes and hours, then the seconds with their decimals (rounded down, so 59.99996 s never reads 60.0000 s).
  const minutes = Math.floor(value / 60_000);
  const scale = 10 ** decimals;
  const seconds = Math.floor(((value - minutes * 60_000) / 1000) * scale) / scale;
  const secondsText = `${pad(Math.floor(seconds), 2)}.${pad(Math.round((seconds % 1) * scale), decimals)} s`;
  if (minutes < 60) return `${sign}${minutes}m ${secondsText}`;
  return `${sign}${Math.floor(minutes / 60)}h ${pad(minutes % 60, 2)}m ${secondsText}`;
}

/**
 * The labels of a ruler's ticks (shares of the stretch, first 0, last 1): times
 * after the trace's start as usual; when those would repeat (a deep zoom into a
 * long trace), the first tick's time written finely and the others as "+" the
 * time since it, so every label differs.
 */
export function tickLabels(stretch: Zoom, ticks: readonly number[]): string[] {
  const width = stretch.end - stretch.start;
  const plain = ticks.map((tick) => duration(stretch.start + width * tick));
  if (new Set(plain).size === plain.length) return plain;
  const step = width / Math.max(1, ticks.length - 1);
  return ticks.map((tick, index) => (index === 0 ? preciseTime(stretch.start + width * tick, step) : `+${preciseTime(width * tick, step)}`));
}

/** A stretch as "from" and "to", written as finely as the ruler's labels need. */
export function rangeLabels(stretch: Zoom): [string, string] {
  const from = duration(stretch.start);
  const to = duration(stretch.end);
  // Plain when the ruler's plain labels (thirds of the stretch) differ too: then they are fine enough.
  const thirds = [1 / 3, 2 / 3].map((share) => duration(stretch.start + (stretch.end - stretch.start) * share));
  if (new Set([from, ...thirds, to]).size === 4) return [from, to];
  const resolution = (stretch.end - stretch.start) / 3;
  return [preciseTime(stretch.start, resolution), preciseTime(stretch.end, resolution)];
}
