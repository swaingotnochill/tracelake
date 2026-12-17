import { describe, expect, it } from "vitest";
import { formatZoom, parseZoom, place, preciseTime, rangeLabels, tickLabels, visibleStretch, zoomBetween } from "./zoom";

describe("the zoom in the address", () => {
  it("reads start..end in ms and refuses anything else", () => {
    expect(parseZoom("1200..3400")).toEqual({ start: 1200, end: 3400 });
    expect(parseZoom("0.25..1.5")).toEqual({ start: 0.25, end: 1.5 });
    expect(parseZoom("-5..10")).toEqual({ start: -5, end: 10 });
    for (const bad of ["", "..", "10..", "..10", "5..5", "10..5", "5..5.5", "a..b", "1e3..2e3", "1..2..3", 12, null, undefined, ["1..2"]]) expect(parseZoom(bad)).toBeUndefined();
  });

  it("rounds to about a thousandth of the width: whole ms over a second, at most three decimals", () => {
    expect(formatZoom({ start: 1234.5678, end: 60_000.4 })).toBe("1235..60000");
    expect(formatZoom({ start: 12.3456, end: 112.3456 })).toBe("12.3..112.3");
    expect(formatZoom({ start: 10.123456, end: 11.123456 })).toBe("10.123..11.123");
    expect(formatZoom({ start: 0, end: 5000 })).toBe("0..5000");
    expect(formatZoom({ start: -0.0001, end: 5000 })).toBe("0..5000");
    expect(parseZoom(formatZoom({ start: 3.5, end: 4.75 }))).toEqual({ start: 3.5, end: 4.75 });
  });

  it("a drag either way gives the same stretch, kept inside the trace and at least 1 ms long", () => {
    expect(zoomBetween(3000, 1000, 10_000)).toEqual({ start: 1000, end: 3000 });
    expect(zoomBetween(-500, 20_000, 10_000)).toEqual({ start: 0, end: 10_000 });
    expect(zoomBetween(500.2, 500.4, 10_000)).toEqual({ start: 499.8, end: 500.8 });
    expect(zoomBetween(9_999.9, 10_000, 10_000)).toEqual({ start: 9_999, end: 10_000 });
  });

  it("shows the part of the zoom inside the trace; none at all is the whole trace", () => {
    expect(visibleStretch(undefined, 10_000)).toBeUndefined();
    expect(visibleStretch({ start: 1000, end: 2000 }, 10_000)).toEqual({ start: 1000, end: 2000 });
    expect(visibleStretch({ start: 8000, end: 20_000 }, 10_000)).toEqual({ start: 8000, end: 10_000 });
    expect(visibleStretch({ start: -10, end: 20_000 }, 10_000)).toBeUndefined();
    expect(visibleStretch({ start: 11_000, end: 12_000 }, 10_000)).toBeUndefined();
  });

  it("labels the ruler so that no two ticks read the same, however deep the zoom", () => {
    const ticks = [0, 1 / 3, 2 / 3, 1];
    // Plain times while they differ.
    expect(tickLabels({ start: 0, end: 60_000 }, ticks)).toEqual(["0 ms", "20.0 s", "40.0 s", "1m 00s"]);
    // 1 ms at five hours into a 10-hour trace: the start written finely, the rest as time since it.
    const deep = tickLabels({ start: 5 * 3_600_000 - 0.5, end: 5 * 3_600_000 + 0.5 }, ticks);
    expect(deep).toEqual(["4h 59m 59.9995 s", "+0.3 ms", "+0.7 ms", "+1.0 ms"]);
    // A 1 ms zoom a few ms in.
    expect(tickLabels({ start: 5, end: 6 }, ticks)).toEqual(["5.0 ms", "+0.3 ms", "+0.7 ms", "+1.0 ms"]);
    expect(tickLabels({ start: 12_000, end: 12_003 }, ticks)).toEqual(["12.000 s", "+1 ms", "+2 ms", "+3 ms"]);
    for (const stretch of [{ start: 0, end: 1 }, { start: 7_200_000, end: 7_200_010 }, { start: 59_999, end: 60_001 }, { start: 3_599_999.5, end: 3_600_000.5 }]) {
      const labels = tickLabels(stretch, ticks);
      expect(new Set(labels).size, labels.join(" | ")).toBe(4);
      const [from, to] = rangeLabels(stretch);
      expect(from, `${from} to ${to}`).not.toBe(to);
    }
    expect(rangeLabels({ start: 5 * 3_600_000 - 0.5, end: 5 * 3_600_000 + 0.5 })).toEqual(["4h 59m 59.9995 s", "5h 00m 00.0005 s"]);
    expect(rangeLabels({ start: 1000, end: 2000 })).toEqual(["1.00 s", "2.00 s"]);
    // Rounded down past a minute, so it never reads "60.0 s".
    expect(preciseTime(119_999.99, 100)).toBe("1m 59.9 s");
    expect(preciseTime(125_000, 1000)).toBe("2m 05.0 s");
    expect(preciseTime(0.25, 0.01)).toBe("0.25 ms");
  });

  it("places a bar in the window, cut where it runs past an edge, or marked at the edge when it lies outside", () => {
    const window = { start: 1000, end: 2000 };
    expect(place(1250, 1500, window)).toEqual({ outside: null, left: 25, width: 25, cutStart: false, cutEnd: false });
    expect(place(500, 1500, window)).toEqual({ outside: null, left: 0, width: 50, cutStart: true, cutEnd: false });
    expect(place(1500, 2500, window)).toEqual({ outside: null, left: 50, width: 50, cutStart: false, cutEnd: true });
    expect(place(0, 3000, window)).toEqual({ outside: null, left: 0, width: 100, cutStart: true, cutEnd: true });
    expect(place(0, 900, window).outside).toBe("before");
    expect(place(0, 1000, window).outside).toBe("before");
    expect(place(2100, 2200, window).outside).toBe("after");
    // A span of no length on an edge is in the window.
    expect(place(1000, 1000, window).outside).toBeNull();
    expect(place(2000, 2000, window).outside).toBeNull();
  });
});
