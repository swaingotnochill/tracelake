import { describe, expect, it } from "vitest";
import { bytes, compactCount, cost, duration, fromLocalInput, relativeTime, toLocalInput } from "./format";

describe("format", () => {
  it("shortens counts", () => {
    expect([0, 950, 1000, 1234, 9999, 112380, 3_400_000].map(compactCount)).toEqual(["0", "950", "1k", "1.2k", "10k", "112k", "3.4M"]);
  });

  it("formats durations", () => {
    expect([0, 850, 1234, 12345, 125000, 3_720_000].map(duration)).toEqual(["0 ms", "850 ms", "1.23 s", "12.3 s", "2m 05s", "1h 02m"]);
    expect(duration(null)).toBe("–");
  });

  it("formats relative times", () => {
    const now = Date.parse("2026-11-23T12:00:00Z");
    expect(relativeTime("2026-11-23T11:59:55Z", now)).toBe("just now");
    expect(relativeTime("2026-11-23T11:57:00Z", now)).toBe("3 min ago");
    expect(relativeTime("2026-11-22T11:00:00Z", now)).toBe("1 day ago");
    expect(relativeTime(null, now)).toBe("–");
    expect(relativeTime("2026-11-23T12:00:05Z", now)).toBe("just now");
  });

  it("formats costs and sizes", () => {
    expect([null, 0, 0.00037752, 0.0123, 1.5].map(cost)).toEqual(["–", "$0", "$0.000378", "$0.0123", "$1.50"]);
    expect([6e-7, 0.002, 0.00283, 0.0000546].map(cost)).toEqual(["$0.0000006", "$0.002", "$0.00283", "$0.0000546"]);
    expect([12, 2048, 3 * 1024 * 1024].map(bytes)).toEqual(["12 B", "2.0 KB", "3.0 MB"]);
  });

  it("round-trips datetime-local values", () => {
    const iso = fromLocalInput("2026-11-01T15:42");
    expect(iso).toBeDefined();
    expect(toLocalInput(iso)).toBe("2026-11-01T15:42");
    expect(fromLocalInput("")).toBeUndefined();
    expect(toLocalInput("garbage")).toBe("");
  });
});
