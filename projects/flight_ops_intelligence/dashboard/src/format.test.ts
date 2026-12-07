import { describe, expect, it, vi } from "vitest";
import { duration, eventStatus, isStale, number, percent, timestamp } from "./format";
import { queryString } from "./api";

describe("format and filter mapping", () => {
  it("formats explicit units and unknown values", () => {
    expect(number(null)).toBe("Unknown");
    expect(percent(97.25)).toBe("97.3%");
    expect(duration(1600)).toBe("1.6 s");
  });

  it("keeps UTC timestamps and detects stale records", () => {
    vi.setSystemTime(new Date("2026-07-30T12:20:00Z"));
    expect(timestamp("2026-07-30T12:15:00Z")).toContain("2026-07-30T12:15:00");
    expect(isStale("2026-07-30T12:00:00Z")).toBe(true);
  });

  it("maps statuses without inventing alert state", () => {
    vi.setSystemTime(new Date("2026-07-30T12:20:00Z"));
    expect(eventStatus({ event_time: "2026-07-30T12:19:00Z", weather_enrichment_required: true })).toBe("required");
    expect(eventStatus({ event_time: "2026-07-30T12:19:00Z", weather_enrichment_status: "TIMEOUT" })).toBe("failure");
  });

  it("encodes bounded filter state", () => {
    expect(queryString({ aircraft_id: "abc:1", airport_code: undefined })).toBe("aircraft_id=abc%3A1");
  });
});
