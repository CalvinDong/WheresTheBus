import { describe, expect, it } from "vitest";
import { BANDS, NOT_ENOUGH_DATA, bandFor, formatDelay, formatHour } from "./delay";

describe("bandFor", () => {
  it("uses the same thresholds as the GeoJSON export", () => {
    expect(bandFor(-15, true)).toBe(BANDS[0]);
    expect(bandFor(0, true)).toBe(BANDS[0]);
    expect(bandFor(1, true)).toBe(BANDS[1]);
    expect(bandFor(30, true)).toBe(BANDS[1]);
    expect(bandFor(31, true)).toBe(BANDS[2]);
    expect(bandFor(60, true)).toBe(BANDS[2]);
    expect(bandFor(61, true)).toBe(BANDS[3]);
    expect(BANDS.map((b) => b.colour)).toEqual(["#2e7d32", "#f9a825", "#ef6c00", "#c62828"]);
  });

  it("greys out stretches without enough samples, however large the delay", () => {
    expect(bandFor(400, false)).toBe(NOT_ENOUGH_DATA);
    expect(bandFor(null, true)).toBe(NOT_ENOUGH_DATA);
  });
});

describe("formatting", () => {
  it("shows signed delays in minutes and seconds", () => {
    expect(formatDelay(83)).toBe("+1 min 23 s");
    expect(formatDelay(-45)).toBe("−45 s");
    expect(formatDelay(0)).toBe("0 s");
    expect(formatDelay(59.6)).toBe("+1 min 0 s");
    expect(formatDelay(null)).toBe("—");
  });

  it("shows Sydney hours as 12-hour clock labels", () => {
    expect([0, 8, 12, 17].map(formatHour)).toEqual(["12am", "8am", "12pm", "5pm"]);
  });
});
