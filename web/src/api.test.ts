import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiError, filterQuery, getHotspots, getRouteSegments } from "./api";

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

afterEach(() => vi.unstubAllGlobals());

describe("filterQuery", () => {
  it("omits the hour for all hours and includes extras", () => {
    expect(filterQuery({ dayType: "all", hour: null, minSamples: 3 })).toBe("dayType=all&minSamples=3");
    expect(filterQuery({ dayType: "weekday", hour: 8, minSamples: 5 }, { limit: 10 })).toBe(
      "dayType=weekday&minSamples=5&hour=8&limit=10");
  });
});

describe("requests", () => {
  it("calls the segments and hotspots endpoints with the filters", async () => {
    const fetchMock = vi.fn(async (_url: string) => json(200, { type: "FeatureCollection", features: [] }));
    vi.stubGlobal("fetch", fetchMock);
    await getRouteSegments("2509_370", { dayType: "saturday", hour: 17, minSamples: 2 });
    await getHotspots({ dayType: "all", hour: null, minSamples: 3 }, 5);
    expect(fetchMock.mock.calls.map((c) => c[0])).toEqual([
      "/api/routes/2509_370/segments?dayType=saturday&minSamples=2&hour=17",
      "/api/hotspots?dayType=all&minSamples=3&limit=5",
    ]);
  });

  it("escapes route ids in the path", async () => {
    const fetchMock = vi.fn(async (_url: string) => json(200, { type: "FeatureCollection", features: [] }));
    vi.stubGlobal("fetch", fetchMock);
    await getRouteSegments("a/b c", { dayType: "all", hour: null, minSamples: 3 });
    expect(fetchMock.mock.calls[0][0]).toBe("/api/routes/a%2Fb%20c/segments?dayType=all&minSamples=3");
  });

  it("raises the API's problem detail, field errors, or status line", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => json(503, { title: "Unavailable", detail: "Run `python pipelines/run.py export`." })));
    await expect(getHotspots({ dayType: "all", hour: null, minSamples: 3 })).rejects.toEqual(
      new ApiError("Run `python pipelines/run.py export`.", 503));

    vi.stubGlobal("fetch", vi.fn(async () => json(400, { title: "Bad", errors: { hour: ["Must be 0-23."] } })));
    await expect(getHotspots({ dayType: "all", hour: 99, minSamples: 3 })).rejects.toMatchObject(
      { message: "Must be 0-23.", status: 400 });

    vi.stubGlobal("fetch", vi.fn(async () => new Response("oops", { status: 500, statusText: "Server Error" })));
    await expect(getHotspots({ dayType: "all", hour: null, minSamples: 3 })).rejects.toMatchObject(
      { message: "500 Server Error", status: 500 });
  });
});
