import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";
import type { StretchCollection, StretchFeature } from "./types";

// MapLibre needs WebGL, which jsdom lacks: stand in a component that shows what it was given.
vi.mock("./components/DelayMap", () => ({
  default: ({ segments, focus }: { segments: StretchCollection | null; focus: unknown }) => (
    <div data-testid="delay-map">
      {segments ? `${segments.features.length} stretches drawn` : "no route"}
      {focus ? " (zoomed to hotspot)" : ""}
    </div>
  ),
}));

function stretch(routeId: string, shortName: string, from: string, to: string, median: number | null,
                 samples: number, enough: boolean): StretchFeature {
  return {
    type: "Feature",
    geometry: { type: "LineString", coordinates: [[151.2, -33.8], [151.21, -33.81]] },
    properties: {
      routeId, routeShortName: shortName, directionId: 0, fromStopId: from, toStopId: to,
      fromStopName: `Stop ${from}`, toStopName: `Stop ${to}`, lengthM: 300, samples, samplesBothPassed: 1,
      medianDelayAdded: median, p90DelayAdded: median, meanDelayAdded: median, shareAddingOver60s: 0,
      medianScheduledSeconds: 60, medianActualSeconds: 60, hasEnoughSamples: enough,
    },
  };
}

const collection = (features: StretchFeature[]): StretchCollection => ({ type: "FeatureCollection", features });
let requests: string[] = [];

function serve(overrides: Record<string, () => Response> = {}) {
  requests = [];
  vi.stubGlobal("fetch", vi.fn(async (url: string) => {
    requests.push(url);
    const path = url.split("?")[0];
    if (overrides[path]) return overrides[path]();
    const body =
      path === "/api/meta" ? { exportedAt: "x", dataFrom: "2026-12-15", dataTo: "2026-12-16", observations: 18156, routes: 2, stretches: 3 }
      : path === "/api/routes" ? [
          { routeId: "R370", shortName: "370", longName: "Coogee to Glebe Point", stretches: 2, samples: 169, worstMedianDelayAdded: 110 },
          { routeId: "R92", shortName: "92", longName: "Lake Haven to Toukley", stretches: 1, samples: 3, worstMedianDelayAdded: 183 },
        ]
      : path === "/api/hotspots" ? collection([stretch("R92", "92", "W", "B", 183, 3, true)])
      : path === "/api/routes/R370/segments" ? collection([
          stretch("R370", "370", "G", "C", 110, 3, true), stretch("R370", "370", "C", "V", 400, 1, false)])
      : path === "/api/routes/R92/segments" ? collection([stretch("R92", "92", "W", "B", 183, 3, true)])
      : null;
    return body === null ? new Response("not found", { status: 404 }) : Response.json(body);
  }));
}

beforeEach(() => serve());
afterEach(() => vi.unstubAllGlobals());

describe("App", () => {
  it("shows coverage, routes (most measured first) and network hotspots on load", async () => {
    render(<App />);
    expect(await screen.findByText(/Data 2026-12-15 to 2026-12-16 · 18,156 measurements/)).toBeInTheDocument();
    const routes = within(screen.getByRole("list", { name: "Routes" })).getAllByRole("button");
    expect(routes.map((b) => b.textContent)).toEqual([
      "370 Coogee to Glebe Point · 169 samples", "92 Lake Haven to Toukley · 3 samples"]);
    const hotspots = within(await screen.findByRole("list", { name: "Hotspots" })).getAllByRole("button");
    expect(hotspots[0]).toHaveTextContent("92 Stop W → Stop B +3 min 3 s · 3 samples");
    expect(screen.getByTestId("delay-map")).toHaveTextContent("no route");
  });

  it("searches routes and draws the chosen route with its worst well-sampled stretch", async () => {
    const user = userEvent.setup();
    render(<App />);
    await user.type(await screen.findByRole("searchbox", { name: "Search routes" }), "glebe");
    const routes = within(screen.getByRole("list", { name: "Routes" })).getAllByRole("button");
    expect(routes).toHaveLength(1);
    await user.click(routes[0]);

    expect(await screen.findByText("2 stretches drawn")).toBeInTheDocument();
    expect(requests).toContain("/api/routes/R370/segments?dayType=all&minSamples=3");
    // C->V adds more (+400 s) but has 1 sample, so G->C is the worst that counts.
    const summary = screen.getByRole("region", { name: "Selected route" });
    expect(summary).toHaveTextContent("2 stretches, 1 with enough samples. Worst: Stop G → Stop C (+1 min 50 s).");
  });

  it("refetches the route and hotspots when the filters change", async () => {
    const user = userEvent.setup();
    render(<App />);
    await user.click(await screen.findByRole("button", { name: /370 Coogee/ }));
    await screen.findByText("2 stretches drawn");
    await user.selectOptions(screen.getByLabelText("Day"), "weekday");
    await user.selectOptions(screen.getByLabelText("Hour (Sydney)"), "8");
    await waitFor(() => {
      expect(requests).toContain("/api/routes/R370/segments?dayType=weekday&minSamples=3&hour=8");
      expect(requests).toContain("/api/hotspots?dayType=weekday&minSamples=3&hour=8&limit=20");
    });
  });

  it("selecting a hotspot opens its route and zooms to the stretch", async () => {
    const user = userEvent.setup();
    render(<App />);
    const hotspot = within(await screen.findByRole("list", { name: "Hotspots" })).getByRole("button");
    await user.click(hotspot);
    expect(await screen.findByText("1 stretches drawn (zoomed to hotspot)")).toBeInTheDocument();
    expect(requests).toContain("/api/routes/R92/segments?dayType=all&minSamples=3");
  });

  it("shows the API's message when the data has not been exported", async () => {
    serve({
      "/api/routes": () => Response.json({ title: "Unavailable", detail: "Run `python pipelines/run.py export`." }, { status: 503 }),
    });
    render(<App />);
    expect(await screen.findByRole("alert")).toHaveTextContent("Run `python pipelines/run.py export`.");
  });
});
