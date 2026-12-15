import { act, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

// MapLibre needs WebGL, which jsdom lacks: stand in for its classes and record what
// DelayMap asks of it.
const maplibre = vi.hoisted(() => {
  const handlers: Record<string, (event: unknown) => void> = {};
  return {
    handlers,
    setWorkerUrl: vi.fn(),
    Map: vi.fn(function (this: Record<string, unknown>) {
      this.on = (type: string, ...rest: unknown[]) => {
        handlers[type] = rest[rest.length - 1] as (event: unknown) => void;
      };
      this.addControl = vi.fn();
      this.remove = vi.fn();
    }),
  };
});
vi.mock("maplibre-gl", () => ({
  Map: maplibre.Map,
  NavigationControl: vi.fn(),
  Popup: vi.fn(),
  setWorkerUrl: maplibre.setWorkerUrl,
}));

const { default: DelayMap } = await import("./DelayMap");
// Captured now: Vitest clears mock history before each test, and loading the module is
// exactly when the worker URL must be set (before any map exists).
const atImport = {
  workerUrls: maplibre.setWorkerUrl.mock.calls.map((c) => c[0] as string),
  mapsCreated: maplibre.Map.mock.calls.length,
};

describe("DelayMap", () => {
  it("points MapLibre at its worker file before creating a map", () => {
    // Regression: without this the worker 404s under Vite and the map stays blank.
    expect(atImport.workerUrls).toHaveLength(1);
    expect(atImport.workerUrls[0]).toMatch(/maplibre-gl-worker\.mjs/);
    expect(atImport.mapsCreated).toBe(0);
    render(<DelayMap segments={null} focus={null} />);
    expect(maplibre.Map).toHaveBeenCalledTimes(1);
  });

  it("shows map errors instead of a silent blank map, and lets them be dismissed", async () => {
    const user = userEvent.setup();
    render(<DelayMap segments={null} focus={null} />);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    act(() => maplibre.handlers.error({ error: new Error("Worker failed to load.") }));
    expect(screen.getByRole("alert")).toHaveTextContent("Map problem: Worker failed to load.");
    await user.click(screen.getByRole("button", { name: "Dismiss map error" }));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });
});
