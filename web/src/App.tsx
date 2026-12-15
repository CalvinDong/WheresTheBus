import { useEffect, useMemo, useState } from "react";
import { getHotspots, getMeta, getRouteSegments, getRoutes } from "./api";
import DelayMap from "./components/DelayMap";
import { FilterControls, HotspotList, Legend, RoutePicker } from "./components/Sidebar";
import { formatDelay } from "./delay";
import type { Filters, Meta, RouteSummary, StretchCollection, StretchFeature } from "./types";

const DEFAULT_FILTERS: Filters = { dayType: "all", hour: null, minSamples: 3 };

/** Run an async load, ignoring its result if the inputs changed before it finished. */
function useLoad<T>(load: (() => Promise<T>) | null, deps: unknown[], onError: (e: unknown) => void) {
  const [value, setValue] = useState<T | null>(null);
  useEffect(() => {
    if (!load) {
      setValue(null);
      return;
    }
    let current = true;
    load().then((v) => current && setValue(v), (e) => current && onError(e));
    return () => {
      current = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);
  return value;
}

export default function App() {
  const [filters, setFilters] = useState<Filters>(DEFAULT_FILTERS);
  const [routeId, setRouteId] = useState<string | null>(null);
  const [focus, setFocus] = useState<[number, number][] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const report = (e: unknown) => setError(e instanceof Error ? e.message : String(e));

  const meta = useLoad<Meta>(getMeta, [], report);
  const routes = useLoad<RouteSummary[]>(getRoutes, [], report) ?? [];
  const hotspots = useLoad<StretchCollection>(() => getHotspots(filters), [filters], report);
  const segments = useLoad<StretchCollection>(
    routeId ? () => getRouteSegments(routeId, filters) : null, [routeId, filters], report);

  const route = routes.find((r) => r.routeId === routeId) ?? null;
  const worst = useMemo(() => {
    const measured = (segments?.features ?? []).filter((f) => f.properties.hasEnoughSamples);
    return measured.sort((a, b) => (b.properties.medianDelayAdded ?? 0) - (a.properties.medianDelayAdded ?? 0))[0];
  }, [segments]);

  const selectRoute = (id: string) => {
    setError(null);
    setFocus(null);
    setRouteId(id);
  };
  const selectHotspot = (h: StretchFeature) => {
    selectRoute(h.properties.routeId);
    setFocus(h.geometry.coordinates);
  };

  return (
    <div className="app">
      <aside className="sidebar">
        <header>
          <h1>Where's The Bus</h1>
          <p className="muted">
            Where Sydney buses lose time, stop to stop.{" "}
            {meta && (
              <>Data {meta.dataFrom ?? "?"} to {meta.dataTo ?? "?"} · {meta.observations.toLocaleString()} measurements.</>
            )}
          </p>
        </header>
        {error && <p role="alert" className="error">{error}</p>}
        <FilterControls filters={filters} onChange={setFilters} />
        <RoutePicker routes={routes} selected={routeId} onSelect={selectRoute} />
        {route && segments && (
          <section aria-label="Selected route">
            <h2>Route {route.shortName}</h2>
            <p>
              {segments.features.length} stretches,{" "}
              {segments.features.filter((f) => f.properties.hasEnoughSamples).length} with enough samples.
              {worst && (
                <> Worst: {worst.properties.fromStopName} → {worst.properties.toStopName}{" "}
                  ({formatDelay(worst.properties.medianDelayAdded)}).</>
              )}
            </p>
          </section>
        )}
        <HotspotList hotspots={hotspots?.features ?? []} onSelect={selectHotspot} />
        <Legend />
      </aside>
      <main>
        <DelayMap segments={segments} focus={focus} />
      </main>
    </div>
  );
}
