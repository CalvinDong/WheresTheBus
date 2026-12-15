import {
  type GeoJSONSource,
  type LngLatBoundsLike,
  Map as MapLibreMap,
  NavigationControl,
  Popup,
  setWorkerUrl,
} from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// MapLibre looks for its worker next to its own module, which is wrong once Vite has
// pre-bundled it (dev) or bundled it (build). Importing the file with ?url makes Vite
// serve it in dev and emit it in the build, and gives us its real address.
import maplibreWorkerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import { useEffect, useRef, useState } from "react";
import { bandFor, formatDelay } from "../delay";
import type { StretchCollection, StretchFeature } from "../types";

// Free vector basemap, no API key: https://openfreemap.org
const BASEMAP = "https://tiles.openfreemap.org/styles/positron";
const SYDNEY: [number, number] = [151.2093, -33.8688];

setWorkerUrl(maplibreWorkerUrl); // must run before the first map is created
const EMPTY: StretchCollection = { type: "FeatureCollection", features: [] };

interface Props {
  segments: StretchCollection | null;
  /** Coordinates to zoom to (a hotspot); otherwise the map fits the route. */
  focus: [number, number][] | null;
}

function withColours(collection: StretchCollection) {
  return {
    ...collection,
    features: collection.features.map((f) => ({
      ...f,
      properties: { ...f.properties, colour: bandFor(f.properties.medianDelayAdded, f.properties.hasEnoughSamples).colour },
    })),
  };
}

function bounds(coordinates: [number, number][]): LngLatBoundsLike | null {
  if (coordinates.length === 0) return null;
  const lons = coordinates.map((c) => c[0]);
  const lats = coordinates.map((c) => c[1]);
  return [Math.min(...lons), Math.min(...lats), Math.max(...lons), Math.max(...lats)];
}

function popupHtml(p: StretchFeature["properties"]): string {
  const escape = (s: string | null) => (s ?? "").replace(/[&<>"]/g, (c) => `&#${c.charCodeAt(0)};`);
  const rows = p.samples === 0
    ? "<div>No measurements for this filter yet.</div>"
    : `<div>Median delay added: <b>${formatDelay(p.medianDelayAdded)}</b></div>
       <div>90th percentile: ${formatDelay(p.p90DelayAdded)}</div>
       <div>${p.samples} samples (${p.samplesBothPassed} with passed reports at both ends)</div>
       ${p.hasEnoughSamples ? "" : "<div><i>Too few samples to colour</i></div>"}`;
  return `<div class="popup"><b>${escape(p.routeShortName)}</b> ${escape(p.fromStopName)} → ${escape(p.toStopName)}${rows}</div>`;
}

export default function DelayMap({ segments, focus }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<MapLibreMap | null>(null);
  const ready = useRef(false);
  const pending = useRef<() => void>(() => {});
  const [mapError, setMapError] = useState<string | null>(null);

  useEffect(() => {
    if (!container.current) return;
    const m = new MapLibreMap({ container: container.current, style: BASEMAP, center: SYDNEY, zoom: 10 });
    m.addControl(new NavigationControl(), "top-right");
    // Style, tile or worker failures otherwise leave a silent blank map.
    m.on("error", (e) => setMapError(e.error?.message ?? "Unknown map error"));
    m.on("load", () => {
      m.addSource("stretches", { type: "geojson", data: EMPTY });
      m.addLayer({
        id: "stretches",
        type: "line",
        source: "stretches",
        layout: { "line-cap": "round", "line-join": "round" },
        paint: { "line-color": ["get", "colour"], "line-width": ["interpolate", ["linear"], ["zoom"], 10, 3, 15, 8] },
      });
      m.on("click", "stretches", (e) => {
        const feature = e.features?.[0];
        if (!feature) return;
        new Popup().setLngLat(e.lngLat).setHTML(popupHtml(feature.properties as StretchFeature["properties"])).addTo(m);
      });
      m.on("mouseenter", "stretches", () => (m.getCanvas().style.cursor = "pointer"));
      m.on("mouseleave", "stretches", () => (m.getCanvas().style.cursor = ""));
      ready.current = true;
      pending.current();
    });
    map.current = m;
    return () => {
      ready.current = false;
      m.remove();
    };
  }, []);

  useEffect(() => {
    const draw = () => {
      const m = map.current;
      if (!m) return;
      (m.getSource("stretches") as GeoJSONSource).setData(withColours(segments ?? EMPTY) as never);
      const target = bounds(focus ?? (segments?.features.flatMap((f) => f.geometry.coordinates) ?? []));
      if (target) m.fitBounds(target, { padding: 60, maxZoom: 16, duration: 600 });
    };
    if (ready.current) draw();
    else pending.current = draw;
  }, [segments, focus]);

  return (
    <>
      <div ref={container} className="map" data-testid="delay-map" />
      {mapError && (
        <div role="alert" className="map-error">
          Map problem: {mapError}
          <button aria-label="Dismiss map error" onClick={() => setMapError(null)}>×</button>
        </div>
      )}
    </>
  );
}
