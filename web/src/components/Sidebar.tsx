import { useMemo, useState } from "react";
import { BANDS, NOT_ENOUGH_DATA, formatDelay, formatHour } from "../delay";
import type { DayType, Filters, RouteSummary, StretchFeature } from "../types";

const MAX_LISTED = 50;

export function RoutePicker({ routes, selected, onSelect }: {
  routes: RouteSummary[];
  selected: string | null;
  onSelect: (routeId: string) => void;
}) {
  const [search, setSearch] = useState("");
  const matches = useMemo(() => {
    const term = search.trim().toLowerCase();
    const found = term
      ? routes.filter((r) => `${r.shortName ?? ""} ${r.longName ?? ""}`.toLowerCase().includes(term))
      : [...routes].sort((a, b) => b.samples - a.samples); // most measured first
    return found.slice(0, MAX_LISTED);
  }, [routes, search]);

  return (
    <section>
      <h2>Route</h2>
      <input
        type="search"
        placeholder="Search route number or name"
        aria-label="Search routes"
        value={search}
        onChange={(e) => setSearch(e.target.value)}
      />
      <ul className="list" aria-label="Routes">
        {matches.map((r) => (
          <li key={r.routeId}>
            <button className={r.routeId === selected ? "selected" : ""} onClick={() => onSelect(r.routeId)}>
              <b>{r.shortName ?? r.routeId}</b> {r.longName}
              <span className="muted"> · {r.samples} samples</span>
            </button>
          </li>
        ))}
      </ul>
    </section>
  );
}

export function FilterControls({ filters, onChange }: { filters: Filters; onChange: (f: Filters) => void }) {
  return (
    <section className="filters">
      <h2>When</h2>
      <label>
        Day
        <select value={filters.dayType} onChange={(e) => onChange({ ...filters, dayType: e.target.value as DayType })}>
          <option value="all">All days</option>
          <option value="weekday">Weekdays</option>
          <option value="saturday">Saturday</option>
          <option value="sunday">Sunday</option>
        </select>
      </label>
      <label>
        Hour (Sydney)
        <select
          value={filters.hour ?? ""}
          onChange={(e) => onChange({ ...filters, hour: e.target.value === "" ? null : Number(e.target.value) })}
        >
          <option value="">All hours</option>
          {Array.from({ length: 24 }, (_, h) => (
            <option key={h} value={h}>{formatHour(h)}</option>
          ))}
        </select>
      </label>
      <label>
        Min samples
        <input
          type="number"
          min={1}
          max={1000}
          value={filters.minSamples}
          onChange={(e) => {
            const n = Number(e.target.value);
            if (Number.isInteger(n) && n >= 1) onChange({ ...filters, minSamples: n });
          }}
        />
      </label>
    </section>
  );
}

export function Legend() {
  return (
    <section>
      <h2>Median delay added per stretch</h2>
      <ul className="legend">
        {[...BANDS, NOT_ENOUGH_DATA].map((b) => (
          <li key={b.label}>
            <span className="swatch" style={{ background: b.colour }} /> {b.label}
          </li>
        ))}
      </ul>
    </section>
  );
}

export function HotspotList({ hotspots, onSelect }: {
  hotspots: StretchFeature[];
  onSelect: (hotspot: StretchFeature) => void;
}) {
  return (
    <section>
      <h2>Worst stretches</h2>
      {hotspots.length === 0 ? (
        <p className="muted">No stretches with enough samples for this filter.</p>
      ) : (
        <ol className="list" aria-label="Hotspots">
          {hotspots.map((h) => {
            const p = h.properties;
            return (
              <li key={`${p.routeId}-${p.directionId}-${p.fromStopId}-${p.toStopId}`}>
                <button onClick={() => onSelect(h)}>
                  <b>{p.routeShortName}</b> {p.fromStopName} → {p.toStopName}{" "}
                  <span className="delay">{formatDelay(p.medianDelayAdded)}</span>
                  <span className="muted"> · {p.samples} samples</span>
                </button>
              </li>
            );
          })}
        </ol>
      )}
    </section>
  );
}
