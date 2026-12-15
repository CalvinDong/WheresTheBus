// Colour bands for "delay added on a stretch". Same thresholds as the GeoJSON export
// (pipelines/wtb/gold.py colour()), so the map and the export agree.

export interface Band {
  label: string;
  colour: string;
}

export const NOT_ENOUGH_DATA: Band = { label: "Not enough data", colour: "#9e9e9e" };
export const BANDS: Band[] = [
  { label: "Keeps time or catches up (≤ 0 s)", colour: "#2e7d32" },
  { label: "Adds up to 30 s", colour: "#f9a825" },
  { label: "Adds 30–60 s", colour: "#ef6c00" },
  { label: "Adds over 60 s", colour: "#c62828" },
];

export function bandFor(medianDelayAdded: number | null, hasEnoughSamples: boolean): Band {
  if (!hasEnoughSamples || medianDelayAdded === null) {
    return NOT_ENOUGH_DATA;
  }
  if (medianDelayAdded <= 0) return BANDS[0];
  if (medianDelayAdded <= 30) return BANDS[1];
  if (medianDelayAdded <= 60) return BANDS[2];
  return BANDS[3];
}

/** "+1 min 23 s", "−45 s", "0 s"; em dash when unknown. */
export function formatDelay(seconds: number | null): string {
  if (seconds === null) return "—";
  const rounded = Math.round(seconds);
  const sign = rounded > 0 ? "+" : rounded < 0 ? "−" : "";
  const abs = Math.abs(rounded);
  const minutes = Math.floor(abs / 60);
  const rest = abs % 60;
  return minutes > 0 ? `${sign}${minutes} min ${rest} s` : `${sign}${abs} s`;
}

export function formatHour(hour: number): string {
  const suffix = hour < 12 ? "am" : "pm";
  const twelve = hour % 12 === 0 ? 12 : hour % 12;
  return `${twelve}${suffix}`;
}
