import type { Filters, Meta, RouteSummary, StretchCollection } from "./types";

/** An HTTP error from the API, with its problem-details message when there is one. */
export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

export function filterQuery(filters: Filters, extra: Record<string, number> = {}): string {
  const params = new URLSearchParams({ dayType: filters.dayType, minSamples: String(filters.minSamples) });
  if (filters.hour !== null) {
    params.set("hour", String(filters.hour));
  }
  for (const [key, value] of Object.entries(extra)) {
    params.set(key, String(value));
  }
  return params.toString();
}

async function getJson<T>(url: string): Promise<T> {
  const response = await fetch(url);
  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`.trim();
    try {
      const problem = await response.json();
      const fieldErrors = problem.errors ? Object.values(problem.errors).flat().join(" ") : "";
      message = problem.detail ?? (fieldErrors || problem.title || message);
    } catch {
      // not JSON: keep the status line
    }
    throw new ApiError(message, response.status);
  }
  return (await response.json()) as T;
}

export const getMeta = () => getJson<Meta>("/api/meta");

export const getRoutes = () => getJson<RouteSummary[]>("/api/routes");

export const getRouteSegments = (routeId: string, filters: Filters) =>
  getJson<StretchCollection>(`/api/routes/${encodeURIComponent(routeId)}/segments?${filterQuery(filters)}`);

export const getHotspots = (filters: Filters, limit = 20) =>
  getJson<StretchCollection>(`/api/hotspots?${filterQuery(filters, { limit })}`);
