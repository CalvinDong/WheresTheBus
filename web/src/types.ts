// Shapes returned by the .NET API (api/WheresTheBus.Api/Data/Models.cs).

export type DayType = "all" | "weekday" | "saturday" | "sunday";

export interface Meta {
  exportedAt: string | null;
  dataFrom: string | null;
  dataTo: string | null;
  observations: number;
  routes: number;
  stretches: number;
}

export interface RouteSummary {
  routeId: string;
  shortName: string | null;
  longName: string | null;
  stretches: number;
  samples: number;
  worstMedianDelayAdded: number | null;
}

export interface StretchProperties {
  routeId: string;
  routeShortName: string | null;
  directionId: number;
  fromStopId: string;
  toStopId: string;
  fromStopName: string | null;
  toStopName: string | null;
  lengthM: number | null;
  samples: number;
  samplesBothPassed: number;
  medianDelayAdded: number | null;
  p90DelayAdded: number | null;
  meanDelayAdded: number | null;
  shareAddingOver60s: number | null;
  medianScheduledSeconds: number | null;
  medianActualSeconds: number | null;
  hasEnoughSamples: boolean;
}

export interface StretchFeature {
  type: "Feature";
  geometry: { type: "LineString"; coordinates: [number, number][] };
  properties: StretchProperties;
}

export interface StretchCollection {
  type: "FeatureCollection";
  features: StretchFeature[];
}

export interface Filters {
  dayType: DayType;
  hour: number | null; // Sydney time; null = all hours
  minSamples: number;
}
