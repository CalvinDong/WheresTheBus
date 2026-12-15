using System.Text.Json.Serialization;

namespace WheresTheBus.Api.Data;

/// <summary>When the serving data was exported and what it covers.</summary>
public sealed record Meta(
    string? ExportedAt,
    string? DataFrom,
    string? DataTo,
    long Observations,
    long Routes,
    long Stretches);

/// <summary>A route for the picker, with how much delay data it has.</summary>
public sealed record RouteSummary(
    string RouteId,
    string? ShortName,
    string? LongName,
    long Stretches,
    long Samples,
    double? WorstMedianDelayAdded);

/// <summary>Delay statistics for one stretch (null when there are no samples).</summary>
public sealed record StretchProperties(
    string RouteId,
    string? RouteShortName,
    int DirectionId,
    string FromStopId,
    string ToStopId,
    string? FromStopName,
    string? ToStopName,
    double? LengthM,
    long Samples,
    long SamplesBothPassed,
    double? MedianDelayAdded,
    double? P90DelayAdded,
    double? MeanDelayAdded,
    double? ShareAddingOver60s,
    double? MedianScheduledSeconds,
    double? MedianActualSeconds,
    bool HasEnoughSamples);

public sealed record LineString(double[][] Coordinates)
{
    public string Type => "LineString";
}

public sealed record Feature(LineString Geometry, StretchProperties Properties)
{
    public string Type => "Feature";
}

public sealed record FeatureCollection(IReadOnlyList<Feature> Features)
{
    public string Type => "FeatureCollection";
}

/// <summary>Which slice of segment_delay to read.</summary>
public sealed record DelayFilter(string DayType, int? Hour, int MinSamples);

/// <summary>Thrown when the serving database has not been exported yet.</summary>
public sealed class DataUnavailableException(string message) : Exception(message);
