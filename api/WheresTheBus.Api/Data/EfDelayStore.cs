using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace WheresTheBus.Api.Data;

/// <summary>Where the serving database written by <c>python pipelines/run.py export</c> lives.</summary>
public sealed record ServingDatabase(string Path);

/// <summary>
/// Reads the serving database with EF Core and LINQ. Request values reach SQLite only as
/// query parameters; EF Core generates the SQL text.
/// </summary>
public sealed class EfDelayStore(ServingDbContext db, ServingDatabase database, ILogger<EfDelayStore> logger)
    : IDelayStore
{
    /// <summary>Stretches with fewer samples than this do not count as a route's "worst".</summary>
    public const int WorstStretchMinSamples = 3;

    public Meta GetMeta()
    {
        EnsureExported();
        var values = db.Meta.ToDictionary(m => m.Key, m => m.Value);
        long Number(string key) => long.TryParse(values.GetValueOrDefault(key), out var n) ? n : 0;
        return new Meta(values.GetValueOrDefault("exported_at"), values.GetValueOrDefault("data_from"),
            values.GetValueOrDefault("data_to"), Number("observations"), Number("routes"), Number("stretches"));
    }

    public IReadOnlyList<RouteSummary> GetRoutes()
    {
        EnsureExported();
        var stretchCounts = db.SegmentGeometry
            .GroupBy(g => g.RouteId)
            .Select(g => new { RouteId = g.Key, Stretches = g.Count() });
        var delay = db.SegmentDelay
            .Where(d => d.DayType == "all" && d.Hour == null)
            .GroupBy(d => d.RouteId)
            .Select(g => new
            {
                RouteId = g.Key,
                Samples = g.Sum(d => d.Samples),
                Worst = g.Max(d => d.Samples >= WorstStretchMinSamples ? d.MedianDelayAdded : null),
            });
        var routes =
            from r in db.Routes
            join c in stretchCounts on r.RouteId equals c.RouteId // only routes with stretches to draw
            join d in delay on r.RouteId equals d.RouteId into delays
            from d in delays.DefaultIfEmpty()
            orderby r.ShortName, r.RouteId
            // Routes with no delay rows yet have no match: nullable casts turn that into 0 / null
            // (a `d == null` test is not translated and would read NULL into a long).
            select new RouteSummary(r.RouteId, r.ShortName, r.LongName, c.Stretches,
                (long?)d.Samples ?? 0, d.Worst);
        return routes.ToList();
    }

    public FeatureCollection? GetRouteSegments(string routeId, DelayFilter filter)
    {
        EnsureExported();
        var delays = Slice(filter).Where(d => d.RouteId == routeId);
        var rows =
            from g in db.SegmentGeometry
            where g.RouteId == routeId
            join d in delays
                on new { g.RouteId, g.DirectionId, g.FromStopId, g.ToStopId }
                equals new { d.RouteId, d.DirectionId, d.FromStopId, d.ToStopId } into matches
            from d in matches.DefaultIfEmpty()
            join r in db.Routes on g.RouteId equals r.RouteId into routes
            from r in routes.DefaultIfEmpty()
            orderby g.DirectionId, g.FromStopId, g.ToStopId
            // SegmentDelay is keyless, so EF cannot test `d == null` after the left join;
            // reading columns through nullable casts yields NULL when there is no match.
            select new StretchRow(g.RouteId, r.ShortName, g.DirectionId, g.FromStopId,
                g.ToStopId, g.FromStopName, g.ToStopName, g.LengthM, g.Coordinates,
                (long?)d.Samples ?? 0, (long?)d.SamplesBothPassed ?? 0,
                d.MedianDelayAdded, d.P90DelayAdded, d.MeanDelayAdded, d.ShareAddingOver60s,
                d.MedianScheduledSeconds, d.MedianActualSeconds);
        var features = rows.AsEnumerable().Select(row => ToFeature(row, filter.MinSamples)).ToList();
        if (features.Count == 0 && !db.Routes.Any(r => r.RouteId == routeId))
        {
            return null;
        }
        return new FeatureCollection(features);
    }

    public FeatureCollection GetHotspots(DelayFilter filter, int limit)
    {
        EnsureExported();
        var minSamples = filter.MinSamples;
        var rows = (
            from d in Slice(filter)
            where d.Samples >= minSamples && d.MedianDelayAdded != null
            join g in db.SegmentGeometry
                on new { d.RouteId, d.DirectionId, d.FromStopId, d.ToStopId }
                equals new { g.RouteId, g.DirectionId, g.FromStopId, g.ToStopId }
            join r in db.Routes on g.RouteId equals r.RouteId into routes
            from r in routes.DefaultIfEmpty()
            orderby d.MedianDelayAdded descending, d.Samples descending, g.RouteId
            select new StretchRow(g.RouteId, r.ShortName, g.DirectionId, g.FromStopId,
                g.ToStopId, g.FromStopName, g.ToStopName, g.LengthM, g.Coordinates, d.Samples,
                d.SamplesBothPassed, d.MedianDelayAdded, d.P90DelayAdded, d.MeanDelayAdded,
                d.ShareAddingOver60s, d.MedianScheduledSeconds, d.MedianActualSeconds)
        ).Take(limit);
        return new FeatureCollection(rows.AsEnumerable().Select(row => ToFeature(row, minSamples)).ToList());
    }

    /// <summary>segment_delay rows for one day type and hour (null hour = the all-hours rows).</summary>
    private IQueryable<SegmentDelay> Slice(DelayFilter filter)
    {
        var dayType = filter.DayType;
        var hour = filter.Hour;
        // EF Core gives `==` C# null semantics here, so a null hour matches the NULL rows.
        return db.SegmentDelay.Where(d => d.DayType == dayType && d.Hour == hour);
    }

    private void EnsureExported()
    {
        if (!File.Exists(database.Path))
        {
            // The path stays in the server log; clients only get the hint.
            logger.LogWarning("Serving database not found at {Path}", database.Path);
            throw new DataUnavailableException(
                "Delay data has not been exported yet. Run `python pipelines/run.py export`.");
        }
    }

    private sealed record StretchRow(
        string RouteId, string? RouteShortName, int DirectionId, string FromStopId, string ToStopId,
        string? FromStopName, string? ToStopName, double? LengthM, string Coordinates, long Samples,
        long SamplesBothPassed, double? MedianDelayAdded, double? P90DelayAdded, double? MeanDelayAdded,
        double? ShareAddingOver60s, double? MedianScheduledSeconds, double? MedianActualSeconds);

    private static Feature ToFeature(StretchRow row, int minSamples) =>
        new(new LineString(JsonSerializer.Deserialize<double[][]>(row.Coordinates) ?? []),
            new StretchProperties(row.RouteId, row.RouteShortName, row.DirectionId, row.FromStopId, row.ToStopId,
                row.FromStopName, row.ToStopName, row.LengthM, row.Samples, row.SamplesBothPassed,
                row.MedianDelayAdded, row.P90DelayAdded, row.MeanDelayAdded, row.ShareAddingOver60s,
                row.MedianScheduledSeconds, row.MedianActualSeconds, HasEnoughSamples: row.Samples >= minSamples));
}
