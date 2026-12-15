using System.Text.Json;
using Microsoft.Data.Sqlite;

namespace WheresTheBus.Api.Data;

/// <summary>Reads the serving database written by <c>python pipelines/run.py export</c>.</summary>
public sealed class SqliteDelayStore(string databasePath) : IDelayStore
{
    /// <summary>Stretches with fewer samples than this do not count as a route's "worst".</summary>
    public const int WorstStretchMinSamples = 3;

    private const string StretchColumns = """
        g.route_id, r.short_name, g.direction_id, g.from_stop_id, g.to_stop_id, g.from_stop_name,
        g.to_stop_name, g.length_m, g.coordinates, d.samples, d.samples_both_passed,
        d.median_delay_added, d.p90_delay_added, d.mean_delay_added, d.share_adding_over_60s,
        d.median_scheduled_seconds, d.median_actual_seconds
        """;

    public Meta GetMeta()
    {
        using var connection = Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT key, value FROM meta";
        var values = new Dictionary<string, string?>();
        using (var reader = command.ExecuteReader())
        {
            while (reader.Read())
            {
                values[reader.GetString(0)] = reader.IsDBNull(1) ? null : reader.GetString(1);
            }
        }
        long Number(string key) => long.TryParse(values.GetValueOrDefault(key), out var n) ? n : 0;
        return new Meta(values.GetValueOrDefault("exported_at"), values.GetValueOrDefault("data_from"),
            values.GetValueOrDefault("data_to"), Number("observations"), Number("routes"), Number("stretches"));
    }

    public IReadOnlyList<RouteSummary> GetRoutes()
    {
        using var connection = Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT r.route_id, r.short_name, r.long_name, g.stretches,
                   coalesce(d.samples, 0), d.worst
            FROM routes r
            JOIN (SELECT route_id, count(*) AS stretches FROM segment_geometry GROUP BY route_id) g
                 ON g.route_id = r.route_id
            LEFT JOIN (SELECT route_id, sum(samples) AS samples,
                              max(CASE WHEN samples >= {WorstStretchMinSamples} THEN median_delay_added END) AS worst
                       FROM segment_delay WHERE day_type = 'all' AND hour IS NULL
                       GROUP BY route_id) d ON d.route_id = r.route_id
            ORDER BY r.short_name, r.route_id
            """;
        var routes = new List<RouteSummary>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            routes.Add(new RouteSummary(reader.GetString(0), NullableString(reader, 1), NullableString(reader, 2),
                reader.GetInt64(3), reader.GetInt64(4), NullableDouble(reader, 5)));
        }
        return routes;
    }

    public FeatureCollection? GetRouteSegments(string routeId, DelayFilter filter)
    {
        using var connection = Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT {StretchColumns}
            FROM segment_geometry g
            LEFT JOIN routes r ON r.route_id = g.route_id
            LEFT JOIN segment_delay d
                   ON d.route_id = g.route_id AND d.direction_id = g.direction_id
                  AND d.from_stop_id = g.from_stop_id AND d.to_stop_id = g.to_stop_id
                  AND d.day_type = $dayType AND d.hour IS $hour
            WHERE g.route_id = $routeId
            ORDER BY g.direction_id, g.from_stop_id, g.to_stop_id
            """;
        command.Parameters.AddWithValue("$routeId", routeId);
        AddFilter(command, filter);
        var features = ReadFeatures(command, filter.MinSamples);
        if (features.Count == 0 && !RouteExists(connection, routeId))
        {
            return null;
        }
        return new FeatureCollection(features);
    }

    public FeatureCollection GetHotspots(DelayFilter filter, int limit)
    {
        using var connection = Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT {StretchColumns}
            FROM segment_delay d
            JOIN segment_geometry g
              ON g.route_id = d.route_id AND g.direction_id = d.direction_id
             AND g.from_stop_id = d.from_stop_id AND g.to_stop_id = d.to_stop_id
            LEFT JOIN routes r ON r.route_id = g.route_id
            WHERE d.day_type = $dayType AND d.hour IS $hour AND d.samples >= $minSamples
              AND d.median_delay_added IS NOT NULL
            ORDER BY d.median_delay_added DESC, d.samples DESC, g.route_id
            LIMIT $limit
            """;
        AddFilter(command, filter);
        command.Parameters.AddWithValue("$minSamples", filter.MinSamples);
        command.Parameters.AddWithValue("$limit", limit);
        return new FeatureCollection(ReadFeatures(command, filter.MinSamples));
    }

    private SqliteConnection Open()
    {
        if (!File.Exists(databasePath))
        {
            throw new DataUnavailableException(
                $"Serving database not found at {databasePath}. Run `python pipelines/run.py export`.");
        }
        // No pooling: each request opens the current file, so a fresh export is seen at once.
        var connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath, Mode = SqliteOpenMode.ReadOnly, Pooling = false,
        }.ToString());
        connection.Open();
        return connection;
    }

    private static void AddFilter(SqliteCommand command, DelayFilter filter)
    {
        command.Parameters.AddWithValue("$dayType", filter.DayType);
        command.Parameters.AddWithValue("$hour", (object?)filter.Hour ?? DBNull.Value);
    }

    private static bool RouteExists(SqliteConnection connection, string routeId)
    {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 FROM routes WHERE route_id = $routeId";
        command.Parameters.AddWithValue("$routeId", routeId);
        return command.ExecuteScalar() is not null;
    }

    private static List<Feature> ReadFeatures(SqliteCommand command, int minSamples)
    {
        var features = new List<Feature>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            var samples = reader.IsDBNull(9) ? 0 : reader.GetInt64(9);
            var coordinates = JsonSerializer.Deserialize<double[][]>(reader.GetString(8)) ?? [];
            features.Add(new Feature(new LineString(coordinates), new StretchProperties(
                RouteId: reader.GetString(0),
                RouteShortName: NullableString(reader, 1),
                DirectionId: reader.GetInt32(2),
                FromStopId: reader.GetString(3),
                ToStopId: reader.GetString(4),
                FromStopName: NullableString(reader, 5),
                ToStopName: NullableString(reader, 6),
                LengthM: NullableDouble(reader, 7),
                Samples: samples,
                SamplesBothPassed: reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                MedianDelayAdded: NullableDouble(reader, 11),
                P90DelayAdded: NullableDouble(reader, 12),
                MeanDelayAdded: NullableDouble(reader, 13),
                ShareAddingOver60s: NullableDouble(reader, 14),
                MedianScheduledSeconds: NullableDouble(reader, 15),
                MedianActualSeconds: NullableDouble(reader, 16),
                HasEnoughSamples: samples >= minSamples)));
        }
        return features;
    }

    private static string? NullableString(SqliteDataReader reader, int i) => reader.IsDBNull(i) ? null : reader.GetString(i);

    private static double? NullableDouble(SqliteDataReader reader, int i) => reader.IsDBNull(i) ? null : reader.GetDouble(i);
}
