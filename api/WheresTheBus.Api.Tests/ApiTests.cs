using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using WheresTheBus.Api.Data;

namespace WheresTheBus.Api.Tests;

/// <summary>
/// End-to-end HTTP tests against a real SQLite serving database built from the shared
/// schema (contracts/serving-schema.sql) that the Python export also uses.
/// </summary>
public sealed class ApiTests : IDisposable
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly string _directory = Directory.CreateTempSubdirectory("wtb-api-").FullName;
    private readonly string _database;
    private readonly WebApplicationFactory<Program> _factory;

    public ApiTests()
    {
        _database = Path.Combine(_directory, "serving.db");
        using var connection = new SqliteConnection($"Data Source={_database};Pooling=False");
        connection.Open();
        Execute(connection, File.ReadAllText(FindSchema()));
        Execute(connection, """
            INSERT INTO meta VALUES ('exported_at', '2026-12-16T01:00:00+00:00'), ('data_from', '2026-12-15'),
                                    ('data_to', '2026-12-16'), ('observations', '1234'), ('routes', '3'),
                                    ('stretches', '3');
            INSERT INTO routes VALUES ('R1', '100', 'City to Beach', 700), ('R2', '200', NULL, 700),
                                      ('R3', '300', 'No shapes yet', 700), ('R4', '400', 'Not measured yet', 700);
            INSERT INTO segment_geometry VALUES
                ('R1', 0, 'A', 'B', 'Stop A', 'Stop B', '[[151.2,-33.8],[151.201,-33.8]]', 120.0),
                ('R1', 0, 'B', 'C', 'Stop B', 'Stop C', '[[151.201,-33.8],[151.203,-33.801]]', 240.0),
                ('R2', 1, 'X', 'Y', 'Stop X', 'Stop Y', '[[151.1,-33.9],[151.11,-33.9]]', NULL),
                ('R4', 0, 'P', 'Q', 'Stop P', 'Stop Q', '[[151.3,-33.7],[151.31,-33.7]]', 90.0);
            INSERT INTO segment_delay VALUES
                ('R1', 0, 'A', 'B', 'all', NULL, 10, 9, 20, 45, 22.5, 60, 80, 0.1, 4, '2026-12-15', '2026-12-16'),
                ('R1', 0, 'B', 'C', 'all', NULL, 2, 2, 300, 320, 310, 120, 420, 1.0, 0, '2026-12-16', '2026-12-16'),
                ('R1', 0, 'A', 'B', 'weekday', 8, 5, 5, 90, 130, 95, 60, 150, 0.6, 1, '2026-12-16', '2026-12-16'),
                ('R2', 1, 'X', 'Y', 'all', NULL, 4, 4, 150, 200, 160, 90, 240, 0.75, 4, '2026-12-15', '2026-12-15');
            """);
        // The app's own wiring (EF Core store, read-only SQLite), pointed at this test's database.
        _factory = new WebApplicationFactory<Program>()
            .WithWebHostBuilder(host => host.UseSetting("Serving:DatabasePath", _database));
    }

    public void Dispose()
    {
        _factory.Dispose();
        Directory.Delete(_directory, recursive: true);
    }

    [Fact]
    public async Task Meta_reports_export_time_and_coverage()
    {
        var meta = await Get<Meta>("/api/meta");
        Assert.Equal(new Meta("2026-12-16T01:00:00+00:00", "2026-12-15", "2026-12-16", 1234, 3, 3), meta);
    }

    [Fact]
    public async Task Routes_list_only_routes_with_geometry_and_their_worst_well_sampled_stretch()
    {
        var routes = await Get<List<RouteSummary>>("/api/routes");
        Assert.Equal(["R1", "R2", "R4"], routes.Select(r => r.RouteId));  // R3 has no stretches to draw
        var r1 = routes[0];
        Assert.Equal(("100", "City to Beach", 2L, 12L), (r1.ShortName, r1.LongName, r1.Stretches, r1.Samples));
        Assert.Equal(20, r1.WorstMedianDelayAdded);  // B->C (+300 s) has only 2 samples, so it is not "worst"
        Assert.Equal(150, routes[1].WorstMedianDelayAdded);
        // Drawn but never measured (most real routes, early on): zero samples, no worst stretch.
        Assert.Equal((1L, 0L, (double?)null), (routes[2].Stretches, routes[2].Samples, routes[2].WorstMedianDelayAdded));
    }

    [Fact]
    public async Task Route_segments_are_geojson_with_all_hours_delay_by_default()
    {
        using (var raw = JsonDocument.Parse(await Client().GetStringAsync("/api/routes/R1/segments")))
        {
            // GeoJSON type tags, checked on the wire (the C# records compute them).
            var root = raw.RootElement;
            Assert.Equal("FeatureCollection", root.GetProperty("type").GetString());
            Assert.Equal("Feature", root.GetProperty("features")[0].GetProperty("type").GetString());
            Assert.Equal("LineString", root.GetProperty("features")[0].GetProperty("geometry").GetProperty("type").GetString());
        }
        var segments = await Get<FeatureCollection>("/api/routes/R1/segments");
        var byStretch = segments.Features.ToDictionary(f => f.Properties.FromStopId + f.Properties.ToStopId);
        Assert.Equal(["AB", "BC"], byStretch.Keys.Order());

        var ab = byStretch["AB"];
        Assert.Equal([[151.2, -33.8], [151.201, -33.8]], ab.Geometry.Coordinates);
        Assert.Equal((10L, 20.0, 45.0, true), (ab.Properties.Samples, ab.Properties.MedianDelayAdded,
            ab.Properties.P90DelayAdded, ab.Properties.HasEnoughSamples));
        Assert.Equal(("100", "Stop A", "Stop B", 120.0), (ab.Properties.RouteShortName, ab.Properties.FromStopName,
            ab.Properties.ToStopName, ab.Properties.LengthM));

        var bc = byStretch["BC"].Properties;
        Assert.Equal((2L, 300.0, false), (bc.Samples, bc.MedianDelayAdded, bc.HasEnoughSamples));
    }

    [Fact]
    public async Task Route_segments_follow_day_type_hour_and_sample_filters()
    {
        var peak = await Get<FeatureCollection>("/api/routes/R1/segments?dayType=weekday&hour=8");
        var byStretch = peak.Features.ToDictionary(f => f.Properties.FromStopId + f.Properties.ToStopId);
        Assert.Equal((5L, 90.0, true), (byStretch["AB"].Properties.Samples,
            byStretch["AB"].Properties.MedianDelayAdded, byStretch["AB"].Properties.HasEnoughSamples));
        // No weekday 8am data for B->C: still drawn (grey), with no statistics.
        Assert.Equal((0L, null, false), (byStretch["BC"].Properties.Samples,
            byStretch["BC"].Properties.MedianDelayAdded, byStretch["BC"].Properties.HasEnoughSamples));

        var loose = await Get<FeatureCollection>("/api/routes/R1/segments?minSamples=1");
        Assert.All(loose.Features, f => Assert.True(f.Properties.HasEnoughSamples));
    }

    [Fact]
    public async Task Unknown_route_is_404_and_known_route_without_stretches_is_empty()
    {
        using var client = Client();
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/routes/NOPE/segments")).StatusCode);
        var empty = await Get<FeatureCollection>("/api/routes/R3/segments");
        Assert.Empty(empty.Features);
    }

    [Theory]
    [InlineData("/api/routes/R1/segments?hour=24", "hour")]
    [InlineData("/api/routes/R1/segments?hour=-1", "hour")]
    [InlineData("/api/routes/R1/segments?dayType=monday", "dayType")]
    [InlineData("/api/hotspots?minSamples=0", "minSamples")]
    [InlineData("/api/hotspots?limit=201", "limit")]
    public async Task Invalid_filters_are_rejected_with_the_offending_field(string url, string field)
    {
        using var client = Client();
        var response = await client.GetAsync(url);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        Assert.True(body.RootElement.GetProperty("errors").TryGetProperty(field, out _));
    }

    [Fact]
    public async Task Hotspots_rank_well_sampled_stretches_by_median_delay_added()
    {
        var all = await Get<FeatureCollection>("/api/hotspots");
        Assert.Equal(["R2:XY", "R1:AB"], all.Features.Select(Key));  // B->C has too few samples

        var top = await Get<FeatureCollection>("/api/hotspots?limit=1");
        Assert.Equal(["R2:XY"], top.Features.Select(Key));

        var loose = await Get<FeatureCollection>("/api/hotspots?minSamples=1");
        Assert.Equal(["R1:BC", "R2:XY", "R1:AB"], loose.Features.Select(Key));

        var peak = await Get<FeatureCollection>("/api/hotspots?dayType=weekday&hour=8");
        Assert.Equal(["R1:AB"], peak.Features.Select(Key));
        Assert.Equal(90, peak.Features[0].Properties.MedianDelayAdded);
    }

    [Fact]
    public async Task Missing_export_is_503_with_a_hint_but_no_server_path()
    {
        File.Delete(_database);
        using var client = Client();
        var response = await client.GetAsync("/api/routes");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        var body = await response.Content.ReadAsStringAsync();
        Assert.Contains("run.py export", body);
        Assert.DoesNotContain(_directory, body);  // file-system layout stays in the server log
        Assert.DoesNotContain("serving.db", body);
    }

    [Theory]
    [InlineData("R1' OR '1'='1")]
    [InlineData("R1'; DROP TABLE routes; --")]
    [InlineData("\" OR 1=1 --")]
    public async Task Sql_in_a_route_id_is_treated_as_an_unknown_route(string routeId)
    {
        using var client = Client();
        var response = await client.GetAsync($"/api/routes/{Uri.EscapeDataString(routeId)}/segments");
        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal(["R1", "R2", "R4"], (await Get<List<RouteSummary>>("/api/routes")).Select(r => r.RouteId));  // nothing dropped
    }

    [Fact]
    public void Request_values_reach_sqlite_only_as_parameters()
    {
        const string payload = "R1' OR '1'='1";
        var sql = new List<string>();
        var options = new DbContextOptionsBuilder<ServingDbContext>()
            .UseSqlite($"Data Source={_database};Mode=ReadOnly;Pooling=False")
            .LogTo(sql.Add, [RelationalEventId.CommandExecuted])  // parameter values are not logged
            .Options;
        using var db = new ServingDbContext(options);
        var store = new EfDelayStore(db, new ServingDatabase(_database), NullLogger<EfDelayStore>.Instance);

        Assert.Null(store.GetRouteSegments(payload, new DelayFilter("weekday", 8, 3)));
        store.GetHotspots(new DelayFilter("weekday", 8, 3), 5);

        Assert.NotEmpty(sql);
        Assert.All(sql, command => Assert.DoesNotContain("OR '1'='1", command));
        var segments = sql.First(command => command.Contains("segment_geometry"));
        Assert.Matches(@"""route_id"" = @\w+", segments);  // compared with a parameter, not a literal
        Assert.Matches(@"""day_type"" = @\w+", segments);
    }

    private static string Key(Feature f) => $"{f.Properties.RouteId}:{f.Properties.FromStopId}{f.Properties.ToStopId}";

    private async Task<T> Get<T>(string url)
    {
        using var client = Client();
        var response = await client.GetAsync(url);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<T>(Json))!;
    }

    private HttpClient Client() => _factory.CreateClient();

    private static void Execute(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static string FindSchema()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            var candidate = Path.Combine(dir.FullName, "contracts", "serving-schema.sql");
            if (File.Exists(candidate))
            {
                return candidate;
            }
        }
        throw new FileNotFoundException("contracts/serving-schema.sql not found above the test output folder");
    }
}
