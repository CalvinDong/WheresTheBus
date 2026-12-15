using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using WheresTheBus.Api.Data;

var builder = WebApplication.CreateBuilder(args);

// The serving database written by `python pipelines/run.py export`, relative to this project.
// Resolved when services are built, so configuration (including test overrides) applies.
builder.Services.AddSingleton(services => new ServingDatabase(Path.GetFullPath(Path.Combine(
    services.GetRequiredService<IHostEnvironment>().ContentRootPath,
    services.GetRequiredService<IConfiguration>()["Serving:DatabasePath"] ?? "../../data/serving/wheresthebus.db"))));
builder.Services.AddDbContext<ServingDbContext>((services, options) => options
    .UseSqlite(new SqliteConnectionStringBuilder
    {
        DataSource = services.GetRequiredService<ServingDatabase>().Path,
        Mode = SqliteOpenMode.ReadOnly,
        Pooling = false, // each request opens the current file, so a fresh export is seen at once
    }.ToString())
    .UseQueryTrackingBehavior(QueryTrackingBehavior.NoTracking));
builder.Services.AddScoped<IDelayStore, EfDelayStore>();
builder.Services.AddProblemDetails();

var app = builder.Build();

// No export yet: 503 with a hint, rather than a 500.
app.Use(async (context, next) =>
{
    try
    {
        await next(context);
    }
    catch (DataUnavailableException ex)
    {
        await Results.Problem(ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable)
            .ExecuteAsync(context);
    }
});

var api = app.MapGroup("/api");

api.MapGet("/meta", (IDelayStore store) => Results.Ok(store.GetMeta()));

api.MapGet("/routes", (IDelayStore store) => Results.Ok(store.GetRoutes()));

api.MapGet("/routes/{routeId}/segments",
    (string routeId, string? dayType, int? hour, int? minSamples, IDelayStore store) =>
    {
        if (Query.Validate(dayType, hour, minSamples, limit: null) is { } errors)
        {
            return Results.ValidationProblem(errors);
        }
        var segments = store.GetRouteSegments(routeId, Query.Filter(dayType, hour, minSamples));
        return segments is null ? Results.NotFound() : Results.Ok(segments);
    });

api.MapGet("/hotspots",
    (string? dayType, int? hour, int? minSamples, int? limit, IDelayStore store) =>
    {
        if (Query.Validate(dayType, hour, minSamples, limit) is { } errors)
        {
            return Results.ValidationProblem(errors);
        }
        return Results.Ok(store.GetHotspots(Query.Filter(dayType, hour, minSamples), limit ?? Query.DefaultLimit));
    });

app.Run();

/// <summary>Shared query-string rules for the delay endpoints.</summary>
static class Query
{
    public static readonly string[] DayTypes = ["all", "weekday", "saturday", "sunday"];
    public const int DefaultMinSamples = 3;
    public const int DefaultLimit = 20;

    public static DelayFilter Filter(string? dayType, int? hour, int? minSamples) =>
        new(dayType ?? "all", hour, minSamples ?? DefaultMinSamples);

    public static Dictionary<string, string[]>? Validate(string? dayType, int? hour, int? minSamples, int? limit)
    {
        var errors = new Dictionary<string, string[]>();
        if (dayType is not null && !DayTypes.Contains(dayType))
        {
            errors["dayType"] = [$"Must be one of: {string.Join(", ", DayTypes)}."];
        }
        if (hour is < 0 or > 23)
        {
            errors["hour"] = ["Must be 0-23 (Sydney time); omit for all hours."];
        }
        if (minSamples is < 1 or > 10000)
        {
            errors["minSamples"] = ["Must be 1-10000."];
        }
        if (limit is < 1 or > 200)
        {
            errors["limit"] = ["Must be 1-200."];
        }
        return errors.Count == 0 ? null : errors;
    }
}

/// <summary>Visible to WebApplicationFactory in the tests.</summary>
public partial class Program;
