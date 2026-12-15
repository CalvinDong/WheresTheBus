namespace WheresTheBus.Api.Data;

/// <summary>
/// Read access to the Gold serving data. SQLite today; a Snowflake implementation can
/// replace it without changing the endpoints.
/// </summary>
public interface IDelayStore
{
    Meta GetMeta();

    IReadOnlyList<RouteSummary> GetRoutes();

    /// <summary>Every stretch of the route with its delay for the filter; null if the route is unknown.</summary>
    FeatureCollection? GetRouteSegments(string routeId, DelayFilter filter);

    /// <summary>The stretches adding the most delay across the network.</summary>
    FeatureCollection GetHotspots(DelayFilter filter, int limit);
}
