using Microsoft.EntityFrameworkCore;

namespace WheresTheBus.Api.Data;

// Entities for the serving database (contracts/serving-schema.sql). The Python export
// owns the schema, so there are no migrations and the context is read-only.

public sealed class MetaEntry
{
    public required string Key { get; init; }
    public string? Value { get; init; }
}

public sealed class Route
{
    public required string RouteId { get; init; }
    public string? ShortName { get; init; }
    public string? LongName { get; init; }
    public int? RouteType { get; init; }
}

public sealed class SegmentGeometry
{
    public required string RouteId { get; init; }
    public int DirectionId { get; init; }
    public required string FromStopId { get; init; }
    public required string ToStopId { get; init; }
    public string? FromStopName { get; init; }
    public string? ToStopName { get; init; }
    public required string Coordinates { get; init; } // JSON array of [lon, lat]
    public double? LengthM { get; init; }
}

public sealed class SegmentDelay
{
    public required string RouteId { get; init; }
    public int DirectionId { get; init; }
    public required string FromStopId { get; init; }
    public required string ToStopId { get; init; }
    public required string DayType { get; init; }
    public int? Hour { get; init; } // null = all hours
    public long Samples { get; init; }
    public long Trips { get; init; }
    public double? MedianDelayAdded { get; init; }
    public double? P90DelayAdded { get; init; }
    public double? MeanDelayAdded { get; init; }
    public double? MedianScheduledSeconds { get; init; }
    public double? MedianActualSeconds { get; init; }
    public double? ShareAddingOver60s { get; init; }
    public long SamplesBothPassed { get; init; }
    public string? FirstServiceDate { get; init; }
    public string? LastServiceDate { get; init; }
}

public sealed class ServingDbContext(DbContextOptions<ServingDbContext> options) : DbContext(options)
{
    public DbSet<MetaEntry> Meta => Set<MetaEntry>();
    public DbSet<Route> Routes => Set<Route>();
    public DbSet<SegmentGeometry> SegmentGeometry => Set<SegmentGeometry>();
    public DbSet<SegmentDelay> SegmentDelay => Set<SegmentDelay>();

    public override int SaveChanges() => throw new InvalidOperationException("The serving database is read-only.");

    public override Task<int> SaveChangesAsync(CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("The serving database is read-only.");

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<MetaEntry>(e =>
        {
            e.ToTable("meta").HasKey(m => m.Key);
            e.Property(m => m.Key).HasColumnName("key");
            e.Property(m => m.Value).HasColumnName("value");
        });
        model.Entity<Route>(e =>
        {
            e.ToTable("routes").HasKey(r => r.RouteId);
            e.Property(r => r.RouteId).HasColumnName("route_id");
            e.Property(r => r.ShortName).HasColumnName("short_name");
            e.Property(r => r.LongName).HasColumnName("long_name");
            e.Property(r => r.RouteType).HasColumnName("route_type");
        });
        model.Entity<SegmentGeometry>(e =>
        {
            e.ToTable("segment_geometry").HasKey(g => new { g.RouteId, g.DirectionId, g.FromStopId, g.ToStopId });
            e.Property(g => g.RouteId).HasColumnName("route_id");
            e.Property(g => g.DirectionId).HasColumnName("direction_id");
            e.Property(g => g.FromStopId).HasColumnName("from_stop_id");
            e.Property(g => g.ToStopId).HasColumnName("to_stop_id");
            e.Property(g => g.FromStopName).HasColumnName("from_stop_name");
            e.Property(g => g.ToStopName).HasColumnName("to_stop_name");
            e.Property(g => g.Coordinates).HasColumnName("coordinates");
            e.Property(g => g.LengthM).HasColumnName("length_m");
        });
        model.Entity<SegmentDelay>(e =>
        {
            e.ToTable("segment_delay").HasNoKey(); // one row per stretch x day type x hour; no primary key
            e.Property(d => d.RouteId).HasColumnName("route_id");
            e.Property(d => d.DirectionId).HasColumnName("direction_id");
            e.Property(d => d.FromStopId).HasColumnName("from_stop_id");
            e.Property(d => d.ToStopId).HasColumnName("to_stop_id");
            e.Property(d => d.DayType).HasColumnName("day_type");
            e.Property(d => d.Hour).HasColumnName("hour");
            e.Property(d => d.Samples).HasColumnName("samples");
            e.Property(d => d.Trips).HasColumnName("trips");
            e.Property(d => d.MedianDelayAdded).HasColumnName("median_delay_added");
            e.Property(d => d.P90DelayAdded).HasColumnName("p90_delay_added");
            e.Property(d => d.MeanDelayAdded).HasColumnName("mean_delay_added");
            e.Property(d => d.MedianScheduledSeconds).HasColumnName("median_scheduled_seconds");
            e.Property(d => d.MedianActualSeconds).HasColumnName("median_actual_seconds");
            e.Property(d => d.ShareAddingOver60s).HasColumnName("share_adding_over_60s");
            e.Property(d => d.SamplesBothPassed).HasColumnName("samples_both_passed");
            e.Property(d => d.FirstServiceDate).HasColumnName("first_service_date");
            e.Property(d => d.LastServiceDate).HasColumnName("last_service_date");
        });
    }
}
