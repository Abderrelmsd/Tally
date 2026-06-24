using Microsoft.EntityFrameworkCore;
using Bedrock;

namespace Tally.Data;

public class UsageEventRow : ITenantScoped
{
    /// <summary>Global, monotonic insertion order.</summary>
    public long Sequence { get; set; }
    public string TenantId { get; set; } = "";
    public string MetricKey { get; set; } = "";
    public decimal Quantity { get; set; }
    public DateTimeOffset OccurredAt { get; set; }
    public DateTimeOffset RecordedAt { get; set; }
    public string? IdempotencyKey { get; set; }
    /// <summary>Set (in the same transaction that adds it to the hourly/daily buckets) once the event has been aggregated. A concurrency token: two rollups can't both count it.</summary>
    public bool RolledUp { get; set; }
}

public class HourlyRollupRow : ITenantScoped
{
    public string TenantId { get; set; } = "";
    public string MetricKey { get; set; } = "";
    public DateTimeOffset BucketStart { get; set; }
    public decimal Quantity { get; set; }
    public long Events { get; set; }
}

public class DailyRollupRow : ITenantScoped
{
    public string TenantId { get; set; } = "";
    public string MetricKey { get; set; } = "";
    public DateTimeOffset BucketStart { get; set; }
    public decimal Quantity { get; set; }
    public long Events { get; set; }
}

public class ThresholdNotificationRow : ITenantScoped
{
    public string TenantId { get; set; } = "";
    public string MetricKey { get; set; } = "";
    public string ThresholdName { get; set; } = "";
    public DateTimeOffset PeriodStart { get; set; }
    public DateTimeOffset NotifiedAt { get; set; }
    public decimal Usage { get; set; }
}

public sealed class TallyDb(DbContextOptions<TallyDb> options, ITenantContext tenant) : BedrockDbContext(options, tenant)
{
    public DbSet<UsageEventRow> Events => Set<UsageEventRow>();
    public DbSet<HourlyRollupRow> Hourly => Set<HourlyRollupRow>();
    public DbSet<DailyRollupRow> Daily => Set<DailyRollupRow>();
    public DbSet<ThresholdNotificationRow> Notifications => Set<ThresholdNotificationRow>();

    protected override void OnModelCreating(ModelBuilder mb)
    {
        mb.Entity<UsageEventRow>(e =>
        {
            e.ToTable("tally_events"); e.HasKey(x => x.Sequence); e.Property(x => x.Sequence).ValueGeneratedOnAdd();
            e.Property(x => x.MetricKey).HasMaxLength(100); e.Property(x => x.Quantity).HasPrecision(28, 8); e.Property(x => x.IdempotencyKey).HasMaxLength(200);
            e.Property(x => x.RolledUp).IsConcurrencyToken();
            e.HasIndex(x => new { x.TenantId, x.MetricKey, x.OccurredAt });
            e.HasIndex(x => new { x.RolledUp, x.Sequence });
            e.HasIndex(x => new { x.TenantId, x.IdempotencyKey }).IsUnique().HasFilter("\"IdempotencyKey\" IS NOT NULL");
        });
        mb.Entity<HourlyRollupRow>(e =>
        {
            e.ToTable("tally_hourly"); e.HasKey(x => new { x.TenantId, x.MetricKey, x.BucketStart });
            e.Property(x => x.MetricKey).HasMaxLength(100); e.Property(x => x.Quantity).HasPrecision(28, 8);
        });
        mb.Entity<DailyRollupRow>(e =>
        {
            e.ToTable("tally_daily"); e.HasKey(x => new { x.TenantId, x.MetricKey, x.BucketStart });
            e.Property(x => x.MetricKey).HasMaxLength(100); e.Property(x => x.Quantity).HasPrecision(28, 8);
        });
        mb.Entity<ThresholdNotificationRow>(e =>
        {
            e.ToTable("tally_threshold_notifications"); e.HasKey(x => new { x.TenantId, x.MetricKey, x.ThresholdName, x.PeriodStart });
            e.Property(x => x.MetricKey).HasMaxLength(100); e.Property(x => x.ThresholdName).HasMaxLength(100); e.Property(x => x.Usage).HasPrecision(28, 8);
        });
        base.OnModelCreating(mb);
    }

    public string GenerateSchemaScript() => this.GenerateScript();
}

public interface ITallyDbFactory
{
    TallyDb CreateTenant();
    /// <summary>Cross-tenant context for buffered writes, rollups and threshold evaluation (the background jobs have no ambient tenant).</summary>
    TallyDb CreateSystem();
}

internal sealed class BedrockTallyDbFactory(IBedrockDbContextFactory<TallyDb> inner, ITenantContextAccessor tenants) : ITallyDbFactory
{
    public TallyDb CreateTenant() => inner.CreateTenant();

    public TallyDb CreateSystem()
    {
        using var _ = tenants.UseSystem(); // background jobs have no ambient tenant; system access is explicit and confined to Tally's own tables
        return inner.CreateSystem();
    }
}
