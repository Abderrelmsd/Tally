using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bedrock;
using Mesh;
using Tally.Data;

namespace Tally.Tests;

public sealed class FakeTime(DateTimeOffset now) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = now;
    public override DateTimeOffset GetUtcNow() => Now;
    public void Advance(TimeSpan by) => Now += by;
}

internal sealed class InMemoryTallyDb(InMemoryDatabaseRoot root, string name, ITenantContext ambient) : ITallyDbFactory
{
    private TallyDb Make(ITenantContext t) => new(new DbContextOptionsBuilder<TallyDb>().UseInMemoryDatabase(name, root).AddInterceptors(new TenantSaveChangesInterceptor(t)).Options, t);
    public TallyDb CreateTenant() => Make(ambient);
    public TallyDb CreateSystem() => Make(FixedTenantContext.System);
}

public sealed class Env : IAsyncDisposable
{
    public static readonly DateTimeOffset T0 = new(2026, 3, 15, 10, 30, 0, TimeSpan.Zero);
    public FakeTime Time { get; } = new(T0);
    public ServiceProvider Sp { get; }
    public List<UsageThresholdCrossed> Crossed { get; } = [];
    public IUsageRecorder Recorder => Sp.GetRequiredService<IUsageRecorder>();
    public IUsageQuery Query => Sp.GetRequiredService<IUsageQuery>();
    public IUsageMaintenance Maintenance => Sp.GetRequiredService<IUsageMaintenance>();
    public ITenantContextAccessor Tenants => Sp.GetRequiredService<ITenantContextAccessor>();

    public Env(Action<TallyOptions>? configure = null, Action<IServiceCollection>? more = null)
    {
        var s = new ServiceCollection();
        s.AddLogging(b => b.SetMinimumLevel(LogLevel.None));
        s.AddSingleton<TimeProvider>(Time);
        var ambient = new AmbientTenantContext();
        s.AddSingleton(ambient); s.AddSingleton<ITenantContextAccessor>(ambient); s.AddSingleton<ITenantContext>(ambient);
        s.AddSingleton<ITallyDbFactory>(new InMemoryTallyDb(new InMemoryDatabaseRoot(), Guid.NewGuid().ToString(), ambient));
        s.AddMesh();
        s.AddTally(configure);
        more?.Invoke(s);
        Sp = s.BuildServiceProvider();
        Sp.GetRequiredService<IEventBus>().Subscribe<UsageThresholdCrossed>((e, _, _) => { lock (Crossed) Crossed.Add(e); return Task.CompletedTask; });
    }

    public async Task Rec(string tenant, string metric, decimal qty, DateTimeOffset? at = null, string? key = null)
        => await Recorder.RecordUsageAsync(tenant, metric, qty, at, key);

    public async Task RecFlush(string tenant, string metric, decimal qty, DateTimeOffset? at = null, string? key = null)
    { await Rec(tenant, metric, qty, at, key); await Recorder.FlushAsync(); }

    public ValueTask DisposeAsync() => Sp.DisposeAsync();
}

public class PeriodTests
{
    [Fact]
    public void Periods_are_half_open_utc_windows()
    {
        var t = new DateTimeOffset(2026, 3, 15, 10, 30, 0, TimeSpan.FromHours(2)); // 08:30Z
        Assert.Equal(new UsagePeriod(new(2026, 3, 15, 8, 0, 0, TimeSpan.Zero), new(2026, 3, 15, 9, 0, 0, TimeSpan.Zero)), Periods.Containing(PeriodKind.Hourly, t));
        Assert.Equal(new UsagePeriod(new(2026, 3, 15, 0, 0, 0, TimeSpan.Zero), new(2026, 3, 16, 0, 0, 0, TimeSpan.Zero)), Periods.Containing(PeriodKind.Daily, t));
        Assert.Equal(new UsagePeriod(new(2026, 3, 1, 0, 0, 0, TimeSpan.Zero), new(2026, 4, 1, 0, 0, 0, TimeSpan.Zero)), Periods.Containing(PeriodKind.Monthly, t));
        Assert.Equal(new UsagePeriod(new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero), new(2027, 1, 1, 0, 0, 0, TimeSpan.Zero)), Periods.Containing(PeriodKind.Yearly, t));
        Assert.Equal(new UsagePeriod(new(2026, 3, 9, 0, 0, 0, TimeSpan.Zero), new(2026, 3, 16, 0, 0, 0, TimeSpan.Zero)), Periods.Containing(PeriodKind.Weekly, t)); // Monday 9th
        var p = Periods.Containing(PeriodKind.Daily, t);
        Assert.True(p.Contains(p.Start)); Assert.False(p.Contains(p.End));
    }

    [Fact]
    public void Monthly_periods_can_be_anchored_to_a_billing_day()
    {
        var before = Periods.Containing(PeriodKind.Monthly, new DateTimeOffset(2026, 3, 10, 0, 0, 0, TimeSpan.Zero), anchorDay: 15);
        Assert.Equal((new DateTimeOffset(2026, 2, 15, 0, 0, 0, TimeSpan.Zero), new DateTimeOffset(2026, 3, 15, 0, 0, 0, TimeSpan.Zero)), (before.Start, before.End));
        var after = Periods.Containing(PeriodKind.Monthly, new DateTimeOffset(2026, 3, 15, 0, 0, 0, TimeSpan.Zero), anchorDay: 15);
        Assert.Equal(new DateTimeOffset(2026, 3, 15, 0, 0, 0, TimeSpan.Zero), after.Start);
        Assert.Throws<ArgumentOutOfRangeException>(() => Periods.Containing(PeriodKind.Monthly, DateTimeOffset.UtcNow, 29));
        Assert.Equal(new DateTimeOffset(2025, 12, 20, 0, 0, 0, TimeSpan.Zero), Periods.Containing(PeriodKind.Monthly, new DateTimeOffset(2026, 1, 3, 0, 0, 0, TimeSpan.Zero), 20).Start); // year boundary
    }
}

public class IngestionTests
{
    [Fact]
    public async Task Recording_is_buffered_until_flushed_and_then_visible_to_queries()
    {
        await using var env = new Env();
        await env.Rec("acme", "api.calls", 5);
        await env.Rec("acme", "api.calls", 7);
        using var _ = env.Tenants.Use("acme");
        Assert.Equal(0, await env.Query.GetCurrentPeriodUsageAsync("api.calls"));   // still in the buffer

        await env.Recorder.FlushAsync();
        Assert.Equal(12, await env.Query.GetCurrentPeriodUsageAsync("api.calls"));
    }

    [Fact]
    public async Task Invalid_input_is_rejected_up_front()
    {
        await using var env = new Env();
        foreach (var bad in new[] { "", "Has Space", "UPPER", "-lead", new string('a', 101), "semi;colon" })
            await Assert.ThrowsAsync<UsageRejectedException>(() => env.Rec("acme", bad, 1));
        await Assert.ThrowsAsync<UsageRejectedException>(() => env.Rec("", "m", 1));
        await Assert.ThrowsAsync<UsageRejectedException>(() => env.Rec("acme", "m", 1, Env.T0.AddHours(1)));            // future
        await Assert.ThrowsAsync<UsageRejectedException>(() => env.Rec("acme", "m", 1, Env.T0.AddDays(-41)));           // too old
        await Assert.ThrowsAsync<UsageRejectedException>(() => env.Rec("acme", "m", 1e15m));
        await env.Rec("acme", "m", 1, Env.T0.AddMinutes(4)); // within allowed skew
        await env.Rec("acme", "m", -3);                       // corrections are allowed
    }

    [Fact]
    public async Task Idempotency_keys_deduplicate_within_a_batch_and_across_flushes()
    {
        await using var env = new Env();
        await env.Rec("acme", "m", 10, key: "req-1");
        await env.Rec("acme", "m", 10, key: "req-1");           // duplicate in the same batch
        await env.Recorder.FlushAsync();
        await env.RecFlush("acme", "m", 10, key: "req-1");      // duplicate in a later batch
        await env.RecFlush("beta", "m", 3, key: "req-1");       // keys are per tenant
        using (env.Tenants.Use("acme")) Assert.Equal(10, await env.Query.GetCurrentPeriodUsageAsync("m"));
        using (env.Tenants.Use("beta")) Assert.Equal(3, await env.Query.GetCurrentPeriodUsageAsync("m"));
    }

    [Fact]
    public async Task Buffer_flushes_in_batches_and_synchronous_mode_writes_through()
    {
        await using var env = new Env(o => o.MaxBatchSize = 3);
        foreach (var i in Enumerable.Range(1, 10)) await env.Rec("acme", "m", i);
        await env.Recorder.FlushAsync();
        using (env.Tenants.Use("acme")) Assert.Equal(55, await env.Query.GetCurrentPeriodUsageAsync("m"));

        await using var sync = new Env(o => o.Synchronous = true);
        await sync.Rec("acme", "m", 4);
        using (sync.Tenants.Use("acme")) Assert.Equal(4, await sync.Query.GetCurrentPeriodUsageAsync("m")); // no flush needed
    }

    [Fact]
    public async Task Failed_flushes_keep_events_buffered_for_the_next_attempt()
    {
        var flaky = new FlakyDb();
        await using var env = new Env(more: s => { s.RemoveAll<ITallyDbFactory>(); s.AddSingleton<ITallyDbFactory>(flaky); });
        flaky.Inner = new InMemoryTallyDb(new InMemoryDatabaseRoot(), "x", env.Sp.GetRequiredService<ITenantContext>());
        await env.Rec("acme", "m", 5);
        flaky.Fail = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => env.Recorder.FlushAsync());
        flaky.Fail = false;
        await env.Recorder.FlushAsync();
        using (env.Tenants.Use("acme")) Assert.Equal(5, await env.Query.GetCurrentPeriodUsageAsync("m"));
    }

    private sealed class FlakyDb : ITallyDbFactory
    {
        public ITallyDbFactory Inner { get; set; } = null!;
        public bool Fail { get; set; }
        public TallyDb CreateTenant() => Inner.CreateTenant();
        public TallyDb CreateSystem() => Fail ? throw new InvalidOperationException("db down") : Inner.CreateSystem();
    }
}

public class RollupAndQueryTests
{
    [Fact]
    public async Task Rollup_aggregates_hourly_and_daily_and_never_double_counts()
    {
        await using var env = new Env();
        var h10 = new DateTimeOffset(2026, 3, 15, 10, 0, 0, TimeSpan.Zero);
        await env.Rec("acme", "gb", 2, h10.AddMinutes(5));
        await env.Rec("acme", "gb", 3, h10.AddMinutes(25));
        await env.Rec("acme", "gb", 10, h10.AddHours(-2).AddMinutes(1));   // 08:01
        await env.Rec("acme", "gb", 100, h10.AddDays(-1));                 // previous day
        await env.Recorder.FlushAsync();

        Assert.Equal(4, await env.Maintenance.RollupAsync());
        Assert.Equal(0, await env.Maintenance.RollupAsync());               // nothing new

        using var _ = env.Tenants.Use("acme");
        var from = new DateTimeOffset(2026, 3, 14, 0, 0, 0, TimeSpan.Zero); var to = new DateTimeOffset(2026, 3, 16, 0, 0, 0, TimeSpan.Zero);
        Assert.Equal(115, await env.Query.GetTotalAsync("gb", from, to));

        var hourly = await env.Query.GetSeriesAsync("gb", h10.AddHours(-3), h10.AddHours(1), Granularity.Hour);
        Assert.Equal([(h10.AddHours(-2), 10m, 1L), (h10, 5m, 2L)], hourly.Select(p => (p.BucketStart, p.Quantity, p.Events)));
        var daily = await env.Query.GetSeriesAsync("gb", from, to, Granularity.Day);
        Assert.Equal([(from, 100m), (from.AddDays(1), 15m)], daily.Select(p => (p.BucketStart, p.Quantity)));
    }

    [Fact]
    public async Task Queries_are_always_current_rolled_up_history_plus_events_not_yet_rolled_up()
    {
        await using var env = new Env();
        await env.RecFlush("acme", "gb", 10);
        await env.Maintenance.RollupAsync();
        await env.RecFlush("acme", "gb", 5);                     // after the rollup
        using var _ = env.Tenants.Use("acme");
        Assert.Equal(15, await env.Query.GetCurrentPeriodUsageAsync("gb"));
        var day = await env.Query.GetSeriesAsync("gb", Periods.Containing(PeriodKind.Daily, Env.T0).Start, Periods.Containing(PeriodKind.Daily, Env.T0).End, Granularity.Day);
        Assert.Equal(15, Assert.Single(day).Quantity);           // series merge rollup + pending too

        await env.Maintenance.RollupAsync();
        Assert.Equal(15, await env.Query.GetCurrentPeriodUsageAsync("gb"));   // same answer after the second rollup
    }

    [Fact]
    public async Task Late_events_land_in_their_own_historical_bucket()
    {
        await using var env = new Env();
        await env.RecFlush("acme", "gb", 1, Env.T0.AddDays(-3));
        await env.Maintenance.RollupAsync();
        await env.RecFlush("acme", "gb", 2, Env.T0.AddDays(-3));   // arrives late
        await env.Maintenance.RollupAsync();
        using var _ = env.Tenants.Use("acme");
        var start = Periods.Containing(PeriodKind.Daily, Env.T0.AddDays(-3)).Start;
        Assert.Equal(3, await env.Query.GetTotalAsync("gb", start, start.AddDays(1)));
    }

    [Fact]
    public async Task Current_period_uses_the_billing_window()
    {
        await using var env = new Env();
        await env.RecFlush("acme", "gb", 10, new DateTimeOffset(2026, 3, 14, 12, 0, 0, TimeSpan.Zero));   // before the 15th anchor: previous period
        await env.RecFlush("acme", "gb", 20, new DateTimeOffset(2026, 3, 15, 9, 0, 0, TimeSpan.Zero));
        using var _ = env.Tenants.Use("acme");
        Assert.Equal(30, await env.Query.GetCurrentPeriodUsageAsync("gb", PeriodKind.Monthly));                        // March 1–Apr 1
        Assert.Equal(20, await env.Query.GetCurrentPeriodUsageAsync("gb", PeriodKind.Monthly, anchorDay: 15));         // Mar 15–Apr 15
        Assert.Equal(20, await env.Query.GetCurrentPeriodUsageAsync("gb", PeriodKind.Daily));
        Assert.Equal(0, await env.Query.GetCurrentPeriodUsageAsync("gb", PeriodKind.Hourly));                          // 10:00–11:00: nothing yet
    }

    [Fact]
    public async Task Usage_is_tenant_isolated_and_windows_must_be_hour_aligned()
    {
        await using var env = new Env();
        await env.RecFlush("acme", "gb", 10); await env.RecFlush("beta", "gb", 99); await env.RecFlush("beta", "only-beta", 1);
        await env.Maintenance.RollupAsync();

        using (env.Tenants.Use("acme"))
        {
            Assert.Equal(10, await env.Query.GetCurrentPeriodUsageAsync("gb"));
            Assert.Equal(["gb"], await env.Query.ListMetricsAsync());
            var from = new DateTimeOffset(2026, 3, 15, 0, 30, 0, TimeSpan.Zero);
            await Assert.ThrowsAsync<ArgumentException>(() => env.Query.GetTotalAsync("gb", from, from.AddHours(2)));
            await Assert.ThrowsAsync<ArgumentException>(() => env.Query.GetTotalAsync("gb", from.AddMinutes(-30), from.AddMinutes(-30)));
            await Assert.ThrowsAsync<ArgumentException>(() => env.Query.GetSeriesAsync("gb", from.AddMinutes(-30), from.AddMinutes(-30).AddHours(5), Granularity.Day));
        }
        using (env.Tenants.Use("beta")) Assert.Equal(99, await env.Query.GetCurrentPeriodUsageAsync("gb"));
        await Assert.ThrowsAsync<TenantContextMissingException>(() => env.Query.ListMetricsAsync());
    }

    [Fact]
    public async Task Prune_hard_deletes_only_rolled_up_old_events_and_totals_survive()
    {
        await using var env = new Env();
        await env.RecFlush("acme", "gb", 1, Env.T0.AddDays(-30));
        await env.Maintenance.RollupAsync();
        await env.RecFlush("acme", "gb", 2, Env.T0.AddDays(-30));       // old but NOT rolled up yet: must be kept
        Assert.Equal(1, await env.Maintenance.PruneEventsAsync(TimeSpan.FromDays(7)));
        await env.Maintenance.RollupAsync();
        Assert.Equal(1, await env.Maintenance.PruneEventsAsync(TimeSpan.FromDays(7)));
        using var _ = env.Tenants.Use("acme");
        var d = Periods.Containing(PeriodKind.Daily, Env.T0.AddDays(-30));
        Assert.Equal(3, await env.Query.GetTotalAsync("gb", d.Start, d.End));
    }
}

public class ThresholdTests
{
    private static Env WithLimits(params UsageThreshold[] t) => new(o => o.Thresholds["gb"] = [.. t]);

    [Fact]
    public async Task Crossing_a_threshold_publishes_one_event_with_the_details()
    {
        await using var env = WithLimits(new UsageThreshold("limit", PeriodKind.Monthly, 100));
        await env.RecFlush("acme", "gb", 60);
        Assert.Empty(env.Crossed);
        await env.RecFlush("acme", "gb", 50);

        var e = Assert.Single(env.Crossed);
        Assert.Equal(("acme", "gb", "limit", 100m, 110m), (e.TenantId, e.MetricKey, e.ThresholdName, e.Limit, e.Usage));
        Assert.Equal((new DateTimeOffset(2026, 3, 1, 0, 0, 0, TimeSpan.Zero), new DateTimeOffset(2026, 4, 1, 0, 0, 0, TimeSpan.Zero)), (e.PeriodStart, e.PeriodEnd));
        Assert.Equal(Env.T0, e.CrossedAt);
    }

    [Fact]
    public async Task Each_crossing_fires_once_per_period_and_again_in_the_next()
    {
        await using var env = WithLimits(new UsageThreshold("warn", PeriodKind.Monthly, 50), new UsageThreshold("limit", PeriodKind.Monthly, 100));
        await env.RecFlush("acme", "gb", 60);            // warn
        await env.RecFlush("acme", "gb", 10);            // still only warn: no repeat
        await env.RecFlush("acme", "gb", 200);           // limit (warn already sent)
        await env.RecFlush("acme", "gb", 5);
        Assert.Equal(["warn", "limit"], env.Crossed.Select(c => c.ThresholdName));

        env.Time.Now = new DateTimeOffset(2026, 4, 2, 0, 0, 0, TimeSpan.Zero);                 // new billing period
        await env.RecFlush("acme", "gb", 120);
        Assert.Equal(["warn", "limit", "warn", "limit"], env.Crossed.Select(c => c.ThresholdName));
        Assert.Equal(new DateTimeOffset(2026, 4, 1, 0, 0, 0, TimeSpan.Zero), env.Crossed[^1].PeriodStart);
    }

    [Fact]
    public async Task Thresholds_are_evaluated_per_tenant_and_only_for_their_metric()
    {
        await using var env = WithLimits(new UsageThreshold("limit", PeriodKind.Daily, 10));
        await env.RecFlush("acme", "gb", 6);
        await env.RecFlush("beta", "gb", 6);              // beta's usage doesn't add to acme's
        await env.RecFlush("acme", "other-metric", 999);  // no threshold configured for it
        Assert.Empty(env.Crossed);
        await env.RecFlush("beta", "gb", 5);
        Assert.Equal(["beta"], env.Crossed.Select(c => c.TenantId));
    }

    [Fact]
    public async Task Events_reach_mesh_subscribers_with_the_tenant_and_a_custom_source_can_supply_plan_limits()
    {
        var source = new PlanSource();
        await using var env = new Env(more: s => s.AddSingleton<IUsageThresholdSource>(source));
        var seen = new List<EventContext>();
        env.Sp.GetRequiredService<IEventBus>().Subscribe<UsageThresholdCrossed>((_, ctx, _) => { seen.Add(ctx); return Task.CompletedTask; });

        await env.RecFlush("free-tenant", "gb", 12);
        await env.RecFlush("pro-tenant", "gb", 12);
        Assert.Equal(["free-tenant"], env.Crossed.Select(c => c.TenantId));                 // 10 GB free plan, 1000 GB pro plan
        Assert.Equal("free-tenant", seen.Single().TenantId);
    }

    private sealed class PlanSource : IUsageThresholdSource
    {
        public Task<IReadOnlyList<UsageThreshold>> GetThresholdsAsync(string tenantId, string metricKey, CancellationToken ct = default)
            => Task.FromResult<IReadOnlyList<UsageThreshold>>([new UsageThreshold("plan-limit", PeriodKind.Monthly, tenantId.StartsWith("free") ? 10 : 1000)]);
    }

    [Fact]
    public async Task A_misbehaving_threshold_source_cannot_block_ingestion()
    {
        await using var env = new Env(more: s => s.AddSingleton<IUsageThresholdSource, ThrowingSource>());
        await env.RecFlush("acme", "gb", 5);
        using var _ = env.Tenants.Use("acme");
        Assert.Equal(5, await env.Query.GetCurrentPeriodUsageAsync("gb"));
    }

    private sealed class ThrowingSource : IUsageThresholdSource
    {
        public Task<IReadOnlyList<UsageThreshold>> GetThresholdsAsync(string tenantId, string metricKey, CancellationToken ct = default) => throw new InvalidOperationException("plan service down");
    }
}

public class BackgroundTests
{
    [Fact]
    public async Task Background_jobs_flush_and_roll_up_on_their_timers_and_drain_on_shutdown()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var ambient = new AmbientTenantContext();
        services.AddSingleton(ambient); services.AddSingleton<ITenantContextAccessor>(ambient); services.AddSingleton<ITenantContext>(ambient);
        services.AddSingleton<ITallyDbFactory>(new InMemoryTallyDb(new InMemoryDatabaseRoot(), "bg", ambient));
        services.AddMesh();
        services.AddTally(o => { o.FlushInterval = TimeSpan.FromMilliseconds(20); o.RollupInterval = TimeSpan.FromMilliseconds(30); });
        services.AddTallyBackgroundJobs();
        await using var sp = services.BuildServiceProvider();
        var hosted = sp.GetServices<IHostedService>().Single();
        await hosted.StartAsync(default);

        await sp.GetRequiredService<IUsageRecorder>().RecordUsageAsync("acme", "gb", 7);
        var until = DateTime.UtcNow.AddSeconds(5);
        decimal seen = 0;
        while (seen != 7 && DateTime.UtcNow < until)
        {
            await Task.Delay(30);
            using var _ = ambient.Use("acme");
            seen = await sp.GetRequiredService<IUsageQuery>().GetCurrentPeriodUsageAsync("gb");
        }
        Assert.Equal(7, seen);

        await sp.GetRequiredService<IUsageRecorder>().RecordUsageAsync("acme", "gb", 3);   // buffered right before shutdown
        await hosted.StopAsync(default);
        using (ambient.Use("acme")) Assert.Equal(10, await sp.GetRequiredService<IUsageQuery>().GetCurrentPeriodUsageAsync("gb"));
    }
}

public class SchemaTests
{
    [Fact]
    public void Schema_script_is_rls_protected()
    {
        var options = new DbContextOptionsBuilder<TallyDb>().UseNpgsql("Host=localhost;Database=x").Options;
        using var db = new TallyDb(options, new FixedTenantContext("t"));
        var script = db.GenerateSchemaScript();
        foreach (var table in new[] { "tally_events", "tally_hourly", "tally_daily", "tally_threshold_notifications" })
            Assert.Contains($"ALTER TABLE \"public\".\"{table}\" FORCE ROW LEVEL SECURITY", script);
    }
}
