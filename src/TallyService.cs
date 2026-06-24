using System.Text.RegularExpressions;
using System.Threading.Channels;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bedrock;
using Mesh;
using Tally.Data;

namespace Tally;

internal sealed record BufferedUsage(string TenantId, string MetricKey, decimal Quantity, DateTimeOffset OccurredAt, string? IdempotencyKey);

internal sealed partial class TallyService : IUsageRecorder, IUsageQuery, IUsageMaintenance
{
    private readonly ITallyDbFactory _dbf;
    private readonly ITenantContext _tenant;
    private readonly IEventBus _bus;
    private readonly IUsageThresholdSource _thresholds;
    private readonly TimeProvider _time;
    private readonly ILogger<TallyService> _logger;
    private readonly TallyOptions _o;
    private readonly Channel<BufferedUsage> _buffer;
    private readonly SemaphoreSlim _flushGate = new(1, 1);
    private readonly SemaphoreSlim _rollupGate = new(1, 1);

    public TallyService(ITallyDbFactory dbf, ITenantContext tenant, IEventBus bus, IUsageThresholdSource thresholds, IOptions<TallyOptions> options, TimeProvider time, ILogger<TallyService> logger)
    {
        (_dbf, _tenant, _bus, _thresholds, _time, _logger, _o) = (dbf, tenant, bus, thresholds, time, logger, options.Value);
        _buffer = Channel.CreateBounded<BufferedUsage>(new BoundedChannelOptions(_o.BufferCapacity) { FullMode = BoundedChannelFullMode.Wait, SingleReader = false });
    }

    [GeneratedRegex(@"^[a-z0-9][a-z0-9._\-]{0,99}$")]
    private static partial Regex MetricKeyRegex();

    // ---- write ---------------------------------------------------------------------------------------------

    public async ValueTask RecordUsageAsync(string tenantId, string metricKey, decimal quantity, DateTimeOffset? timestamp = null, string? idempotencyKey = null, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(tenantId)) throw new UsageRejectedException("Tenant id is required.");
        if (!MetricKeyRegex().IsMatch(metricKey ?? "")) throw new UsageRejectedException($"Metric key '{metricKey}' must be 1-100 chars of [a-z0-9._-], starting with a letter or digit.");
        if (Math.Abs(quantity) > 1_000_000_000_000m) throw new UsageRejectedException("Quantity is out of range.");
        if (idempotencyKey is { Length: > 200 }) throw new UsageRejectedException("Idempotency key is too long.");

        var now = _time.GetUtcNow();
        var at = (timestamp ?? now).ToUniversalTime();
        if (at > now + _o.MaxFutureSkew) throw new UsageRejectedException("Timestamp is in the future.");
        if (at < now - _o.MaxEventAge) throw new UsageRejectedException($"Timestamp is older than the accepted window ({_o.MaxEventAge.TotalDays:0} days).");

        var item = new BufferedUsage(tenantId, metricKey, quantity, at, idempotencyKey);
        if (_o.Synchronous) { await WriteBatchAsync([item], ct); return; }
        await _buffer.Writer.WriteAsync(item, ct); // waits (never drops) when the buffer is full — billing data must not be silently lost
    }

    public async Task FlushAsync(CancellationToken ct = default)
    {
        await _flushGate.WaitAsync(ct);
        try
        {
            while (true)
            {
                var batch = new List<BufferedUsage>(_o.MaxBatchSize);
                while (batch.Count < _o.MaxBatchSize && _buffer.Reader.TryRead(out var item)) batch.Add(item);
                if (batch.Count == 0) return;
                try { await WriteBatchAsync(batch, ct); }
                catch
                {
                    foreach (var b in batch) _buffer.Writer.TryWrite(b); // keep them for the next attempt
                    throw;
                }
            }
        }
        finally { _flushGate.Release(); }
    }

    private async Task WriteBatchAsync(IReadOnlyList<BufferedUsage> batch, CancellationToken ct)
    {
        var now = _time.GetUtcNow();
        await using (var db = _dbf.CreateSystem())
        {
            // de-duplicate on idempotency keys, both inside the batch and against what is already stored
            var seen = new HashSet<(string, string)>();
            var fresh = batch.Where(b => b.IdempotencyKey is null || seen.Add((b.TenantId, b.IdempotencyKey))).ToList();
            var keys = fresh.Where(b => b.IdempotencyKey is not null).Select(b => b.IdempotencyKey!).Distinct().ToList();
            var existing = keys.Count == 0 ? [] : (await db.Events.Where(e => e.IdempotencyKey != null && keys.Contains(e.IdempotencyKey)).Select(e => new { e.TenantId, e.IdempotencyKey }).ToListAsync(ct))
                .Select(e => (e.TenantId, e.IdempotencyKey!)).ToHashSet();

            foreach (var b in fresh.Where(b => b.IdempotencyKey is null || !existing.Contains((b.TenantId, b.IdempotencyKey))))
                db.Events.Add(new UsageEventRow { TenantId = b.TenantId, MetricKey = b.MetricKey, Quantity = b.Quantity, OccurredAt = b.OccurredAt, RecordedAt = now, IdempotencyKey = b.IdempotencyKey });
            await db.SaveChangesAsync(ct);
        }

        foreach (var pair in batch.Select(b => (b.TenantId, b.MetricKey)).Distinct())
            try { await EvaluateThresholdsAsync(pair.TenantId, pair.MetricKey, ct); }
            catch (Exception ex) when (ex is not OperationCanceledException) { _logger.LogError(ex, "Threshold evaluation failed for {Tenant}/{Metric}", pair.TenantId, pair.MetricKey); }
    }

    // ---- thresholds ----------------------------------------------------------------------------------------

    private async Task EvaluateThresholdsAsync(string tenantId, string metricKey, CancellationToken ct)
    {
        var thresholds = await _thresholds.GetThresholdsAsync(tenantId, metricKey, ct);
        if (thresholds.Count == 0) return;
        var now = _time.GetUtcNow();

        foreach (var t in thresholds)
        {
            var period = Periods.Containing(t.Period, now, t.AnchorDay);
            var usage = await TotalCore(tenantId, metricKey, period.Start, period.End, ct);
            if (usage < t.Limit) continue;

            await using var db = _dbf.CreateSystem();
            if (await db.Notifications.AnyAsync(n => n.TenantId == tenantId && n.MetricKey == metricKey && n.ThresholdName == t.Name && n.PeriodStart == period.Start, ct)) continue;
            db.Notifications.Add(new ThresholdNotificationRow { TenantId = tenantId, MetricKey = metricKey, ThresholdName = t.Name, PeriodStart = period.Start, NotifiedAt = now, Usage = usage });
            try { await db.SaveChangesAsync(ct); }
            catch (DbUpdateException) { continue; } // another instance recorded the crossing first

            await _bus.PublishAsync(new UsageThresholdCrossed(tenantId, metricKey, t.Name, period.Start, period.End, t.Limit, usage, now), new PublishOptions { TenantId = tenantId }, ct);
        }
    }

    // ---- rollups & retention -------------------------------------------------------------------------------

    public async Task<int> RollupAsync(CancellationToken ct = default)
    {
        await _rollupGate.WaitAsync(ct);
        try
        {
            var total = 0;
            while (true)
            {
                await using var db = _dbf.CreateSystem();
                var events = await db.Events.Where(e => !e.RolledUp).OrderBy(e => e.Sequence).Take(_o.RollupBatchSize).ToListAsync(ct);
                if (events.Count == 0) return total;

                foreach (var g in events.GroupBy(e => (e.TenantId, e.MetricKey, Bucket: Periods.HourFloor(e.OccurredAt))))
                {
                    var row = await db.Hourly.SingleOrDefaultAsync(r => r.TenantId == g.Key.TenantId && r.MetricKey == g.Key.MetricKey && r.BucketStart == g.Key.Bucket, ct);
                    if (row is null) db.Hourly.Add(row = new HourlyRollupRow { TenantId = g.Key.TenantId, MetricKey = g.Key.MetricKey, BucketStart = g.Key.Bucket });
                    row.Quantity += g.Sum(e => e.Quantity); row.Events += g.Count();
                }
                foreach (var g in events.GroupBy(e => (e.TenantId, e.MetricKey, Bucket: Periods.DayFloor(e.OccurredAt))))
                {
                    var row = await db.Daily.SingleOrDefaultAsync(r => r.TenantId == g.Key.TenantId && r.MetricKey == g.Key.MetricKey && r.BucketStart == g.Key.Bucket, ct);
                    if (row is null) db.Daily.Add(row = new DailyRollupRow { TenantId = g.Key.TenantId, MetricKey = g.Key.MetricKey, BucketStart = g.Key.Bucket });
                    row.Quantity += g.Sum(e => e.Quantity); row.Events += g.Count();
                }

                foreach (var e in events) e.RolledUp = true;
                await db.SaveChangesAsync(ct); // buckets + "rolled up" flags commit together (and RolledUp is a concurrency token), so nothing is ever counted twice
                total += events.Count;
            }
        }
        finally { _rollupGate.Release(); }
    }

    public async Task<int> PruneEventsAsync(TimeSpan olderThan, CancellationToken ct = default)
    {
        await using var db = _dbf.CreateSystem();
        var cutoff = _time.GetUtcNow() - olderThan;
        var old = await db.Events.Where(e => e.RolledUp && e.OccurredAt < cutoff).ToListAsync(ct); // only rolled-up events: nothing is lost
        db.Events.RemoveRange(old);
        await db.SaveChangesAsync(ct);
        return old.Count;
    }

    // ---- query ---------------------------------------------------------------------------------------------

    public Task<decimal> GetTotalAsync(string metricKey, DateTimeOffset from, DateTimeOffset to, CancellationToken ct = default)
    {
        var tenantId = _tenant.RequireTenantId();
        RequireHourAligned(from, to);
        return TotalCore(tenantId, metricKey, from, to, ct, tenantScoped: true);
    }

    public Task<decimal> GetCurrentPeriodUsageAsync(string metricKey, PeriodKind period = PeriodKind.Monthly, int anchorDay = 1, DateTimeOffset? at = null, CancellationToken ct = default)
    {
        var p = Periods.Containing(period, at ?? _time.GetUtcNow(), anchorDay);
        return GetTotalAsync(metricKey, p.Start, p.End, ct);
    }

    public async Task<IReadOnlyList<UsagePoint>> GetSeriesAsync(string metricKey, DateTimeOffset from, DateTimeOffset to, Granularity granularity = Granularity.Day, CancellationToken ct = default)
    {
        var tenantId = _tenant.RequireTenantId();
        RequireHourAligned(from, to);
        if (granularity == Granularity.Day && (from != Periods.DayFloor(from) || to != Periods.DayFloor(to))) throw new ArgumentException("Daily series need day-aligned bounds.");

        await using var db = _dbf.CreateTenant();
        var points = new SortedDictionary<DateTimeOffset, (decimal Qty, long Events)>();
        void Add(DateTimeOffset b, decimal q, long n) => points[b] = points.TryGetValue(b, out var c) ? (c.Qty + q, c.Events + n) : (q, n);

        if (granularity == Granularity.Hour)
            foreach (var r in await db.Hourly.Where(r => r.MetricKey == metricKey && r.BucketStart >= from && r.BucketStart < to).ToListAsync(ct)) Add(r.BucketStart, r.Quantity, r.Events);
        else
            foreach (var r in await db.Daily.Where(r => r.MetricKey == metricKey && r.BucketStart >= from && r.BucketStart < to).ToListAsync(ct)) Add(r.BucketStart, r.Quantity, r.Events);

        foreach (var e in await db.Events.Where(e => e.MetricKey == metricKey && !e.RolledUp && e.OccurredAt >= from && e.OccurredAt < to).ToListAsync(ct))
            Add(granularity == Granularity.Hour ? Periods.HourFloor(e.OccurredAt) : Periods.DayFloor(e.OccurredAt), e.Quantity, 1);
        return [.. points.Select(p => new UsagePoint(p.Key, p.Value.Qty, p.Value.Events))];
    }

    public async Task<IReadOnlyList<string>> ListMetricsAsync(CancellationToken ct = default)
    {
        _tenant.RequireTenantId();
        await using var db = _dbf.CreateTenant();
        var rolled = await db.Hourly.Select(h => h.MetricKey).Distinct().ToListAsync(ct);
        var raw = await db.Events.Select(e => e.MetricKey).Distinct().ToListAsync(ct);
        return [.. rolled.Union(raw).Order(StringComparer.Ordinal)];
    }

    private async Task<decimal> TotalCore(string tenantId, string metricKey, DateTimeOffset from, DateTimeOffset to, CancellationToken ct, bool tenantScoped = false)
    {
        await using var db = tenantScoped ? _dbf.CreateTenant() : _dbf.CreateSystem();
        var rolled = (await db.Hourly.Where(r => r.TenantId == tenantId && r.MetricKey == metricKey && r.BucketStart >= from && r.BucketStart < to).Select(r => r.Quantity).ToListAsync(ct)).Sum();
        var pending = (await db.Events.Where(e => e.TenantId == tenantId && e.MetricKey == metricKey && !e.RolledUp && e.OccurredAt >= from && e.OccurredAt < to).Select(e => e.Quantity).ToListAsync(ct)).Sum();
        return rolled + pending; // rolled-up history + events the rollup hasn't reached yet: always current
    }

    private static void RequireHourAligned(DateTimeOffset from, DateTimeOffset to)
    {
        if (to <= from) throw new ArgumentException("'to' must be after 'from'.");
        if (from != Periods.HourFloor(from) || to != Periods.HourFloor(to)) throw new ArgumentException("Usage windows must be aligned to whole hours (rollups are hourly).");
    }

    // ---- background flushing / rollup timers -----------------------------------------------------------------

    internal async Task DrainAsync(CancellationToken ct) { try { await FlushAsync(ct); } catch (Exception ex) when (ex is not OperationCanceledException) { _logger.LogError(ex, "Usage flush failed; events stay buffered"); } }
}

internal sealed class ConfiguredThresholdSource(IOptions<TallyOptions> options) : IUsageThresholdSource
{
    public Task<IReadOnlyList<UsageThreshold>> GetThresholdsAsync(string tenantId, string metricKey, CancellationToken ct = default)
        => Task.FromResult<IReadOnlyList<UsageThreshold>>(options.Value.Thresholds.TryGetValue(metricKey, out var list) ? [.. list] : []);
}

/// <summary>Timer-driven flushing and rollups (until Metronome schedules them). Flushes the remaining buffer on shutdown.</summary>
internal sealed class TallyBackgroundService(TallyService service, IOptions<TallyOptions> options, TimeProvider time, ILogger<TallyBackgroundService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var flush = new PeriodicTimer(options.Value.FlushInterval, time);
        var rollup = new PeriodicTimer(options.Value.RollupInterval, time);
        var flushTask = Loop(flush, () => service.DrainAsync(stoppingToken), stoppingToken);
        var rollupTask = Loop(rollup, async () => { try { await service.RollupAsync(stoppingToken); } catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Usage rollup failed"); } }, stoppingToken);
        await Task.WhenAll(flushTask, rollupTask);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        await service.DrainAsync(cancellationToken); // don't lose what is buffered on graceful shutdown
    }

    private static async Task Loop(PeriodicTimer timer, Func<Task> body, CancellationToken ct)
    {
        try { while (await timer.WaitForNextTickAsync(ct)) await body(); }
        catch (OperationCanceledException) { }
    }
}
