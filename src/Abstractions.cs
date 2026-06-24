namespace Tally;

/// <summary>Write side: cheap, buffered usage ingestion.</summary>
public interface IUsageRecorder
{
    /// <summary>
    /// Records <paramref name="quantity"/> units of <paramref name="metricKey"/> for a tenant. Returns once the event is buffered (very fast); the
    /// buffer is flushed to storage in batches. Use <paramref name="idempotencyKey"/> to make retries safe.
    /// Negative quantities are allowed (corrections/credits).
    /// </summary>
    /// <exception cref="UsageRejectedException">Invalid metric key/quantity or a timestamp outside the accepted window.</exception>
    ValueTask RecordUsageAsync(string tenantId, string metricKey, decimal quantity, DateTimeOffset? timestamp = null, string? idempotencyKey = null, CancellationToken cancellationToken = default);

    /// <summary>Writes everything buffered so far to storage (graceful shutdown, tests, "read your writes" flows) and evaluates thresholds.</summary>
    Task FlushAsync(CancellationToken cancellationToken = default);
}

/// <summary>Read side: usage for billing and quota checks. Acts on the ambient Bedrock tenant.</summary>
public interface IUsageQuery
{
    /// <summary>Total for a window. Both bounds must be hour-aligned (rollups are hourly). Includes events not yet rolled up, so it is current.</summary>
    Task<decimal> GetTotalAsync(string metricKey, DateTimeOffset from, DateTimeOffset to, CancellationToken cancellationToken = default);

    /// <summary>Usage in the billing period containing "now" (or <paramref name="at"/>).</summary>
    Task<decimal> GetCurrentPeriodUsageAsync(string metricKey, PeriodKind period = PeriodKind.Monthly, int anchorDay = 1, DateTimeOffset? at = null, CancellationToken cancellationToken = default);

    /// <summary>Per-hour or per-day buckets (gaps are omitted).</summary>
    Task<IReadOnlyList<UsagePoint>> GetSeriesAsync(string metricKey, DateTimeOffset from, DateTimeOffset to, Granularity granularity = Granularity.Day, CancellationToken cancellationToken = default);

    Task<IReadOnlyList<string>> ListMetricsAsync(CancellationToken cancellationToken = default);
}

/// <summary>Rollup + retention jobs. Run from Metronome once it exists; until then <c>AddTallyBackgroundJobs</c> drives them with a timer.</summary>
public interface IUsageMaintenance
{
    /// <summary>Aggregates raw events since the watermark into hourly and daily buckets (all tenants; system context). Idempotent and safe to call often. Returns events processed.</summary>
    Task<int> RollupAsync(CancellationToken cancellationToken = default);

    /// <summary>Deletes (hard) raw events older than the cutoff that have already been rolled up. Returns how many.</summary>
    Task<int> PruneEventsAsync(TimeSpan olderThan, CancellationToken cancellationToken = default);
}

/// <summary>Where thresholds come from (e.g. Gate's plan/quota policy). The default reads <see cref="TallyOptions.Thresholds"/>.</summary>
public interface IUsageThresholdSource
{
    Task<IReadOnlyList<UsageThreshold>> GetThresholdsAsync(string tenantId, string metricKey, CancellationToken cancellationToken = default);
}
