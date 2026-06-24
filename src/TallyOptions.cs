namespace Tally;

public sealed class TallyOptions
{
    public const string SectionName = "Tally";

    public int BufferCapacity { get; set; } = 100_000;
    public int MaxBatchSize { get; set; } = 1_000;
    public TimeSpan FlushInterval { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan RollupInterval { get; set; } = TimeSpan.FromMinutes(5);
    public int RollupBatchSize { get; set; } = 5_000;

    /// <summary>Older timestamps are rejected (protects rollups from writes into long-closed periods).</summary>
    public TimeSpan MaxEventAge { get; set; } = TimeSpan.FromDays(40);
    public TimeSpan MaxFutureSkew { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Write straight to storage instead of buffering (durable, slower). Useful when losing a buffered event on a crash is unacceptable.</summary>
    public bool Synchronous { get; set; }

    /// <summary>Thresholds applied to every tenant, by metric key (use an <see cref="IUsageThresholdSource"/> for per-tenant/plan limits).</summary>
    public Dictionary<string, List<UsageThreshold>> Thresholds { get; set; } = [];
}
