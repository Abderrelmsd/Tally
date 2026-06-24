using Mesh;

namespace Tally;

public enum PeriodKind { Hourly, Daily, Weekly, Monthly, Yearly }

/// <summary>A half-open UTC window <c>[Start, End)</c>.</summary>
public readonly record struct UsagePeriod(DateTimeOffset Start, DateTimeOffset End)
{
    public bool Contains(DateTimeOffset t) => t >= Start && t < End;
}

public enum Granularity { Hour, Day }

public sealed record UsagePoint(DateTimeOffset BucketStart, decimal Quantity, long Events);

/// <summary>A limit on a metric over a period. Tally emits <see cref="UsageThresholdCrossed"/> once per (tenant, metric, threshold, period) when usage reaches it.</summary>
/// <param name="Name">Stable name, e.g. "warn-80" or "limit". Part of the de-duplication key.</param>
/// <param name="AnchorDay">For monthly periods: the day of month the period starts (1–28).</param>
public sealed record UsageThreshold(string Name, PeriodKind Period, decimal Limit, int AnchorDay = 1);

[EventName("tally.threshold-crossed")]
public sealed record UsageThresholdCrossed(string TenantId, string MetricKey, string ThresholdName, DateTimeOffset PeriodStart, DateTimeOffset PeriodEnd,
    decimal Limit, decimal Usage, DateTimeOffset CrossedAt);

public class TallyException(string message) : Exception(message);
public sealed class UsageRejectedException(string message) : TallyException(message);
