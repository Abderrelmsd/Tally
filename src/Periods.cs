namespace Tally;

/// <summary>Billing-period arithmetic in UTC.</summary>
public static class Periods
{
    /// <summary>The period of <paramref name="kind"/> containing <paramref name="at"/>. Weekly weeks start Monday; monthly periods start on <paramref name="anchorDay"/> (1–28).</summary>
    public static UsagePeriod Containing(PeriodKind kind, DateTimeOffset at, int anchorDay = 1)
    {
        var t = at.ToUniversalTime();
        switch (kind)
        {
            case PeriodKind.Hourly:
                var h = new DateTimeOffset(t.Year, t.Month, t.Day, t.Hour, 0, 0, TimeSpan.Zero);
                return new(h, h.AddHours(1));
            case PeriodKind.Daily:
                var d = new DateTimeOffset(t.Year, t.Month, t.Day, 0, 0, 0, TimeSpan.Zero);
                return new(d, d.AddDays(1));
            case PeriodKind.Weekly:
                var day = new DateTimeOffset(t.Year, t.Month, t.Day, 0, 0, 0, TimeSpan.Zero);
                var start = day.AddDays(-(((int)day.DayOfWeek + 6) % 7));
                return new(start, start.AddDays(7));
            case PeriodKind.Monthly:
                if (anchorDay is < 1 or > 28) throw new ArgumentOutOfRangeException(nameof(anchorDay), "Anchor day must be 1–28 so every month has it.");
                var thisMonth = new DateTimeOffset(t.Year, t.Month, anchorDay, 0, 0, 0, TimeSpan.Zero);
                var s = t >= thisMonth ? thisMonth : thisMonth.AddMonths(-1);
                return new(s, s.AddMonths(1));
            case PeriodKind.Yearly:
                var y = new DateTimeOffset(t.Year, 1, 1, 0, 0, 0, TimeSpan.Zero);
                return new(y, y.AddYears(1));
            default: throw new ArgumentOutOfRangeException(nameof(kind));
        }
    }

    internal static DateTimeOffset HourFloor(DateTimeOffset t) => Containing(PeriodKind.Hourly, t).Start;
    internal static DateTimeOffset DayFloor(DateTimeOffset t) => Containing(PeriodKind.Daily, t).Start;
}
