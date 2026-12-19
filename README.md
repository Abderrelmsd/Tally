# Tally

Usage metering. Tally ingests usage events (API calls, storage, tokens, anything countable), aggregates them, and tells you when a tenant crosses a limit. It feeds billing and quotas.

Use it whenever you charge for, or cap, how much a tenant uses.

## Install

```bash
dotnet add package abderrelmsd.Tally
```

## Quick start

```csharp
services.AddMesh(); services.AddBedrock(o => { /* ... */ });
services.AddTally(o => o.Thresholds["api.calls"] = [new("warn-80", PeriodKind.Monthly, 8_000), new("limit", PeriodKind.Monthly, 10_000)]);
services.AddTallyBedrockData();
services.AddTallyBackgroundJobs();        // timer-driven flush and rollup, until Metronome schedules them

await recorder.RecordUsageAsync(tenantId, "api.calls", 1, idempotencyKey: requestId);          // buffered and batched
var used = await query.GetCurrentPeriodUsageAsync("api.calls", PeriodKind.Monthly, anchorDay: 15);   // ambient tenant, always current
bus.Subscribe<UsageThresholdCrossed>((e, _, _) => { /* Gate, billing, alerting */ return Task.CompletedTask; });
```

## Recording usage

`RecordUsageAsync(tenantId, metric, quantity, ...)` takes the tenant explicitly (services often record usage on behalf of a tenant). Metric keys are validated, timestamps are bounded (`MaxFutureSkew`, `MaxEventAge`), and negative quantities are allowed for corrections. Idempotency keys de-duplicate retries per tenant.

Writes go into a bounded in-memory buffer and are flushed to the database in batches. A full buffer **applies back-pressure and never drops events**, because billing data must not vanish silently. The trade-off is that a hard crash loses whatever is still in the buffer; set `Synchronous = true` to write through when that is not acceptable. A graceful shutdown drains the buffer.

## Rollups and queries

Raw events are kept for audits and disputes. `IUsageMaintenance.RollupAsync` folds them into hourly and daily buckets, in the same transaction that flags each event as rolled up, so nothing is counted twice even if two rollups run at once. Run it from Metronome, or use the built-in timer.

Queries are **always current**: rolled-up buckets plus the events not yet rolled up, so quota decisions never wait for the next rollup. Windows are hour-aligned, and `Periods` provides hourly, daily, weekly, monthly (anchored to a day of the month) and yearly windows.

`PruneEventsAsync` hard-deletes old events that were already rolled up. Buckets stay.

## Thresholds

Thresholds come from options or your own `IUsageThresholdSource` (for example plan limits). After each flush, Tally evaluates the affected tenant and metric pairs and publishes `tally.threshold-crossed` on Mesh **once** per tenant, metric, threshold and period. A notification table enforces this, so restarts and multiple instances do not repeat it. A failing threshold source never blocks ingestion.

## Tenancy

All tables are Bedrock tenant-scoped with RLS. Background flush, rollup and threshold work has no ambient tenant, so it uses Bedrock's system context and stamps tenant ids explicitly. Tenant queries use the normal RLS-scoped path.

## Configuration

Section `Tally`.

| Option | Default | Meaning |
|---|---|---|
| `BufferCapacity` | `100000` | Events the in-memory buffer holds before applying back-pressure |
| `MaxBatchSize` | `1000` | Events per database flush |
| `FlushInterval` | `1 s` | How often the buffer is flushed |
| `RollupInterval` | `5 min` | How often the built-in timer rolls up |
| `RollupBatchSize` | `5000` | Events folded per rollup batch |
| `MaxEventAge` | `40 days` | Oldest accepted timestamp |
| `MaxFutureSkew` | `5 min` | Furthest-future accepted timestamp |
| `Synchronous` | `false` | Write through instead of buffering |
| `Thresholds` | empty | Per-metric thresholds |

## Not included yet

Leader election for rollups (the concurrency flag makes concurrent rollups safe, but one of them wastes work; a single Metronome-scheduled job is the intended deployment) and billing-grade re-rating (Settle and billing consume the buckets).

## Depends on

Bedrock, Mesh.
