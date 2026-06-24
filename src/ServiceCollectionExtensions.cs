using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Bedrock;
using Tally.Data;

namespace Tally;

public static class ServiceCollectionExtensions
{
    /// <summary>Registers Tally (recorder, query, maintenance). Requires Bedrock and Mesh; add storage with <see cref="AddTallyBedrockData"/>.</summary>
    public static IServiceCollection AddTally(this IServiceCollection services, Action<TallyOptions>? configure = null)
    {
        var o = services.AddOptions<TallyOptions>();
        if (configure is not null) o.Configure(configure);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IUsageThresholdSource, ConfiguredThresholdSource>();
        services.TryAddSingleton<TallyService>();
        services.TryAddSingleton<IUsageRecorder>(sp => sp.GetRequiredService<TallyService>());
        services.TryAddSingleton<IUsageQuery>(sp => sp.GetRequiredService<TallyService>());
        services.TryAddSingleton<IUsageMaintenance>(sp => sp.GetRequiredService<TallyService>());
        return services;
    }

    public static IServiceCollection AddTallyBedrockData(this IServiceCollection services)
    {
        services.AddBedrockDbContext<TallyDb>();
        services.TryAddSingleton<ITallyDbFactory, BedrockTallyDbFactory>();
        return services;
    }

    /// <summary>Timer-driven flush + rollup (an internal timer until Metronome exists). Skip it when a scheduler calls <see cref="IUsageMaintenance.RollupAsync"/> and <see cref="IUsageRecorder.FlushAsync"/> itself.</summary>
    public static IServiceCollection AddTallyBackgroundJobs(this IServiceCollection services)
        => services.AddHostedService<TallyBackgroundService>();
}
