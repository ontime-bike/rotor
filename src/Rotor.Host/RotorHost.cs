using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using Rotor.Core;
using Rotor.Transport.Grpc;

namespace Rotor.Host;

public static class RotorHost
{
    public static WebApplication Build(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        var options = BuildOptions(builder.Configuration.GetSection("Rotor"));

        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(TimeProvider.System);
        builder.Services.AddSingleton(CreateStorage(builder.Configuration.GetSection("Rotor:Storage")));
        builder.Services.AddSingleton<GrpcTaskDispatcher>();
        builder.Services.AddSingleton<RotorNodeService>();
        builder.Services.AddSingleton<Func<RotorNode>>(services => () => services.GetRequiredService<RotorNodeService>().Node);
        builder.Services.AddHostedService(services => services.GetRequiredService<RotorNodeService>());
        builder.Services.AddGrpc();
        builder.Services.AddGrpcHealthChecks().AddCheck<RotorHealthCheck>("rotor", tags: ["ready"]);

        // Exported only when OTEL_EXPORTER_OTLP_ENDPOINT is set.
        if (builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"] is not null)
        {
            builder.Services.AddOpenTelemetry()
                .ConfigureResource(resource => resource.AddService("rotor"))
                .WithMetrics(metrics => metrics
                    .AddMeter(RotorMetrics.MeterName, "System.Runtime")
                    .AddOtlpExporter());
        }

        var app = builder.Build();
        app.MapGrpcService<RotorGrpcService>();
        app.MapGrpcHealthChecksService();
        app.MapHealthChecks("/health/live", new() { Predicate = _ => false });
        app.MapHealthChecks("/health/ready", new() { Predicate = check => check.Tags.Contains("ready") });
        return app;
    }

    private static RotorOptions BuildOptions(IConfigurationSection section)
    {
        RequireValue(section, "Cluster:Mode", "SingleNode");
        RequireValue(section, "Transport:Provider", "Grpc");

        var options = section.Get<RotorOptions>() ?? new RotorOptions();
        var storage = section.GetSection("Storage");
        options = new RotorOptions
        {
            PartitionCount = options.PartitionCount,
            SlotGranularityMs = options.SlotGranularityMs,
            DefaultLeaseDurationMs = options.DefaultLeaseDurationMs,
            MaxInFlightPerPartition = options.MaxInFlightPerPartition,
            ChannelCapacity = options.ChannelCapacity,
            SnapshotIntervalOps = storage.GetValue("SnapshotIntervalOps", options.SnapshotIntervalOps),
            SnapshotIntervalSeconds = storage.GetValue("SnapshotIntervalSeconds", options.SnapshotIntervalSeconds),
            Durability = options.Durability
        };
        options.Validate();
        return options;
    }

    private static void RequireValue(IConfigurationSection section, string key, string supported)
    {
        if (section[key] is { } value && !value.Equals(supported, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Rotor:{key} '{value}' is not supported; use '{supported}'.");
        }
    }

    private static Core.Storage.IRotorStorage CreateStorage(IConfigurationSection storage) =>
        (storage["Provider"] ?? "FileSystem").ToUpperInvariant() switch
        {
            "MEMORY" => new Storage.Memory.MemoryStorage(),
            "FILESYSTEM" => new Storage.FileSystem.FileSystemStorage(storage["ConnectionString"] ?? "./data/rotor"),
            var other => throw new InvalidOperationException($"Rotor:Storage:Provider '{other}' is not supported.")
        };
}
