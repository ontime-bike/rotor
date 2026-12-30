using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using Rotor.Cluster.Distributed;
using Rotor.Cluster.SingleNode;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Transport.Grpc;

namespace Rotor.Host;

public static class RotorHost
{
    public static WebApplication Build(string[] args, Action<IServiceCollection>? configure = null)
    {
        var builder = WebApplication.CreateBuilder(args);
        var options = BuildOptions(builder.Configuration.GetSection("Rotor"));

        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(TimeProvider.System);
        var storageSection = builder.Configuration.GetSection("Rotor:Storage");
        builder.Services.AddSingleton(_ => CreateStorage(storageSection));
        var cluster = builder.Configuration.GetSection("Rotor:Cluster");
        var distributed = IsDistributed(cluster, storageSection, options);
        if (distributed)
        {
            AddDistributed(builder.Services, cluster, storageSection);
        }
        else
        {
            builder.Services.AddSingleton<IPartitionCoordinator, SingleNodeCoordinator>();
        }

        builder.Services.AddSingleton(services => new RotorRouter(
            services.GetRequiredService<Func<RotorNode>>(), services.GetService<IPartitionLocator>()));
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

        configure?.Invoke(builder.Services);
        var app = builder.Build();
        if (distributed)
        {
            app.MapGrpcService<RotorClusterService>();
        }

        app.MapGrpcService<RotorGrpcService>();
        app.MapGrpcHealthChecksService();
        app.MapHealthChecks("/health/live", new() { Predicate = _ => false });
        app.MapHealthChecks("/health/ready", new() { Predicate = check => check.Tags.Contains("ready") });
        return app;
    }

    private static RotorOptions BuildOptions(IConfigurationSection section)
    {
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

    private static bool IsDistributed(IConfigurationSection cluster, IConfigurationSection storage, RotorOptions options)
    {
        var mode = cluster["Mode"] ?? "SingleNode";
        if (mode.Equals("SingleNode", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        if (!mode.Equals("Distributed", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Rotor:Cluster:Mode '{mode}' is not supported.");
        }

        // Failover needs storage that every node reaches and that fences off former owners.
        if (!"AzureBlob".Equals(storage["Provider"], StringComparison.OrdinalIgnoreCase)
            || options.Durability.Mode == DurabilityMode.None)
        {
            throw new InvalidOperationException("Distributed mode requires AzureBlob storage and a durability mode.");
        }

        return true;
    }

    private static void AddDistributed(
        IServiceCollection services, IConfigurationSection cluster, IConfigurationSection storage)
    {
        var address = cluster["AdvertisedAddress"];
        if (string.IsNullOrEmpty(address))
        {
            throw new InvalidOperationException(
                "Rotor:Cluster:AdvertisedAddress must give the gRPC URL other nodes reach this one at.");
        }

        var lease = TimeSpan.FromSeconds(cluster.GetValue("LeaseDurationSeconds", 15));
        if (lease < TimeSpan.FromSeconds(15) || lease > TimeSpan.FromSeconds(60))
        {
            throw new InvalidOperationException("Rotor:Cluster:LeaseDurationSeconds must be between 15 and 60.");
        }

        var nodeId = cluster["NodeId"] is { Length: > 0 } configured
            ? configured
            : $"{Environment.MachineName}-{Guid.NewGuid():N}";
        services.AddSingleton(new DistributedOptions { Node = new ClusterNode(nodeId, address), LeaseDuration = lease });
        services.AddSingleton<IClusterStore>(_ => new AzureBlobClusterStore(
            cluster["ConnectionString"] is { Length: > 0 } own ? own : ConnectionString(storage), Container(storage)));
        services.AddSingleton<DistributedCoordinator>();
        services.AddSingleton<IPartitionCoordinator>(p => p.GetRequiredService<DistributedCoordinator>());
        services.AddSingleton<IPartitionLocator>(p => p.GetRequiredService<DistributedCoordinator>());
    }

    private static string ConnectionString(IConfigurationSection storage) =>
        storage["ConnectionString"] is { } value && value.Contains('=')
            ? value
            : throw new InvalidOperationException("Rotor:Storage:ConnectionString must be an Azure Storage connection string.");

    private static string Container(IConfigurationSection storage) => storage["Container"] ?? "rotor";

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
            "AZUREBLOB" => new Storage.AzureBlob.AzureBlobStorage(ConnectionString(storage), Container(storage)),
            var other => throw new InvalidOperationException($"Rotor:Storage:Provider '{other}' is not supported.")
        };
}
