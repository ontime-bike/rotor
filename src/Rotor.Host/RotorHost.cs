using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using Rotor.Cluster.Distributed;
using Rotor.Cluster.SingleNode;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Core.Dispatch;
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

        RotorSecurity.Configure(builder, distributed);
        if (distributed)
        {
            // Frees the room held for a node that vanished without closing its connection.
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Limits.Http2.KeepAlivePingDelay = TimeSpan.FromSeconds(10);
                kestrel.Limits.Http2.KeepAlivePingTimeout = TimeSpan.FromSeconds(10);
            });
        }

        builder.Services.AddSingleton(services => new RotorRouter(
            services.GetRequiredService<Func<RotorNode>>(),
            services.GetService<IPartitionLocator>(),
            services.GetService<ClusterConnector>()));
        builder.Services.AddSingleton<GrpcTaskDispatcher>();
        if (distributed)
        {
            builder.Services.AddSingleton<ITaskDispatcher, ClusterTaskDispatcher>();
        }
        else
        {
            builder.Services.AddSingleton<ITaskDispatcher>(services => services.GetRequiredService<GrpcTaskDispatcher>());
        }

        builder.Services.AddSingleton<RotorNodeService>();
        builder.Services.AddSingleton<Func<RotorNode>>(services => () => services.GetRequiredService<RotorNodeService>().Node);
        builder.Services.AddHostedService(services => services.GetRequiredService<RotorNodeService>());
        // A relayed task is a little larger than the request that enqueued it, which may be at the default limit.
        var grpcServices = builder.Services.AddGrpc()
            .AddServiceOptions<RotorClusterService>(grpc => grpc.MaxReceiveMessageSize = 8 * 1024 * 1024);
        if (RotorSecurity.ClientToken(builder.Configuration) is { } clientToken)
        {
            grpcServices.AddServiceOptions<RotorGrpcService>(
                grpc => grpc.Interceptors.Add<BearerTokenInterceptor>(clientToken));
        }

        if (RotorSecurity.ClusterToken(builder.Configuration) is { } clusterToken)
        {
            grpcServices.AddServiceOptions<RotorClusterService>(
                grpc => grpc.Interceptors.Add<BearerTokenInterceptor>(clusterToken));
        }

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
        RotorSecurity.IsolateClusterService(app);
        if (distributed)
        {
            if (!RotorSecurity.AuthenticatesNodes(app.Configuration))
            {
                app.Logger.LogWarning("The internal gRPC port accepts any caller; keep it private");
            }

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
            Durability = options.Durability,
            QueueRefreshIntervalMs = options.QueueRefreshIntervalMs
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
