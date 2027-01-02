using Amazon;
using Amazon.Runtime;
using Amazon.S3;
using Azure.Core;
using Azure.Identity;
using Azure.Storage.Blobs;
using k8s;
using Microsoft.Extensions.DependencyInjection.Extensions;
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

        // Within the 60 s that Kubernetes allows by default. Two thirds of it are for the snapshots of the partitions.
        var shutdownTimeout = builder.Configuration.GetValue("Rotor:ShutdownTimeoutSeconds", 50);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(shutdownTimeout);
        builder.Services.Configure<HostOptions>(host => host.ShutdownTimeout = TimeSpan.FromSeconds(shutdownTimeout));

        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(TimeProvider.System);
        var storageSection = builder.Configuration.GetSection("Rotor:Storage");
        // Used only where a ServiceUri is configured.
        builder.Services.TryAddSingleton<TokenCredential>(_ => new DefaultAzureCredential());
        builder.Services.AddSingleton(services => CreateStorage(storageSection, services));
        var cluster = builder.Configuration.GetSection("Rotor:Cluster");
        var distributed = IsDistributed(cluster, storageSection, options);
        RotorSecurity.Configure(builder, distributed);
        if (!distributed)
        {
            builder.Services.AddSingleton<IPartitionCoordinator, SingleNodeCoordinator>();
        }
        else
        {
            AddDistributed(builder.Services, cluster, storageSection);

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

        builder.Services.AddSingleton<StreamShutdown>();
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
            SnapshotOnCloseTimeoutSeconds = storage.GetValue(
                "SnapshotOnCloseTimeoutSeconds", options.SnapshotOnCloseTimeoutSeconds),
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
        if (storage["Provider"]?.ToUpperInvariant() is not ("AZUREBLOB" or "S3")
            || options.Durability.Mode == DurabilityMode.None)
        {
            throw new InvalidOperationException("Distributed mode requires AzureBlob or S3 storage and a durability mode.");
        }

        return true;
    }

    private static void AddDistributed(
        IServiceCollection services, IConfigurationSection cluster, IConfigurationSection storage)
    {
        var address = cluster["AdvertisedAddress"]!;
        var lease = TimeSpan.FromSeconds(cluster.GetValue("LeaseDurationSeconds", 15));
        if (lease < TimeSpan.FromSeconds(15) || lease > TimeSpan.FromSeconds(60))
        {
            throw new InvalidOperationException("Rotor:Cluster:LeaseDurationSeconds must be between 15 and 60.");
        }

        var nodeId = cluster["NodeId"] is { Length: > 0 } configured
            ? configured
            : $"{Environment.MachineName}-{Guid.NewGuid():N}";
        var rebalance = cluster.GetValue<int?>("RebalanceIntervalSeconds");
        var recoveries = cluster.GetValue("MaxConcurrentRecoveries", 4);
        if (rebalance <= 0 || recoveries <= 0)
        {
            throw new InvalidOperationException(
                "Rotor:Cluster:RebalanceIntervalSeconds and MaxConcurrentRecoveries must be positive.");
        }

        services.AddSingleton(new DistributedOptions
        {
            Node = new ClusterNode(nodeId, address),
            LeaseDuration = lease,
            RebalanceInterval = rebalance is { } seconds ? TimeSpan.FromSeconds(seconds) : null,
            MaxConcurrentRecoveries = recoveries
        });
        var store = cluster["Store"] is { } value && !string.IsNullOrWhiteSpace(value) ? value : storage["Provider"]!;
        switch (store.ToUpperInvariant())
        {
            case "AZUREBLOB":
                services.AddSingleton<IClusterStore>(p => new AzureBlobClusterStore(
                    ClusterContainer(cluster, storage, p.GetRequiredService<TokenCredential>)));
                break;
            case "S3":
                services.AddSingleton<IClusterStore>(_ => new S3ClusterStore(
                    S3Client(key => cluster[key] ?? storage[key]), cluster["Bucket"] ?? Bucket(storage)));
                break;
            case "KUBERNETES":
                services.AddSingleton<IClusterStore>(p => KubernetesStore(cluster, p.GetRequiredService<TimeProvider>()));
                break;
            default:
                throw new InvalidOperationException($"Rotor:Cluster:Store '{store}' is not supported.");
        }

        services.AddSingleton<DistributedCoordinator>();
        services.AddSingleton<IPartitionCoordinator>(p => p.GetRequiredService<DistributedCoordinator>());
        services.AddSingleton<IPartitionLocator>(p => p.GetRequiredService<DistributedCoordinator>());
    }

    private static KubernetesClusterStore KubernetesStore(IConfigurationSection cluster, TimeProvider time)
    {
        // A Kubeconfig wins over the pod's service account; without either, the default kubeconfig applies.
        var config = cluster["Kubeconfig"] is { Length: > 0 } path
            ? KubernetesClientConfiguration.BuildConfigFromConfigFile(path)
            : KubernetesClientConfiguration.IsInCluster()
                ? KubernetesClientConfiguration.InClusterConfig()
                : KubernetesClientConfiguration.BuildConfigFromConfigFile();
        var @namespace = cluster["Namespace"] is { Length: > 0 } configured ? configured : config.Namespace ?? "default";
        var prefix = cluster["LeasePrefix"] is { Length: > 0 } own ? own : "rotor";
        return new KubernetesClusterStore(new Kubernetes(config), @namespace, prefix, time);
    }

    // A ServiceUri wins over the storage ConnectionString, which appsettings.json fills with a directory.
    internal static BlobContainerClient StorageContainer(IConfigurationSection storage, Func<TokenCredential> credential)
    {
        if (storage["ServiceUri"] is { Length: > 0 })
        {
            return ContainerAt(storage, storage, credential);
        }

        return storage["ConnectionString"] is { } value && value.Contains('=')
            ? new BlobContainerClient(value, Container(storage))
            : throw new InvalidOperationException(
                "Rotor:Storage needs a ServiceUri or an Azure Storage connection string in ConnectionString.");
    }

    internal static BlobContainerClient ClusterContainer(
        IConfigurationSection cluster, IConfigurationSection storage, Func<TokenCredential> credential)
    {
        if (cluster["ConnectionString"] is { Length: > 0 } own)
        {
            return new BlobContainerClient(own, Container(storage));
        }

        return cluster["ServiceUri"] is { Length: > 0 }
            ? ContainerAt(cluster, storage, credential)
            : StorageContainer(storage, credential);
    }

    private static BlobContainerClient ContainerAt(
        IConfigurationSection section, IConfigurationSection storage, Func<TokenCredential> credential) =>
        Uri.TryCreate(section["ServiceUri"], UriKind.Absolute, out var uri) && uri.Scheme == Uri.UriSchemeHttps
            ? new BlobServiceClient(uri, credential()).GetBlobContainerClient(Container(storage))
            : throw new InvalidOperationException($"{section.Path}:ServiceUri must be an https URL.");

    private static string Container(IConfigurationSection storage) => storage["Container"] ?? "rotor";

    // Without an AccessKey the AWS default credential chain applies, which covers IAM roles and IRSA.
    private static AmazonS3Client S3Client(Func<string, string?> setting)
    {
        var config = new AmazonS3Config
        {
            ForcePathStyle = bool.TryParse(setting("ForcePathStyle"), out var pathStyle) && pathStyle
        };
        if (setting("ServiceUrl") is { Length: > 0 } url)
        {
            config.ServiceURL = url;
            config.AuthenticationRegion = setting("Region") ?? "us-east-1";
            // Not every S3-compatible store accepts the checksums the SDK adds by default.
            config.RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED;
            config.ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED;
        }
        else if (setting("Region") is { Length: > 0 } region)
        {
            config.RegionEndpoint = RegionEndpoint.GetBySystemName(region);
        }

        return setting("AccessKey") is { Length: > 0 } accessKey
            ? new AmazonS3Client(new BasicAWSCredentials(accessKey, setting("SecretKey")), config)
            : new AmazonS3Client(config);
    }

    private static string Bucket(IConfigurationSection storage) => storage["Bucket"] ?? "rotor";

    private static void RequireValue(IConfigurationSection section, string key, string supported)
    {
        if (section[key] is { } value && !value.Equals(supported, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Rotor:{key} '{value}' is not supported; use '{supported}'.");
        }
    }

    private static Core.Storage.IRotorStorage CreateStorage(IConfigurationSection storage, IServiceProvider services) =>
        (storage["Provider"] ?? "FileSystem").ToUpperInvariant() switch
        {
            "MEMORY" => new Storage.Memory.MemoryStorage(),
            "FILESYSTEM" => new Storage.FileSystem.FileSystemStorage(storage["ConnectionString"] ?? "./data/rotor"),
            "AZUREBLOB" => new Storage.AzureBlob.AzureBlobStorage(
                StorageContainer(storage, services.GetRequiredService<TokenCredential>)),
            "S3" => new Storage.S3.S3Storage(S3Client(key => storage[key]), Bucket(storage)),
            var other => throw new InvalidOperationException($"Rotor:Storage:Provider '{other}' is not supported.")
        };
}
