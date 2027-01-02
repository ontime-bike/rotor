using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Core.Dispatch;
using Rotor.Core.Storage;
using Rotor.Transport.Grpc;

namespace Rotor.Host;

/// <summary>
/// Recovers the node before the server starts listening and disposes it after the server stops. A node of a cluster
/// hands its partitions over while the server still listens, so that it can forward requests to their new owners.
/// </summary>
public sealed class RotorNodeService(
    RotorOptions options,
    IRotorStorage storage,
    IPartitionCoordinator coordinator,
    ITaskDispatcher dispatcher,
    TimeProvider time,
    ILogger<RotorNode> logger,
    IConfiguration configuration,
    IHostApplicationLifetime lifetime,
    GrpcTaskDispatcher consumers,
    StreamShutdown streams,
    IOptions<HostOptions> host,
    IPartitionLocator? locator = null) : IHostedLifecycleService
{
    private static readonly TimeSpan DrainPollInterval = TimeSpan.FromMilliseconds(50);

    private RotorNode? _node;
    private readonly Lock _gate = new();
    private Task? _draining;
    private readonly TimeSpan _drainTimeout = ReadDrainTimeout(configuration);

    public RotorNode Node => _node ?? throw new InvalidOperationException("The node has not started.");

    public bool IsStarted => _node is not null;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _node = await RotorNode.StartAsync(
            options, storage, coordinator, dispatcher, time, logger, cancellationToken);

        // A signal announces the shutdown before StoppingAsync is called.
        lifetime.ApplicationStopping.Register(() => _ = DrainAsync());
    }

    public bool IsClustered => locator is not null;

    public bool IsStopping { get; private set; }

    public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StoppingAsync(CancellationToken cancellationToken)
    {
        await DrainAsync().WaitAsync(cancellationToken);
        if (IsClustered)
        {
            await StopAsync(cancellationToken);
        }
    }

    /// <summary>
    /// Stops dispatching, waits a little for the tasks in flight to be answered, and then closes the streams.
    /// </summary>
    private Task DrainAsync()
    {
        lock (_gate)
        {
            return _draining ??= RunAsync();
        }

        async Task RunAsync()
        {
            IsStopping = true;
            consumers.Pause();
            _node?.PauseDispatch();
            try
            {
                if (_node is not null && _drainTimeout > TimeSpan.Zero)
                {
                    using var deadline = new CancellationTokenSource(_drainTimeout);
                    var busy = true;
                    while (busy)
                    {
                        busy = consumers.CountOutstanding() + await _node.CountInFlightAsync(deadline.Token) > 0;

                        // Also after the last one, for its result to be written.
                        await Task.Delay(DrainPollInterval, deadline.Token);
                    }
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Could not drain the node");
            }
            finally
            {
                await streams.CloseAsync();
            }
        }
    }

    private static TimeSpan ReadDrainTimeout(IConfiguration configuration)
    {
        var seconds = configuration.GetValue("Rotor:DrainTimeoutSeconds", 5);
        ArgumentOutOfRangeException.ThrowIfNegative(seconds);
        return TimeSpan.FromSeconds(seconds);
    }

    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_node is not null)
        {
            // The rest of the shutdown timeout is for releasing the leases and stopping the server.
            _node.LimitSnapshotsOnClose(host.Value.ShutdownTimeout * 2 / 3);
            await _node.DisposeAsync();
        }
    }
}

internal sealed class RotorHealthCheck(RotorNodeService service) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        if (!service.IsStarted)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("The node has not started."));
        }

        if (service.IsStopping)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("The node is stopping."));
        }

        var faulted = service.Node.FaultedPartitions;
        return Task.FromResult(faulted.Count == 0
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy($"Faulted partitions: {string.Join(", ", faulted)}.{(service.IsClustered ? "" : " Restart to recover.")}"));
    }
}
