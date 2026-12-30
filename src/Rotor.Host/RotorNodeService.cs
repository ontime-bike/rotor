using Microsoft.Extensions.Diagnostics.HealthChecks;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Core.Dispatch;
using Rotor.Core.Storage;
using Rotor.Transport.Grpc;

namespace Rotor.Host;

/// <summary>Recovers the node before the server starts listening and disposes it after the server stops.</summary>
public sealed class RotorNodeService(
    RotorOptions options,
    IRotorStorage storage,
    IPartitionCoordinator coordinator,
    ITaskDispatcher dispatcher,
    TimeProvider time,
    ILogger<RotorNode> logger) : IHostedService
{
    private RotorNode? _node;

    public RotorNode Node => _node ?? throw new InvalidOperationException("The node has not started.");

    public bool IsStarted => _node is not null;

    public async Task StartAsync(CancellationToken cancellationToken) =>
        _node = await RotorNode.StartAsync(
            options, storage, coordinator, dispatcher, time, logger, cancellationToken);

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_node is not null)
        {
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

        var faulted = service.Node.FaultedPartitions;
        return Task.FromResult(faulted.Count == 0
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy($"Faulted partitions: {string.Join(", ", faulted)}. Restart to recover."));
    }
}
