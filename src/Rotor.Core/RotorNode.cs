using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Rotor.Core.Cluster;
using Rotor.Core.Dispatch;
using Rotor.Core.Engine;
using Rotor.Core.Storage;

namespace Rotor.Core;

/// <summary>Hosts the partitions assigned to this process and routes requests to them.</summary>
public sealed class RotorNode : IAsyncDisposable
{
    private readonly int _partitionCount;
    private readonly Dictionary<int, PartitionEngine> _partitions;

    private RotorNode(int partitionCount, Dictionary<int, PartitionEngine> partitions)
    {
        _partitionCount = partitionCount;
        _partitions = partitions;
    }

    public static async Task<RotorNode> StartAsync(
        RotorOptions options,
        IRotorStorage storage,
        IPartitionCoordinator coordinator,
        ITaskDispatcher dispatcher,
        TimeProvider? timeProvider = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        options.Validate();
        if (options.Durability.Mode != DurabilityMode.None)
        {
            await storage.InitializeAsync(options.PartitionCount, cancellationToken);
        }

        var node = new RotorNode(options.PartitionCount, []);
        try
        {
            foreach (var assignment in await coordinator.AcquireAsync(options.PartitionCount, cancellationToken))
            {
                node._partitions.Add(
                    assignment.PartitionId,
                    await PartitionEngine.StartAsync(
                        assignment.PartitionId,
                        assignment.Epoch,
                        options,
                        storage,
                        dispatcher,
                        timeProvider ?? TimeProvider.System,
                        logger ?? NullLogger.Instance,
                        cancellationToken));
            }
        }
        catch
        {
            await node.DisposeAsync();
            throw;
        }

        return node;
    }

    public IReadOnlyList<int> FaultedPartitions =>
        _partitions.Where(p => p.Value.IsFaulted).Select(p => p.Key).Order().ToArray();

    public Task<bool> EnqueueAsync(
        string taskId,
        ReadOnlyMemory<byte> payload,
        DateTimeOffset scheduleAt,
        CancellationToken cancellationToken = default) =>
        Partition(taskId).EnqueueAsync(taskId, payload, scheduleAt.ToUnixTimeMilliseconds(), cancellationToken);

    public Task<RescheduleResult> RescheduleAsync(
        string taskId,
        long expectedVersion,
        DateTimeOffset newScheduleAt,
        ReadOnlyMemory<byte>? newPayload = null,
        CancellationToken cancellationToken = default) =>
        Partition(taskId).RescheduleAsync(
            taskId, expectedVersion, newScheduleAt.ToUnixTimeMilliseconds(), newPayload, cancellationToken);

    public Task<LeaseRenewal> RenewLeaseAsync(
        string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        Partition(taskId).RenewLeaseAsync(taskId, expectedVersion, cancellationToken);

    public Task<bool> DeleteAsync(string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        Partition(taskId).DeleteAsync(taskId, expectedVersion, cancellationToken);

    public Task<TaskItem?> GetAsync(string taskId, CancellationToken cancellationToken = default) =>
        Partition(taskId).GetAsync(taskId, cancellationToken);

    public async Task<PartitionStats> GetStatsAsync(CancellationToken cancellationToken = default)
    {
        var stats = await Task.WhenAll(_partitions.Values.Select(p => p.GetStatsAsync(cancellationToken)));
        return new PartitionStats(stats.Sum(s => s.Scheduled), stats.Sum(s => s.InFlight));
    }

    public async ValueTask DisposeAsync() =>
        await Task.WhenAll(_partitions.Values.Select(p => p.DisposeAsync().AsTask()));

    private PartitionEngine Partition(string taskId)
    {
        ArgumentException.ThrowIfNullOrEmpty(taskId);
        var partitionId = PartitionRouter.PartitionFor(taskId, _partitionCount);
        return _partitions.TryGetValue(partitionId, out var partition)
            ? partition
            : throw new InvalidOperationException($"Partition {partitionId} is not owned by this node.");
    }
}
