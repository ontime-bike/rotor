using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Rotor.Core.Cluster;
using Rotor.Core.Dispatch;
using Rotor.Core.Engine;
using Rotor.Core.Storage;

namespace Rotor.Core;

/// <summary>Hosts the partitions assigned to this process and routes requests to them.</summary>
public sealed class RotorNode : IPartitionHost, IAsyncDisposable
{
    private readonly ConcurrentDictionary<int, PartitionEngine> _partitions = new();
    private readonly Func<PartitionAssignment, CancellationToken, Task<PartitionEngine>> _start;
    private readonly CancellationTokenSource _stopping = new();
    private Task _coordination = Task.CompletedTask;
    private int _disposed;

    private RotorNode(int partitionCount, Func<PartitionAssignment, CancellationToken, Task<PartitionEngine>> start)
    {
        PartitionCount = partitionCount;
        _start = start;
    }

    public int PartitionCount { get; }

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

        var node = new RotorNode(
            options.PartitionCount,
            (assignment, token) => PartitionEngine.StartAsync(
                assignment.PartitionId,
                assignment.Epoch,
                options,
                storage,
                dispatcher,
                timeProvider ?? TimeProvider.System,
                logger ?? NullLogger.Instance,
                token));
        try
        {
            foreach (var assignment in await coordinator.AcquireAsync(options.PartitionCount, cancellationToken))
            {
                await node.OpenPartitionAsync(assignment, cancellationToken);
            }

            node._coordination = Task.Run(
                () => coordinator.RunAsync(node, options.PartitionCount, node._stopping.Token), CancellationToken.None);
        }
        catch
        {
            await node.DisposeAsync();
            throw;
        }

        return node;
    }

    public IReadOnlyList<int> OwnedPartitions => _partitions.Keys.Order().ToArray();

    public IReadOnlyList<int> FaultedPartitions =>
        _partitions.Where(p => p.Value.IsFaulted).Select(p => p.Key).Order().ToArray();

    public async Task OpenPartitionAsync(PartitionAssignment assignment, CancellationToken cancellationToken)
    {
        var engine = await _start(assignment, cancellationToken);
        if (!_partitions.TryAdd(assignment.PartitionId, engine))
        {
            await engine.DisposeAsync();
            throw new InvalidOperationException($"Partition {assignment.PartitionId} is already open.");
        }
    }

    public async Task ClosePartitionAsync(int partitionId)
    {
        if (!_partitions.TryRemove(partitionId, out var engine))
        {
            return;
        }

        try
        {
            await engine.DisposeAsync();
        }
        catch (PartitionFaultedException)
        {
            // Already logged when it faulted.
        }
    }

    public int PartitionFor(string taskId)
    {
        ArgumentException.ThrowIfNullOrEmpty(taskId);
        return PartitionRouter.PartitionFor(taskId, PartitionCount);
    }

    public bool Owns(string taskId) => OwnsPartition(PartitionFor(taskId));

    public bool OwnsPartition(int partitionId) => _partitions.ContainsKey(partitionId);

    public Task<bool> EnqueueAsync(
        string taskId,
        ReadOnlyMemory<byte> payload,
        DateTimeOffset scheduleAt,
        CancellationToken cancellationToken = default) =>
        RouteAsync(taskId, p => p.EnqueueAsync(taskId, payload, scheduleAt.ToUnixTimeMilliseconds(), cancellationToken));

    public Task<RescheduleResult> RescheduleAsync(
        string taskId,
        long expectedVersion,
        DateTimeOffset newScheduleAt,
        ReadOnlyMemory<byte>? newPayload = null,
        CancellationToken cancellationToken = default) =>
        RouteAsync(taskId, p => p.RescheduleAsync(
            taskId, expectedVersion, newScheduleAt.ToUnixTimeMilliseconds(), newPayload, cancellationToken));

    public Task<LeaseRenewal> RenewLeaseAsync(
        string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        RouteAsync(taskId, p => p.RenewLeaseAsync(taskId, expectedVersion, cancellationToken));

    public Task<bool> DeleteAsync(string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        RouteAsync(taskId, p => p.DeleteAsync(taskId, expectedVersion, cancellationToken));

    public Task<TaskItem?> GetAsync(string taskId, CancellationToken cancellationToken = default) =>
        RouteAsync(taskId, p => p.GetAsync(taskId, cancellationToken));

    public async Task<PartitionStats> GetStatsAsync(CancellationToken cancellationToken = default)
    {
        var stats = await Task.WhenAll(_partitions.Values.Select(p => p.GetStatsAsync(cancellationToken)));
        return new PartitionStats(stats.Sum(s => s.Scheduled), stats.Sum(s => s.InFlight));
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _stopping.CancelAsync();
        try
        {
            await _coordination;
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            await Task.WhenAll(_partitions.Values.Select(p => p.DisposeAsync().AsTask()));
            _stopping.Dispose();
        }
    }

    private async Task<T> RouteAsync<T>(string taskId, Func<PartitionEngine, Task<T>> operation)
    {
        var partitionId = PartitionFor(taskId);
        if (!_partitions.TryGetValue(partitionId, out var partition))
        {
            throw new PartitionNotOwnedException(partitionId);
        }

        try
        {
            return await operation(partition);
        }
        catch (ObjectDisposedException)
        {
            // Closed before it accepted the request.
            throw new PartitionNotOwnedException(partitionId);
        }
    }
}
