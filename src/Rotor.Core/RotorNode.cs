using System.Collections.Concurrent;
using System.Diagnostics;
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
    /// <summary>Each close snapshot being written holds an upload buffer, so only a few are written at a time.</summary>
    public const int MaxConcurrentClosingSnapshots = 4;

    private readonly ConcurrentDictionary<int, PartitionEngine> _partitions = new();
    private readonly Func<PartitionAssignment, CancellationToken, Task<PartitionEngine>> _start;
    private readonly CancellationTokenSource _stopping = new();

    // Not disposed, because a partition may still be closing when the node is.
    private readonly SemaphoreSlim _closingSnapshots = new(MaxConcurrentClosingSnapshots);
    private readonly CancellationTokenSource _snapshotBudget = new();
    private Task _coordination = Task.CompletedTask;
    private Task _refreshing = Task.CompletedTask;
    private int _disposed;
    private int _openingCount;
    private int _closingCount;

    private RotorNode(
        int partitionCount,
        QueueCatalog queues,
        Func<PartitionAssignment, CancellationToken, Task<PartitionEngine>> start)
    {
        Queues = queues;
        PartitionCount = partitionCount;
        _start = start;
        RotorMetrics.Nodes.TryAdd(this, 0);
    }

    public int PartitionCount { get; }

    public QueueCatalog Queues { get; }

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

        var time = timeProvider ?? TimeProvider.System;
        var queues = new QueueCatalog(storage, time);
        await queues.RefreshAsync(cancellationToken);
        var node = new RotorNode(
            options.PartitionCount,
            queues,
            (assignment, token) => PartitionEngine.StartAsync(
                assignment.PartitionId,
                assignment.Epoch,
                options,
                storage,
                dispatcher,
                queues,
                time,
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
            node._refreshing = node.RefreshQueuesAsync(
                TimeSpan.FromMilliseconds(options.QueueRefreshIntervalMs), time, logger ?? NullLogger.Instance);
        }
        catch
        {
            await node.DisposeAsync();
            throw;
        }

        return node;
    }

    public IReadOnlyList<int> OwnedPartitions => _partitions.Keys.Order().ToArray();

    private volatile bool _dispatchPaused;

    /// <summary>Leases no more tasks, in the partitions open now or later.</summary>
    public void PauseDispatch()
    {
        _dispatchPaused = true;
        foreach (var engine in _partitions.Values)
        {
            engine.PauseDispatch();
        }
    }

    /// <summary>The tasks in flight in the partitions that can be asked.</summary>
    public async Task<int> CountInFlightAsync(CancellationToken cancellationToken = default)
    {
        var counts = await Task.WhenAll(_partitions.Values.Select(async engine =>
        {
            try
            {
                return (await engine.GetStatsAsync(cancellationToken)).InFlight;
            }
            catch (Exception exception) when (exception is PartitionFaultedException or ObjectDisposedException)
            {
                return 0;
            }
        }));
        return counts.Sum();
    }

    /// <summary>How many of this node's partitions are in each state.</summary>
    public (int Open, int Opening, int Closing, int Faulted) PartitionStates
    {
        get
        {
            // While the node is disposed, what is left is closing.
            if (Volatile.Read(ref _disposed) != 0)
            {
                return (0, _openingCount, _closingCount, 0);
            }

            var faulted = _partitions.Values.Count(p => p.IsFaulted);
            return (Math.Max(0, _partitions.Count - faulted), _openingCount, _closingCount, faulted);
        }
    }

    public IReadOnlyList<int> FaultedPartitions =>
        _partitions.Where(p => p.Value.IsFaulted).Select(p => p.Key).Order().ToArray();

    public async Task OpenPartitionAsync(PartitionAssignment assignment, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _openingCount);
        var started = Stopwatch.GetTimestamp();
        PartitionEngine engine;
        try
        {
            engine = await _start(assignment, cancellationToken);
            RecordRecovery(started, "ok");
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            RecordRecovery(started, "error");
            throw;
        }
        finally
        {
            Interlocked.Decrement(ref _openingCount);
        }

        if (!_partitions.TryAdd(assignment.PartitionId, engine))
        {
            await engine.DisposeAsync();
            throw new InvalidOperationException($"Partition {assignment.PartitionId} is already open.");
        }

        if (_dispatchPaused)
        {
            engine.PauseDispatch();
        }
    }

    /// <summary>Gives the snapshots of closing partitions, now and later, this long to finish.</summary>
    public void LimitSnapshotsOnClose(TimeSpan remaining) => _snapshotBudget.CancelAfter(remaining);

    public async Task ClosePartitionAsync(int partitionId, bool snapshot = true)
    {
        if (!_partitions.TryRemove(partitionId, out var engine))
        {
            return;
        }

        Interlocked.Increment(ref _closingCount);
        try
        {
            await (snapshot ? engine.CloseAsync(_closingSnapshots, _snapshotBudget.Token) : engine.DisposeAsync());
        }
        catch (PartitionFaultedException)
        {
            // Already logged when it faulted.
        }
        finally
        {
            Interlocked.Decrement(ref _closingCount);
        }
    }

    /// <summary>Returns false if the queue already exists.</summary>
    public Task<bool> CreateQueueAsync(string queue, CancellationToken cancellationToken = default) =>
        Queues.CreateAsync(queue, cancellationToken);

    /// <summary>Deletes the queue and its tasks. Returns false if it does not exist.</summary>
    public Task<bool> DeleteQueueAsync(string queue, CancellationToken cancellationToken = default) =>
        Queues.DeleteAsync(queue, cancellationToken);

    public async Task<IReadOnlyList<string>> ListQueuesAsync(CancellationToken cancellationToken = default)
    {
        await Queues.RefreshAsync(cancellationToken);
        return Queues.Names;
    }

    public int PartitionFor(string queue, string taskId)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        ArgumentException.ThrowIfNullOrEmpty(taskId);
        return PartitionRouter.PartitionFor(queue, taskId, PartitionCount);
    }

    public bool Owns(string queue, string taskId) => OwnsPartition(PartitionFor(queue, taskId));

    public bool OwnsPartition(int partitionId) => _partitions.ContainsKey(partitionId);

    public Task<bool> EnqueueAsync(
        string queue,
        string taskId,
        ReadOnlyMemory<byte> payload,
        DateTimeOffset scheduleAt,
        CancellationToken cancellationToken = default) =>
        RouteAsync(queue, taskId, cancellationToken, (p, id) =>
            p.EnqueueAsync(id, taskId, payload, scheduleAt.ToUnixTimeMilliseconds(), cancellationToken));

    public Task<RescheduleResult> RescheduleAsync(
        string queue,
        string taskId,
        long expectedVersion,
        DateTimeOffset newScheduleAt,
        ReadOnlyMemory<byte>? newPayload = null,
        CancellationToken cancellationToken = default) =>
        RouteAsync(queue, taskId, cancellationToken, (p, id) => p.RescheduleAsync(
            id, taskId, expectedVersion, newScheduleAt.ToUnixTimeMilliseconds(), newPayload, cancellationToken));

    public Task<LeaseRenewal> RenewLeaseAsync(
        string queue, string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        RouteAsync(queue, taskId, cancellationToken, (p, id) =>
            p.RenewLeaseAsync(id, taskId, expectedVersion, cancellationToken));

    public Task<bool> DeleteAsync(
        string queue, string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        RouteAsync(queue, taskId, cancellationToken, (p, id) =>
            p.DeleteAsync(id, taskId, expectedVersion, cancellationToken));

    public Task<TaskItem?> GetAsync(string queue, string taskId, CancellationToken cancellationToken = default) =>
        RouteAsync(queue, taskId, cancellationToken, (p, id) => p.GetAsync(id, taskId, cancellationToken));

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
            await _refreshing;
            await _coordination;
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            try
            {
                var closing = _partitions.Values.ToArray();
                Interlocked.Add(ref _closingCount, closing.Length);
                await Task.WhenAll(closing.Select(
                    p => p.CloseAsync(_closingSnapshots, _snapshotBudget.Token).AsTask()));
            }
            finally
            {
                RotorMetrics.Nodes.TryRemove(this, out _);
                _stopping.Dispose();
            }
        }
    }

    private static void RecordRecovery(long started, string result) =>
        RotorMetrics.RecoveryDuration.Record(
            Stopwatch.GetElapsedTime(started).TotalMilliseconds, new KeyValuePair<string, object?>("result", result));

    private async Task RefreshQueuesAsync(TimeSpan interval, TimeProvider time, ILogger logger)
    {
        while (!_stopping.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(interval, time, _stopping.Token);
                await Queues.RefreshAsync(_stopping.Token);
            }
            catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
            {
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "The queues could not be listed");
            }
        }
    }

    private async Task<T> RouteAsync<T>(
        string queue,
        string taskId,
        CancellationToken cancellationToken,
        Func<PartitionEngine, QueueId, Task<T>> operation)
    {
        var partitionId = PartitionFor(queue, taskId);
        if (!_partitions.TryGetValue(partitionId, out var partition))
        {
            throw new PartitionNotOwnedException(partitionId);
        }

        var id = await Queues.ResolveAsync(queue, cancellationToken);
        try
        {
            return await operation(partition, id);
        }
        catch (ObjectDisposedException)
        {
            // Closed before it accepted the request.
            throw new PartitionNotOwnedException(partitionId);
        }
    }
}
