using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Rotor.Core;
using Rotor.Core.Cluster;

namespace Rotor.Cluster.Distributed;

public sealed class DistributedOptions
{
    public required ClusterNode Node { get; init; }

    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>How often leases are renewed and the node heartbeats; a third of the lease by default.</summary>
    public TimeSpan? Interval { get; init; }

    /// <summary>How often partitions are rebalanced; 5 s, or <see cref="Interval"/> if shorter, by default.</summary>
    public TimeSpan? RebalanceInterval { get; init; }

    public int MaxConcurrentRecoveries { get; init; } = 4;

    /// <summary>
    /// How many partitions a stopping node closes at a time; the others keep serving until their turn.
    /// </summary>
    public int MaxConcurrentCloses { get; init; } = RotorNode.MaxConcurrentClosingSnapshots;
}

/// <summary>
/// Holds a lease on an even share of the partitions. Recoveries run apart from rebalancing, a few at a time, and a
/// partition is only leased once its recovery can start.
/// </summary>
public sealed class DistributedCoordinator(
    IClusterStore store,
    DistributedOptions options,
    TimeProvider time,
    ILogger<DistributedCoordinator> logger) : IPartitionCoordinator, IPartitionLocator
{
    private readonly ConcurrentDictionary<int, Held> _held = new();
    private readonly ConcurrentDictionary<int, Held> _opening = new();
    private readonly ConcurrentDictionary<Task, bool> _closing = new();
    private volatile TaskCompletionSource _recovered = new();
    private int _nextPartition;
    private volatile IReadOnlyDictionary<int, ClusterNode> _owners = new Dictionary<int, ClusterNode>();
    private volatile IReadOnlyList<string> _peers = [];

    public IReadOnlyList<string> Peers => _peers;

    private TimeSpan Interval => options.Interval ?? options.LeaseDuration / 3;

    private TimeSpan RebalanceInterval =>
        options.RebalanceInterval ?? TimeSpan.FromTicks(Math.Min(TimeSpan.FromSeconds(5).Ticks, Interval.Ticks));

    public async ValueTask<IReadOnlyList<PartitionAssignment>> AcquireAsync(
        int partitionCount, CancellationToken cancellationToken)
    {
        await store.InitializeAsync(partitionCount, cancellationToken);
        return [];
    }

    public string? AddressOf(int partitionId) =>
        _owners.TryGetValue(partitionId, out var owner) && owner.Id != options.Node.Id ? owner.Address : null;

    public async Task RefreshAsync(CancellationToken cancellationToken) =>
        _owners = await store.GetOwnersAsync(cancellationToken);

    public async Task RunAsync(IPartitionHost host, int partitionCount, CancellationToken cancellationToken)
    {
        DeclareSeries();
        using var renewing = new CancellationTokenSource();
        using var listed = new CancellationTokenSource();
        var renewal = RepeatAsync(token => RenewAsync(host, token), Interval, renewing.Token);
        var faults = RepeatAsync(_ => ReleaseFaulted(host), RebalanceInterval, renewing.Token);

        // The node also stays listed while a rebalance is slow.
        var heartbeat = RepeatAsync(HeartbeatAsync, Interval, listed.Token);
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var recovered = _recovered = new(TaskCreationOptions.RunContinuationsAsynchronously);
                await StepAsync(token => RebalanceAsync(host, partitionCount, token), cancellationToken);
                try
                {
                    // A finished recovery makes room for the next one.
                    await recovered.Task.WaitAsync(RebalanceInterval, time, cancellationToken);
                }
                catch (Exception exception) when (exception is TimeoutException or OperationCanceledException)
                {
                }
            }
        }
        finally
        {
            // Unlisted first, so that the other nodes take each partition as soon as it is released.
            await listed.CancelAsync();
            await heartbeat;
            try
            {
                using var deadline = new CancellationTokenSource(Interval, time);
                await store.RemoveNodeAsync(options.Node.Id, deadline.Token);
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Could not unregister node {NodeId}", options.Node.Id);
            }

            // Leases stay renewed until each partition has flushed.
            await GiveUpAllAsync(host);
            await renewing.CancelAsync();
            await Task.WhenAll(renewal, faults);
            await Task.WhenAll(_closing.Keys);
            await Task.WhenAll(_opening.Values.Select(held => held.Opened.Task));
        }
    }

    private async Task GiveUpAllAsync(IPartitionHost host)
    {
        // Recoveries are no longer wanted, including those of partitions whose turn to close comes later.
        await Task.WhenAll(_opening.Values.ToArray().Select(held => held.Cancellation.CancelAsync()));
        await Parallel.ForEachAsync(
            _held.Keys.ToArray(),
            new ParallelOptions { MaxDegreeOfParallelism = options.MaxConcurrentCloses },
            async (partitionId, _) => await GiveUpAsync(host, partitionId));
    }

    private async Task<IReadOnlyList<ClusterNode>> HeartbeatAsync(CancellationToken cancellationToken)
    {
        var live = await store.HeartbeatAsync(options.Node, options.LeaseDuration, cancellationToken);
        _peers = live.Where(n => n.Id != options.Node.Id).Select(n => n.Address).ToArray();
        return live;
    }

    private async Task RepeatAsync(
        Func<CancellationToken, Task> step, TimeSpan interval, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            await StepAsync(step, cancellationToken);
            try
            {
                await Task.Delay(interval, time, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }
    }

    private async Task StepAsync(Func<CancellationToken, Task> step, CancellationToken cancellationToken)
    {
        try
        {
            await step(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Cluster coordination failed; retrying");
        }
    }

    private Task RenewAsync(IPartitionHost host, CancellationToken cancellationToken) =>
        Task.WhenAll(_held.ToArray().Select(async entry =>
        {
            var (partitionId, held) = entry;
            var started = time.GetTimestamp();
            var lost = false;
            try
            {
                using var deadline = new CancellationTokenSource(Interval, time);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, cancellationToken);
                if (await MeasureAsync(
                    "renew",
                    () => held.Lease.RenewAsync(linked.Token),
                    renewed => renewed ? "ok" : "lost",
                    cancellationToken))
                {
                    held.RenewedAt = started;
                }
                else
                {
                    lost = true;
                }
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Could not renew the lease on partition {PartitionId}", partitionId);
            }

            // Stops before the lease can run out unseen. Storage fencing covers a node too stalled to get here.
            if (lost || time.GetElapsedTime(held.RenewedAt) >= options.LeaseDuration - Interval)
            {
                if (_held.TryRemove(entry))
                {
                    RotorMetrics.PartitionTransition("lost");
                    logger.LogWarning("Lost the lease on partition {PartitionId}", partitionId);
                    held.Cancellation.Cancel();

                    // Not awaited: closing may hang on unreachable storage, and the other leases need renewing.
                    Track(CloseAsync(host, partitionId, snapshot: false));
                }
            }
        }));

    // A faulted partition is no longer renewed, and is reopened under a new epoch, here or elsewhere.
    private Task ReleaseFaulted(IPartitionHost host)
    {
        foreach (var partitionId in host.FaultedPartitions)
        {
            if (_held.TryRemove(partitionId, out var held))
            {
                Track(CloseAndReleaseAsync(host, partitionId, held));
            }
        }

        return Task.CompletedTask;

        async Task CloseAndReleaseAsync(IPartitionHost host, int partitionId, Held held)
        {
            await CloseAsync(host, partitionId, snapshot: false);
            await ReleaseAsync(partitionId, held);
        }
    }

    private void Track(Task closing)
    {
        _closing[closing] = true;
        _ = closing.ContinueWith(t => _closing.TryRemove(t, out _), TaskScheduler.Default);
    }

    private async Task RebalanceAsync(IPartitionHost host, int partitionCount, CancellationToken cancellationToken)
    {
        var live = await HeartbeatAsync(cancellationToken);
        var ids = live.Select(n => n.Id).Append(options.Node.Id).Distinct().Order(StringComparer.Ordinal).ToList();
        var share = partitionCount / ids.Count
            + (ids.IndexOf(options.Node.Id) < partitionCount % ids.Count ? 1 : 0);

        foreach (var partitionId in _held.Keys.OrderDescending().Take(Math.Max(0, _held.Count - share)).ToArray())
        {
            await GiveUpAsync(host, partitionId);
        }

        await RefreshAsync(cancellationToken);

        // Resumes after the last one tried, so that partitions that keep failing do not take every recovery slot.
        var first = _nextPartition;
        for (var i = 0;
            i < partitionCount && _held.Count < share && _opening.Count < options.MaxConcurrentRecoveries;
            i++)
        {
            var partitionId = (first + i) % partitionCount;
            if (_held.ContainsKey(partitionId) || _opening.ContainsKey(partitionId) || _owners.ContainsKey(partitionId))
            {
                continue;
            }

            _nextPartition = (partitionId + 1) % partitionCount;
            var started = time.GetTimestamp();
            var lease = await MeasureAsync(
                "acquire",
                () => store.TryAcquireAsync(partitionId, options.Node, options.LeaseDuration, cancellationToken),
                acquired => acquired is null ? "contended" : "ok",
                cancellationToken);
            if (lease is null)
            {
                continue;
            }

            RotorMetrics.PartitionTransition("acquired");

            var held = new Held(lease, started);
            _held[partitionId] = held;
            _opening[partitionId] = held;
            _ = OpenAsync(host, partitionId, held);
        }
    }

    private async Task OpenAsync(IPartitionHost host, int partitionId, Held held)
    {
        await Task.Yield();
        var opened = false;
        try
        {
            await host.OpenPartitionAsync(
                new PartitionAssignment(partitionId, held.Lease.Epoch), held.Cancellation.Token);
            opened = true;

            // The lease may have been lost while recovering.
            if (!_held.TryGetValue(partitionId, out var current) || current != held)
            {
                await CloseAsync(host, partitionId, snapshot: false);
            }
        }
        catch (OperationCanceledException) when (held.Cancellation.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Could not open partition {PartitionId}", partitionId);
            if (_held.TryRemove(new KeyValuePair<int, Held>(partitionId, held)))
            {
                await ReleaseAsync(partitionId, held);
            }
        }
        finally
        {
            _opening.TryRemove(partitionId, out _);
            held.Opened.SetResult();

            // Not after a failure, which would be retried without a pause.
            if (opened)
            {
                _recovered.TrySetResult();
            }
        }
    }

    private async Task GiveUpAsync(IPartitionHost host, int partitionId)
    {
        if (!_held.TryGetValue(partitionId, out var held))
        {
            return;
        }

        await held.Cancellation.CancelAsync();
        await held.Opened.Task;

        // Released only once closed, so that the next owner reads a complete WAL.
        await CloseAsync(host, partitionId, snapshot: true);
        if (_held.TryRemove(new KeyValuePair<int, Held>(partitionId, held)))
        {
            await ReleaseAsync(partitionId, held);
        }
    }

    private async Task ReleaseAsync(int partitionId, Held held)
    {
        try
        {
            await MeasureAsync(
                "release",
                async () =>
                {
                    await held.Lease.ReleaseAsync(CancellationToken.None);
                    return true;
                },
                _ => "ok",
                CancellationToken.None);
            RotorMetrics.PartitionTransition("released");
        }
        catch (Exception exception)
        {
            logger.LogWarning(exception, "Could not release partition {PartitionId}; it will expire", partitionId);
        }
    }

    private async Task CloseAsync(IPartitionHost host, int partitionId, bool snapshot)
    {
        try
        {
            await host.ClosePartitionAsync(partitionId, snapshot);
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Could not close partition {PartitionId}", partitionId);
        }
    }

    // An operation abandoned because the node is stopping is not counted.
    private async ValueTask<T> MeasureAsync<T>(
        string operation, Func<ValueTask<T>> call, Func<T, string> result, CancellationToken stopping)
    {
        var started = time.GetTimestamp();
        try
        {
            var value = await call();
            RotorMetrics.LeaseOperation(operation, result(value), time.GetElapsedTime(started));
            return value;
        }
        catch when (!stopping.IsCancellationRequested)
        {
            RotorMetrics.LeaseOperation(operation, "error", time.GetElapsedTime(started));
            throw;
        }
    }

    private static void DeclareSeries()
    {
        foreach (var transition in (string[])["acquired", "released", "lost", "faulted"])
        {
            RotorMetrics.PartitionTransition(transition, count: 0);
        }

        (string Operation, string[] Results)[] operations =
            [("acquire", ["ok", "contended", "error"]), ("renew", ["ok", "lost", "error"]), ("release", ["ok", "error"])];
        foreach (var (operation, results) in operations)
        {
            foreach (var result in results)
            {
                RotorMetrics.DeclareLeaseOperation(operation, result);
            }
        }
    }

    private sealed class Held(IPartitionLease lease, long renewedAt)
    {
        public IPartitionLease Lease { get; } = lease;

        public long RenewedAt { get; set; } = renewedAt;

        /// <summary>Stops a recovery that is no longer wanted.</summary>
        public CancellationTokenSource Cancellation { get; } = new();

        public TaskCompletionSource Opened { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
