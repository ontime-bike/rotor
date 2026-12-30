using System.Collections.Concurrent;
using System.Diagnostics;
using Grpc.Core;
using Grpc.Net.Client;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Transport.Grpc.Cluster.V1;
using Rotor.Transport.Grpc.V1;
using ClusterClient = Rotor.Transport.Grpc.Cluster.V1.RotorCluster.RotorClusterClient;

namespace Rotor.Transport.Grpc;

/// <summary>Applies each request on the node that owns the task's partition, which without a locator is this one.</summary>
public sealed class RotorRouter(
    Func<RotorNode> node, IPartitionLocator? locator = null, ClusterConnector? connector = null) : IDisposable
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(200);

    private readonly ConcurrentDictionary<string, GrpcChannel> _channels = new();
    private readonly ClusterConnector _connector = connector ?? new ClusterConnector();
    private readonly Lock _gate = new();
    private Task _refresh = Task.CompletedTask;
    private long _refreshedAt;

    public async Task<bool[]> EnqueueAsync(
        string queue, IReadOnlyList<NewTask> tasks, CancellationToken cancellationToken)
    {
        var created = new bool[tasks.Count];
        var partitions = Enumerable.Range(0, tasks.Count).GroupBy(i => node().PartitionFor(queue, tasks[i].TaskId));
        await Task.WhenAll(partitions.Select(async group =>
        {
            var pending = group.ToList();

            // Keeps what was applied, so that a retry sends only the rest.
            bool Record(IReadOnlyList<bool?> results)
            {
                for (var i = 0; i < results.Count; i++)
                {
                    created[pending[i]] = results[i] == true;
                }

                pending = pending.Where((_, i) => results[i] is null).ToList();
                return pending.Count == 0 ? true : throw new PartitionNotOwnedException(group.Key);
            }

            await RouteAsync(
                group.Key,
                async () => Record(await Task.WhenAll(
                    pending.Select(i => RotorOperations.TryEnqueueAsync(node(), queue, tasks[i], cancellationToken)))),
                async client =>
                {
                    var request = new EnqueueRequest { Queue = queue, Tasks = { pending.Select(i => tasks[i]) } };
                    var response = await client.EnqueueAsync(request, Options(cancellationToken));
                    return Record(response.Outcomes
                        .Select(o => o == EnqueueOutcome.NotApplied ? (bool?)null : o == EnqueueOutcome.Created)
                        .ToArray());
                },
                cancellationToken);
        }));
        return created;
    }

    public Task<bool> DeleteAsync(DeleteRequest request, CancellationToken cancellationToken) =>
        RouteAsync(
            node().PartitionFor(request.Queue, request.TaskId),
            () => node().DeleteAsync(request.Queue, request.TaskId, request.Version, cancellationToken),
            async client => (await client.DeleteAsync(request, Options(cancellationToken))).Deleted,
            cancellationToken);

    public async Task<AckStatus> AcknowledgeAsync(string queue, Ack ack) =>
        ack.TaskId.Length == 0
            ? AckStatus.Invalid
            : await RouteAsync(
                node().PartitionFor(queue, ack.TaskId),
                () => RotorOperations.AcknowledgeAsync(node(), queue, ack),
                async client => (await client.AcknowledgeAsync(
                    new ClusterAck { Queue = queue, Ack = ack }, Options(default))).Status,
                default);

    public Task<HeartbeatResult> RenewAsync(string queue, TaskRef task) =>
        RouteAsync(
            node().PartitionFor(queue, task.TaskId),
            () => RotorOperations.RenewAsync(node(), queue, task),
            async client => await client.RenewAsync(new ClusterTaskRef { Queue = queue, Task = task }, Options(default)),
            default);

    public void Dispose()
    {
        foreach (var channel in _channels.Values)
        {
            channel.Dispose();
        }
    }

    private static CallOptions Options(CancellationToken cancellationToken) =>
        new(deadline: DateTime.UtcNow + CallTimeout, cancellationToken: cancellationToken);

    /// <summary>
    /// Retries only while the request is known not to have been applied, because ownership is moving.
    /// </summary>
    private async Task<T> RouteAsync<T>(
        int partitionId, Func<Task<T>> local, Func<ClusterClient, Task<T>> remote, CancellationToken cancellationToken)
    {
        if (locator is null)
        {
            return await local();
        }

        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                if (node().OwnsPartition(partitionId))
                {
                    return await local();
                }

                if (locator.AddressOf(partitionId) is { } address)
                {
                    var channel = _channels.GetOrAdd(address, _connector.Connect);
                    return await remote(new ClusterClient(channel));
                }
            }
            catch (PartitionNotOwnedException)
            {
            }
            catch (RpcException exception) when (exception.StatusCode == StatusCode.FailedPrecondition)
            {
            }
            catch (RpcException exception) when (exception.StatusCode == StatusCode.Unauthenticated)
            {
                // The caller's own credentials are not at fault.
                throw new RpcException(new Status(
                    StatusCode.Internal, "Another node rejected this node's cluster credentials."));
            }

            if (Stopwatch.GetElapsedTime(started) >= CallTimeout)
            {
                throw new PartitionNotOwnedException(partitionId);
            }

            await Task.Delay(RetryDelay, cancellationToken);
            await RefreshAsync().WaitAsync(cancellationToken);
        }
    }

    // Shared, so that a failover does not turn every waiting request into a lookup.
    private Task RefreshAsync()
    {
        lock (_gate)
        {
            if (_refresh.IsCompleted && Stopwatch.GetElapsedTime(_refreshedAt) >= RetryDelay)
            {
                _refreshedAt = Stopwatch.GetTimestamp();
                _refresh = locator!.RefreshAsync(CancellationToken.None);
            }

            return _refresh;
        }
    }
}
