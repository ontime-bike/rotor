using Google.Protobuf;
using Microsoft.Extensions.Logging;
using Rotor.Core.Cluster;
using Rotor.Core.Dispatch;
using Rotor.Transport.Grpc.Cluster.V1;

namespace Rotor.Transport.Grpc;

/// <summary>
/// Dispatches to the consumers of this node and, once those have no room, to the consumers of other nodes. Reserved
/// slots are interchangeable, so only their number on each node is tracked.
/// </summary>
public sealed class ClusterTaskDispatcher(
    GrpcTaskDispatcher local,
    IPartitionLocator locator,
    TimeProvider time,
    ClusterConnector? connector = null,
    ILogger<ClusterTaskDispatcher>? logger = null) : ITaskDispatcher, IDisposable
{
    // Leaves room for one more task below the limit the receiving node accepts.
    private const int MaxBatchBytes = 2 * 1024 * 1024;
    private static readonly TimeSpan AskInterval = TimeSpan.FromSeconds(1);

    private readonly ClusterConnector _connector = connector ?? new ClusterConnector();
    private readonly Lock _gate = new();
    private readonly Dictionary<string, PeerLink> _links = [];

    // Reserved slots per node; a null link is this node.
    private readonly List<(PeerLink? Link, int Count)> _reserved = [];
    private bool _disposed;

    public async ValueTask<int> ReserveAsync(int max, CancellationToken cancellationToken)
    {
        using var done = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var here = local.ReserveAsync(max, done.Token).AsTask();
        var asked = new Dictionary<string, (PeerLink Link, Task<int> Granted)>();
        var askAgain = Task.CompletedTask;
        Task<int>? used = null;
        try
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var peer = asked.Values.FirstOrDefault(a => a.Granted.IsCompletedSuccessfully);
                if (here.IsCompletedSuccessfully || peer.Link is not null)
                {
                    var link = here.IsCompletedSuccessfully ? null : peer.Link;
                    used = link is null ? here : peer.Granted;
                    var count = await used;
                    lock (_gate)
                    {
                        _reserved.Add((link, count));
                    }

                    return count;
                }

                if (askAgain.IsCompleted)
                {
                    Ask(asked, max, done.Token);
                    askAgain = Task.Delay(AskInterval, time, done.Token);
                }

                // A failed request is repeated only after the interval. A grant that has just arrived must wake at once.
                var open = asked.Values.Select(a => (Task)a.Granted).Where(t => !t.IsFaulted && !t.IsCanceled);
                await Task.WhenAny([here, askAgain, .. open]);
            }
        }
        finally
        {
            await done.CancelAsync();

            // Others may have been granted as well.
            if (here != used)
            {
                GiveBackWhenGranted(null, here);
            }

            foreach (var other in asked.Values.Where(a => a.Granted != used))
            {
                GiveBackWhenGranted(other.Link, other.Granted);
            }
        }
    }

    public void Unreserve(int count)
    {
        while (count > 0 && TryTake(count, out var link, out var taken))
        {
            GiveBack(link, taken);
            count -= taken;
        }
    }

    public async ValueTask DispatchAsync(IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        var index = 0;
        try
        {
            while (index < batch.Count)
            {
                // The slots are gone if the link to their node broke.
                if (!TryTake(batch.Count - index, out var link, out var count))
                {
                    await ReserveAsync(batch.Count - index, cancellationToken);
                    continue;
                }

                var part = batch.Skip(index).Take(count).ToArray();
                index += count;
                if (link is not null)
                {
                    Deliver(link, part);
                    continue;
                }

                // A consumer may have left since the reservation. Another node may have room for what remains.
                var unsent = part.Length - local.DispatchAvailable(part);
                local.Unreserve(unsent);
                index -= unsent;
            }
        }
        finally
        {
            Unreserve(batch.Count - index);
        }
    }

    public void Dispose()
    {
        PeerLink[] links;
        lock (_gate)
        {
            _disposed = true;
            links = [.. _links.Values];
            _links.Clear();
        }

        foreach (var link in links)
        {
            link.Dispose();
        }
    }

    private static void Deliver(PeerLink link, TaskDispatch[] tasks)
    {
        var batch = new DeliveryBatch();
        var bytes = 0;
        foreach (var task in tasks)
        {
            var delivery = new V1.TaskDelivery
            {
                TaskId = task.TaskId,
                // The core never mutates a payload array, so it can be sent without copying.
                Payload = UnsafeByteOperations.UnsafeWrap(task.Payload),
                ScheduleAtUnixMs = task.ScheduleAtUnixMs,
                Version = task.Version,
                LeaseExpiresAtUnixMs = task.LeaseExpiresAtUnixMs
            };
            var size = delivery.CalculateSize();
            if (bytes > 0 && bytes + size > MaxBatchBytes)
            {
                link.Send(new RelayRequest { Deliver = batch });
                batch = new DeliveryBatch();
                bytes = 0;
            }

            batch.Tasks.Add(delivery);
            bytes += size;
        }

        link.Send(new RelayRequest { Deliver = batch });
    }

    /// <summary>Adds a request to every peer that has none open or granted.</summary>
    private void Ask(
        Dictionary<string, (PeerLink Link, Task<int> Granted)> asked, int max, CancellationToken cancellationToken)
    {
        var peers = locator.Peers;
        List<PeerLink> gone = [];
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            foreach (var (address, link) in _links.ToArray())
            {
                if (link.IsBroken || !peers.Contains(address))
                {
                    _links.Remove(address);
                    _reserved.RemoveAll(r => r.Link == link);
                    gone.Add(link);
                }
            }

            foreach (var address in peers)
            {
                if (asked.TryGetValue(address, out var open) && !open.Granted.IsFaulted && !open.Granted.IsCanceled)
                {
                    continue;
                }

                // An unusable address must not fail the reservation.
                if (!Uri.TryCreate(address, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https"))
                {
                    continue;
                }

                if (!_links.TryGetValue(address, out var link))
                {
                    _links[address] = link = new PeerLink(address, _connector, logger);
                }

                asked[address] = (link, link.ReserveAsync(max, cancellationToken));
            }
        }

        gone.ForEach(link => link.Dispose());
    }

    private bool TryTake(int max, out PeerLink? link, out int count)
    {
        lock (_gate)
        {
            _reserved.RemoveAll(r => r.Link is { IsBroken: true });
            if (_reserved.Count == 0)
            {
                (link, count) = (null, 0);
                return false;
            }

            (link, var reserved) = _reserved[^1];
            count = Math.Min(max, reserved);
            if (count == reserved)
            {
                _reserved.RemoveAt(_reserved.Count - 1);
            }
            else
            {
                _reserved[^1] = (link, reserved - count);
            }

            return true;
        }
    }

    private void GiveBack(PeerLink? link, int count)
    {
        if (link is null)
        {
            local.Unreserve(count);
        }
        else
        {
            link.Send(new RelayRequest { GiveBack = count });
        }
    }

    private void GiveBackWhenGranted(PeerLink? link, Task<int> granted) =>
        _ = granted.ContinueWith(
            task =>
            {
                if (task.IsCompletedSuccessfully)
                {
                    GiveBack(link, task.Result);
                }
                else
                {
                    _ = task.Exception;
                }
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
}
