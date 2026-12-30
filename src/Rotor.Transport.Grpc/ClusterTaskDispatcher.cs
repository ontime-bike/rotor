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

    // Reserved slots per queue and node; a null link is this node.
    private readonly Dictionary<string, List<(PeerLink? Link, int Count)>> _reserved = new(StringComparer.Ordinal);
    private bool _disposed;

    public async ValueTask<int> ReserveAsync(string queue, int max, CancellationToken cancellationToken)
    {
        using var done = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var here = local.ReserveAsync(queue, max, done.Token).AsTask();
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
                        if (!_reserved.TryGetValue(queue, out var slots))
                        {
                            _reserved[queue] = slots = [];
                        }

                        slots.Add((link, count));
                    }

                    return count;
                }

                if (askAgain.IsCompleted)
                {
                    Ask(asked, queue, max, done.Token);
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
                GiveBackWhenGranted(queue, null, here);
            }

            foreach (var other in asked.Values.Where(a => a.Granted != used))
            {
                GiveBackWhenGranted(queue, other.Link, other.Granted);
            }
        }
    }

    public void Unreserve(string queue, int count)
    {
        while (count > 0 && TryTake(queue, count, out var link, out var taken))
        {
            GiveBack(queue, link, taken);
            count -= taken;
        }
    }

    public async ValueTask DispatchAsync(
        string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        var index = 0;
        try
        {
            while (index < batch.Count)
            {
                // The slots are gone if the link to their node broke.
                if (!TryTake(queue, batch.Count - index, out var link, out var count))
                {
                    await ReserveAsync(queue, batch.Count - index, cancellationToken);
                    continue;
                }

                var part = batch.Skip(index).Take(count).ToArray();
                index += count;
                if (link is not null)
                {
                    Deliver(queue, link, part);
                    continue;
                }

                // A consumer may have left since the reservation. Another node may have room for what remains.
                var unsent = part.Length - local.DispatchAvailable(queue, part);
                local.Unreserve(queue, unsent);
                index -= unsent;
            }
        }
        finally
        {
            Unreserve(queue, batch.Count - index);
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

    private static void Deliver(string queue, PeerLink link, TaskDispatch[] tasks)
    {
        var batch = new DeliveryBatch { Queue = queue };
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
                batch = new DeliveryBatch { Queue = queue };
                bytes = 0;
            }

            batch.Tasks.Add(delivery);
            bytes += size;
        }

        link.Send(new RelayRequest { Deliver = batch });
    }

    /// <summary>Adds a request to every peer that has none open or granted.</summary>
    private void Ask(
        Dictionary<string, (PeerLink Link, Task<int> Granted)> asked,
        string queue,
        int max,
        CancellationToken cancellationToken)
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
                    foreach (var slots in _reserved.Values)
                    {
                        slots.RemoveAll(r => r.Link == link);
                    }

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

                asked[address] = (link, link.ReserveAsync(queue, max, cancellationToken));
            }
        }

        gone.ForEach(link => link.Dispose());
    }

    private bool TryTake(string queue, int max, out PeerLink? link, out int count)
    {
        lock (_gate)
        {
            _reserved.TryGetValue(queue, out var slots);
            slots?.RemoveAll(r => r.Link is { IsBroken: true });
            if (slots is null || slots.Count == 0)
            {
                _reserved.Remove(queue);
                (link, count) = (null, 0);
                return false;
            }

            (link, var reserved) = slots[^1];
            count = Math.Min(max, reserved);
            if (count == reserved)
            {
                slots.RemoveAt(slots.Count - 1);
            }
            else
            {
                slots[^1] = (link, reserved - count);
            }

            return true;
        }
    }

    private void GiveBack(string queue, PeerLink? link, int count)
    {
        if (link is null)
        {
            local.Unreserve(queue, count);
        }
        else
        {
            link.Send(new RelayRequest { GiveBack = new GiveBack { Queue = queue, Count = count } });
        }
    }

    private void GiveBackWhenGranted(string queue, PeerLink? link, Task<int> granted) =>
        _ = granted.ContinueWith(
            task =>
            {
                if (task.IsCompletedSuccessfully)
                {
                    GiveBack(queue, link, task.Result);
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
