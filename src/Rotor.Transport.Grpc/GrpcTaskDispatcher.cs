using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Google.Protobuf;
using Rotor.Core;
using Rotor.Core.Dispatch;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Transport.Grpc;

/// <summary>
/// Spreads tasks round-robin over the connected consumers that have capacity. Partitions reserve that capacity before
/// leasing tasks, so nothing is leased while no consumer has room. Each queue has its own consumers and reservations.
/// </summary>
public sealed class GrpcTaskDispatcher : ITaskDispatcher, IDisposable
{
    private static readonly Counter<long> Sent = RotorMetrics.Meter.CreateCounter<long>("rotor.transport.tasks_sent");
    private static readonly UpDownCounter<int> Consumers =
        RotorMetrics.Meter.CreateUpDownCounter<int>("rotor.transport.consumers");

    private readonly Lock _gate = new();
    private readonly Dictionary<string, Lane> _lanes = new(StringComparer.Ordinal);
    private readonly TimeProvider _time;
    private readonly ITimer _expiryTimer;
    private TaskCompletionSource _capacityChanged = NewSignal();

    public GrpcTaskDispatcher(TimeProvider time)
    {
        _time = time;

        // Lease expiry frees capacity without any event to react to.
        _expiryTimer = time.CreateTimer(
            _ =>
            {
                lock (_gate)
                {
                    foreach (var (queue, lane) in _lanes)
                    {
                        Grant(lane);
                        if (lane.IsIdle)
                        {
                            _lanes.Remove(queue);
                        }
                    }
                }
            },
            null,
            TimeSpan.FromSeconds(1),
            TimeSpan.FromSeconds(1));
    }

    public async ValueTask<int> ReserveAsync(string queue, int max, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(max);
        var granted = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        Lane lane;
        LinkedListNode<(TaskCompletionSource<int>, int)> waiter;
        lock (_gate)
        {
            lane = LaneOf(queue);
            waiter = lane.Waiting.AddLast((granted, max));
            Grant(lane);
        }

        using var registration = cancellationToken.Register(() =>
        {
            lock (_gate)
            {
                if (granted.TrySetCanceled(cancellationToken) && waiter.List is not null)
                {
                    lane.Waiting.Remove(waiter);
                    Grant(lane);
                }
            }
        });
        return await granted.Task;
    }

    private bool _paused;

    /// <summary>Makes no further reservation, for this node or others. What is reserved is still delivered.</summary>
    public void Pause()
    {
        lock (_gate)
        {
            _paused = true;
        }
    }

    /// <summary>The deliveries the consumers of this node have not answered and still hold a lease on.</summary>
    public int CountOutstanding()
    {
        lock (_gate)
        {
            var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
            var count = 0;
            foreach (var session in _lanes.Values.SelectMany(lane => lane.Sessions))
            {
                // Forgets the expired deliveries first.
                session.Capacity(now);
                count += session.Outstanding.Count;
            }

            return count;
        }
    }

    public void Unreserve(string queue, int count)
    {
        lock (_gate)
        {
            var lane = LaneOf(queue);
            Consume(lane, count);
            Signal(lane);
        }
    }

    internal int LaneCount
    {
        get
        {
            lock (_gate)
            {
                return _lanes.Count;
            }
        }
    }

    public void Dispose() => _expiryTimer.Dispose();

    public async ValueTask DispatchAsync(
        string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        var index = 0;
        try
        {
            while (true)
            {
                Task capacityChanged;
                lock (_gate)
                {
                    index = SendAvailable(LaneOf(queue), batch, index);
                    if (index == batch.Count)
                    {
                        return;
                    }

                    capacityChanged = _capacityChanged.Task;
                }

                // Also wakes to reclaim the capacity held by expired leases.
                await Task.WhenAny(capacityChanged, Task.Delay(TimeSpan.FromSeconds(1), _time, cancellationToken));
                cancellationToken.ThrowIfCancellationRequested();
            }
        }
        finally
        {
            if (index < batch.Count)
            {
                Unreserve(queue, batch.Count - index);
            }
        }
    }

    /// <summary>
    /// Sends what the consumers have room for now and returns how much of the batch that was. The slots of the rest
    /// stay reserved.
    /// </summary>
    internal int DispatchAvailable(string queue, IReadOnlyList<TaskDispatch> batch)
    {
        lock (_gate)
        {
            return SendAvailable(LaneOf(queue), batch, 0);
        }
    }

    internal ConsumerSession Register(string queue, string consumer, int maxInFlight)
    {
        var session = new ConsumerSession(queue, consumer, maxInFlight);
        lock (_gate)
        {
            var lane = LaneOf(queue);
            lane.Sessions.Add(session);
            Signal(lane);
        }

        Consumers.Add(1, session.Tag, RotorMetrics.QueueTag(queue));
        return session;
    }

    internal void Unregister(ConsumerSession session)
    {
        lock (_gate)
        {
            LaneOf(session.Queue).Sessions.Remove(session);
        }

        session.Responses.Writer.TryComplete();
        Consumers.Add(-1, session.Tag, RotorMetrics.QueueTag(session.Queue));
    }

    /// <summary>Sends the consumer nothing more. What it holds stays outstanding.</summary>
    internal void Drain(ConsumerSession session)
    {
        lock (_gate)
        {
            session.Draining = true;
        }
    }

    /// <summary>Frees the capacity a delivery held.</summary>
    internal void Release(ConsumerSession session, string taskId, long version)
    {
        lock (_gate)
        {
            session.Renewing.Remove((taskId, version));
            if (session.Outstanding.Remove((taskId, version)))
            {
                Signal(LaneOf(session.Queue));
            }
        }
    }

    /// <summary>Must be called before the core renews, so that a later <see cref="Release"/> wins.</summary>
    internal void BeginRenew(ConsumerSession session, string taskId, long version)
    {
        lock (_gate)
        {
            var key = (taskId, version);
            session.Renewing[key] = session.Renewing.GetValueOrDefault(key) + 1;
        }
    }

    /// <summary>
    /// Ends one <see cref="BeginRenew"/>. An accepted renewal keeps the capacity held until the new expiry, a rejected
    /// one frees it, and null means the outcome is unknown. A task renewed after a reconnect counts against the new
    /// stream.
    /// </summary>
    internal void CompleteRenew(ConsumerSession session, string taskId, long version, LeaseRenewal? renewal)
    {
        lock (_gate)
        {
            var key = (taskId, version);
            if (!session.Renewing.TryGetValue(key, out var pending))
            {
                return;
            }

            if (renewal is { Result: not RescheduleResult.Accepted })
            {
                session.Renewing.Remove(key);
                if (session.Outstanding.Remove(key))
                {
                    Signal(LaneOf(session.Queue));
                }

                return;
            }

            if (renewal is { LeaseExpiresAtUnixMs: { } renewed })
            {
                session.Outstanding[key] = Math.Max(renewed, session.Outstanding.GetValueOrDefault(key));
                session.Expiries.Enqueue(key, renewed);
            }

            if (pending > 1)
            {
                session.Renewing[key] = pending - 1;
                return;
            }

            session.Renewing.Remove(key);

            // Its expiry entry may have been dropped while the heartbeat was pending.
            if (session.Outstanding.TryGetValue(key, out var expiresAt) && expiresAt > 0)
            {
                session.Expiries.Enqueue(key, expiresAt);
                if (expiresAt <= _time.GetUtcNow().ToUnixTimeMilliseconds())
                {
                    Signal(LaneOf(session.Queue));
                }
            }
        }
    }

    internal long RemainingMs(long expiresAtUnixMs) =>
        Math.Max(0, expiresAtUnixMs - _time.GetUtcNow().ToUnixTimeMilliseconds());

    /// <summary>
    /// Called before a queued task is written. Returns false for an expired attempt, which must not be sent.
    /// </summary>
    internal bool TryStartSending(ConsumerSession session, V1.TaskDelivery task)
    {
        lock (_gate)
        {
            var key = (task.TaskId, task.Version);
            if (task.LeaseExpiresAtUnixMs > _time.GetUtcNow().ToUnixTimeMilliseconds()
                && session.Outstanding.ContainsKey(key))
            {
                // Only from here on can the lease's expiry free the capacity.
                session.Outstanding[key] = task.LeaseExpiresAtUnixMs;
                session.Expiries.Enqueue(key, task.LeaseExpiresAtUnixMs);
                task.LeaseRemainingMs = RemainingMs(task.LeaseExpiresAtUnixMs);
                return true;
            }

            if (session.Outstanding.Remove(key))
            {
                Signal(LaneOf(session.Queue));
            }

            return false;
        }
    }

    private Lane LaneOf(string queue)
    {
        if (!_lanes.TryGetValue(queue, out var lane))
        {
            _lanes[queue] = lane = new Lane();
        }

        return lane;
    }

    private int SendAvailable(Lane lane, IReadOnlyList<TaskDispatch> batch, int index)
    {
        var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
        for (; index < batch.Count; index++)
        {
            var dispatch = batch[index];

            // An expired attempt is redelivered by the lease sweep.
            if (dispatch.LeaseExpiresAtUnixMs <= now)
            {
                Consume(lane, 1);
                Grant(lane);
            }
            else if (TrySend(lane, dispatch, now))
            {
                Consume(lane, 1);
            }
            else
            {
                break;
            }
        }

        return index;
    }

    private static bool TrySend(Lane lane, TaskDispatch dispatch, long now)
    {
        for (var i = 0; i < lane.Sessions.Count; i++)
        {
            var session = lane.Sessions[lane.Next = (lane.Next + 1) % lane.Sessions.Count];
            if (session.Capacity(now) == 0)
            {
                continue;
            }

            session.Outstanding[(dispatch.TaskId, dispatch.Version)] = 0;
            session.Responses.Writer.TryWrite(new Outbound(
                new V1.TaskDelivery
                {
                    TaskId = dispatch.TaskId,
                    // The core never mutates a payload array, so it can be sent without copying.
                    Payload = UnsafeByteOperations.UnsafeWrap(dispatch.Payload),
                    ScheduleAtUnixMs = dispatch.ScheduleAtUnixMs,
                    Version = dispatch.Version,
                    LeaseExpiresAtUnixMs = dispatch.LeaseExpiresAtUnixMs
                },
                null));
            Sent.Add(1, session.Tag, RotorMetrics.QueueTag(session.Queue));
            return true;
        }

        return false;
    }

    // Clamped because DispatchAsync also accepts tasks that nothing was reserved for.
    private static void Consume(Lane lane, int count) => lane.Reserved = Math.Max(0, lane.Reserved - count);

    /// <summary>Hands free capacity that is not yet reserved to the longest waiting partitions.</summary>
    private void Grant(Lane lane)
    {
        while (!_paused && lane.Waiting.First?.Value is { } next)
        {
            if (!next.Granted.Task.IsCompleted)
            {
                var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
                long free = -lane.Reserved;
                foreach (var session in lane.Sessions)
                {
                    free += session.Capacity(now);
                }

                if (free <= 0)
                {
                    return;
                }

                var count = (int)Math.Min(free, next.Max);
                if (next.Granted.TrySetResult(count))
                {
                    lane.Reserved += count;
                }
            }

            lane.Waiting.RemoveFirst();
        }
    }

    private void Signal(Lane lane)
    {
        Grant(lane);
        _capacityChanged.TrySetResult();
        _capacityChanged = NewSignal();
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Lane
    {
        public List<ConsumerSession> Sessions { get; } = [];

        public LinkedList<(TaskCompletionSource<int> Granted, int Max)> Waiting { get; } = new();

        public int Reserved { get; set; }

        public int Next { get; set; }

        public bool IsIdle => Sessions.Count == 0 && Waiting.Count == 0 && Reserved == 0;
    }
}

/// <summary>A task to deliver, or the result of an acknowledgment or a heartbeat.</summary>
internal readonly record struct Outbound(
    V1.TaskDelivery? Task = null, AckResult? Result = null, HeartbeatResult? Heartbeat = null);

/// <summary>State of one consumer stream. Capacity is guarded by the dispatcher's lock.</summary>
internal sealed class ConsumerSession(string queue, string consumer, int maxInFlight)
{
    public string Queue { get; } = queue;

    public KeyValuePair<string, object?> Tag { get; } = new("consumer", consumer);

    /// <summary>Lease expiry of each delivery holding capacity; 0 until the writer takes it.</summary>
    public Dictionary<(string TaskId, long Version), long> Outstanding { get; } = [];

    /// <summary>Pending heartbeats per delivery that no acknowledgment has overtaken.</summary>
    public Dictionary<(string TaskId, long Version), int> Renewing { get; } = [];

    public bool Draining { get; set; }

    public PriorityQueue<(string TaskId, long Version), long> Expiries { get; } = new();

    public Channel<Outbound> Responses { get; } = Channel.CreateUnbounded<Outbound>();

    public int Capacity(long now)
    {
        while (Expiries.TryPeek(out var key, out var expiresAt) && (expiresAt <= now || !Outstanding.ContainsKey(key)))
        {
            Expiries.Dequeue();

            // A renewed delivery has a later entry still queued, and a pending heartbeat may yet extend the lease.
            if (Outstanding.TryGetValue(key, out var current) && current <= now && !Renewing.ContainsKey(key))
            {
                Outstanding.Remove(key);
            }
        }

        return Draining ? 0 : Math.Max(0, maxInFlight - Outstanding.Count);
    }
}
