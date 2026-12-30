using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Google.Protobuf;
using Rotor.Core;
using Rotor.Core.Dispatch;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Transport.Grpc;

/// <summary>
/// Spreads tasks round-robin over the connected consumers that have capacity. Partitions reserve that capacity before
/// leasing tasks, so nothing is leased while no consumer has room.
/// </summary>
public sealed class GrpcTaskDispatcher : ITaskDispatcher, IDisposable
{
    private static readonly Counter<long> Sent = RotorMetrics.Meter.CreateCounter<long>("rotor.transport.tasks_sent");
    private static readonly UpDownCounter<int> Consumers =
        RotorMetrics.Meter.CreateUpDownCounter<int>("rotor.transport.consumers");

    private readonly Lock _gate = new();
    private readonly List<ConsumerSession> _sessions = [];
    private readonly LinkedList<(TaskCompletionSource<int> Granted, int Max)> _waiting = new();
    private readonly TimeProvider _time;
    private readonly ITimer _expiryTimer;
    private int _reserved;
    private TaskCompletionSource _capacityChanged = NewSignal();
    private int _next;

    public GrpcTaskDispatcher(TimeProvider time)
    {
        _time = time;

        // Lease expiry frees capacity without any event to react to.
        _expiryTimer = time.CreateTimer(
            _ =>
            {
                lock (_gate)
                {
                    Grant();
                }
            },
            null,
            TimeSpan.FromSeconds(1),
            TimeSpan.FromSeconds(1));
    }

    public async ValueTask<int> ReserveAsync(int max, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(max);
        var granted = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        LinkedListNode<(TaskCompletionSource<int>, int)> waiter;
        lock (_gate)
        {
            waiter = _waiting.AddLast((granted, max));
            Grant();
        }

        using var registration = cancellationToken.Register(() =>
        {
            lock (_gate)
            {
                if (granted.TrySetCanceled(cancellationToken) && waiter.List is not null)
                {
                    _waiting.Remove(waiter);
                    Grant();
                }
            }
        });
        return await granted.Task;
    }

    public void Unreserve(int count)
    {
        lock (_gate)
        {
            Consume(count);
            Signal();
        }
    }

    public void Dispose() => _expiryTimer.Dispose();

    public async ValueTask DispatchAsync(IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        var index = 0;
        try
        {
            while (true)
            {
                Task capacityChanged;
                lock (_gate)
                {
                    index = SendAvailable(batch, index);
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
                Unreserve(batch.Count - index);
            }
        }
    }

    /// <summary>
    /// Sends what the consumers have room for now and returns how much of the batch that was. The slots of the rest
    /// stay reserved.
    /// </summary>
    internal int DispatchAvailable(IReadOnlyList<TaskDispatch> batch)
    {
        lock (_gate)
        {
            return SendAvailable(batch, 0);
        }
    }

    internal ConsumerSession Register(string consumer, int maxInFlight)
    {
        var session = new ConsumerSession(consumer, maxInFlight);
        lock (_gate)
        {
            _sessions.Add(session);
            Signal();
        }

        Consumers.Add(1, session.Tag);
        return session;
    }

    internal void Unregister(ConsumerSession session)
    {
        lock (_gate)
        {
            _sessions.Remove(session);
        }

        session.Responses.Writer.TryComplete();
        Consumers.Add(-1, session.Tag);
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
                Signal();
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
                    Signal();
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
                    Signal();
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
                Signal();
            }

            return false;
        }
    }

    private int SendAvailable(IReadOnlyList<TaskDispatch> batch, int index)
    {
        var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
        for (; index < batch.Count; index++)
        {
            var dispatch = batch[index];

            // An expired attempt is redelivered by the lease sweep.
            if (dispatch.LeaseExpiresAtUnixMs <= now)
            {
                Consume(1);
                Grant();
            }
            else if (TrySend(dispatch, now))
            {
                Consume(1);
            }
            else
            {
                break;
            }
        }

        return index;
    }

    private bool TrySend(TaskDispatch dispatch, long now)
    {
        for (var i = 0; i < _sessions.Count; i++)
        {
            var session = _sessions[_next = (_next + 1) % _sessions.Count];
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
            Sent.Add(1, session.Tag);
            return true;
        }

        return false;
    }

    // Clamped because DispatchAsync also accepts tasks that nothing was reserved for.
    private void Consume(int count) => _reserved = Math.Max(0, _reserved - count);

    /// <summary>Hands free capacity that is not yet reserved to the longest waiting partitions.</summary>
    private void Grant()
    {
        while (_waiting.First?.Value is { } next)
        {
            if (!next.Granted.Task.IsCompleted)
            {
                var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
                long free = -_reserved;
                foreach (var session in _sessions)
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
                    _reserved += count;
                }
            }

            _waiting.RemoveFirst();
        }
    }

    private void Signal()
    {
        Grant();
        _capacityChanged.TrySetResult();
        _capacityChanged = NewSignal();
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>A task to deliver, or the result of an acknowledgment or a heartbeat.</summary>
internal readonly record struct Outbound(
    V1.TaskDelivery? Task = null, AckResult? Result = null, HeartbeatResult? Heartbeat = null);

/// <summary>State of one consumer stream. Capacity is guarded by the dispatcher's lock.</summary>
internal sealed class ConsumerSession(string consumer, int maxInFlight)
{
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
