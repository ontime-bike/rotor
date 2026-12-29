using System.Diagnostics.Metrics;
using System.Threading.Channels;
using Google.Protobuf;
using Rotor.Core;
using Rotor.Core.Dispatch;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Transport.Grpc;

/// <summary>
/// Spreads tasks round-robin over the connected consumers that have capacity, and waits while none has.
/// </summary>
public sealed class GrpcTaskDispatcher : ITaskDispatcher
{
    private static readonly Counter<long> Sent = RotorMetrics.Meter.CreateCounter<long>("rotor.transport.tasks_sent");
    private static readonly UpDownCounter<int> Consumers =
        RotorMetrics.Meter.CreateUpDownCounter<int>("rotor.transport.consumers");

    private readonly Lock _gate = new();
    private readonly List<ConsumerSession> _sessions = [];
    private readonly TimeProvider _time;
    private TaskCompletionSource _capacityChanged = NewSignal();
    private int _next;

    public GrpcTaskDispatcher(TimeProvider time) => _time = time;

    public async ValueTask DispatchAsync(IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        var index = 0;
        while (true)
        {
            Task capacityChanged;
            lock (_gate)
            {
                var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
                for (; index < batch.Count; index++)
                {
                    var dispatch = batch[index];

                    // An expired attempt is redelivered by the lease sweep.
                    if (dispatch.LeaseExpiresAtUnixMs > now && !TrySend(dispatch, now))
                    {
                        break;
                    }
                }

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

    /// <summary>Frees the capacity a delivery held.</summary>
    internal void Release(ConsumerSession session, string taskId, long version)
    {
        lock (_gate)
        {
            if (session.Outstanding.Remove((taskId, version)))
            {
                Signal();
            }
        }
    }

    /// <summary>
    /// Called before a queued task is written. Returns false for an expired attempt, which must not be sent.
    /// </summary>
    internal bool TryStartSending(ConsumerSession session, V1.TaskDelivery task)
    {
        lock (_gate)
        {
            var key = (task.TaskId, task.Version);
            if (task.LeaseExpiresAtUnixMs > _time.GetUtcNow().ToUnixTimeMilliseconds()
                && session.Outstanding.Contains(key))
            {
                // Only from here on can the lease's expiry free the capacity.
                session.Expiries.Enqueue(key, task.LeaseExpiresAtUnixMs);
                return true;
            }

            if (session.Outstanding.Remove(key))
            {
                Signal();
            }

            return false;
        }
    }

    private bool TrySend(TaskDispatch dispatch, long now)
    {
        for (var i = 0; i < _sessions.Count; i++)
        {
            var session = _sessions[_next = (_next + 1) % _sessions.Count];
            if (!session.HasCapacity(now))
            {
                continue;
            }

            session.Outstanding.Add((dispatch.TaskId, dispatch.Version));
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

    private void Signal()
    {
        _capacityChanged.TrySetResult();
        _capacityChanged = NewSignal();
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>Either a task to deliver or the result of an acknowledgment.</summary>
internal readonly record struct Outbound(V1.TaskDelivery? Task, AckResult? Result);

/// <summary>State of one consumer stream. Capacity is guarded by the dispatcher's lock.</summary>
internal sealed class ConsumerSession(string consumer, int maxInFlight)
{
    public KeyValuePair<string, object?> Tag { get; } = new("consumer", consumer);

    public HashSet<(string TaskId, long Version)> Outstanding { get; } = [];

    public PriorityQueue<(string TaskId, long Version), long> Expiries { get; } = new();

    public Channel<Outbound> Responses { get; } =
        Channel.CreateUnbounded<Outbound>(new UnboundedChannelOptions { SingleReader = true });

    public bool HasCapacity(long now)
    {
        while (Expiries.TryPeek(out var key, out var expiresAt) && (expiresAt <= now || !Outstanding.Contains(key)))
        {
            Expiries.Dequeue();
            Outstanding.Remove(key);
        }

        return Outstanding.Count < maxInFlight;
    }
}
