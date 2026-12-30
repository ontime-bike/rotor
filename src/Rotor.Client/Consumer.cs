using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using Proto = Rotor.Transport.Grpc.V1;

namespace Rotor.Client;

/// <summary>
/// One run of <see cref="RotorClient.ConsumeAsync"/>. Handlers and their acknowledgments outlive the streams:
/// after a reconnect, the new stream renews the leases and sends what the server has not answered.
/// </summary>
internal sealed class Consumer(
    Proto.Rotor.RotorClient client,
    Metadata headers,
    ILogger logger,
    string queue,
    Func<RotorTask, CancellationToken, Task<TaskResult>> handler,
    ConsumeOptions options)
{
    private const int MaxBatchItems = 500;
    private const int MaxBatchBytes = 2 * 1024 * 1024;
    // The server's default limit on a message, less room for the envelope.
    private const int MaxAckBytes = 4 * 1024 * 1024 - 1024;

    private static readonly TimeSpan Tick = TimeSpan.FromMilliseconds(100);

    private readonly Lock _gate = new();
    private readonly Dictionary<string, Running> _running = new(StringComparer.Ordinal);
    private readonly Dictionary<(string TaskId, long Version), PendingAck> _acks = [];
    private readonly SemaphoreSlim _slots = new(options.MaxInFlight);
    private readonly SemaphoreSlim _changed = new(0);
    private volatile bool _stopping;

    public async Task RunAsync(CancellationToken stop)
    {
        // Cancelled once draining has taken too long, or the consumer fails.
        using var abort = new CancellationTokenSource();
        using var registration = stop.Register(() =>
        {
            _stopping = true;
            abort.CancelAfter(options.DrainTimeout);
            _changed.Release();
        });

        var delay = options.MinReconnectDelay;
        try
        {
            while (!abort.IsCancellationRequested && !(_stopping && IsDrained()))
            {
                var started = Environment.TickCount64;
                try
                {
                    await RunStreamAsync(abort.Token);
                }
                catch (RpcException exception) when (exception.StatusCode is StatusCode.Unauthenticated
                    or StatusCode.PermissionDenied or StatusCode.InvalidArgument or StatusCode.Unimplemented or StatusCode.NotFound)
                {
                    throw;
                }
                catch (Exception exception) when (exception is RpcException or IOException
                    or OperationCanceledException or InvalidOperationException)
                {
                    if (!abort.IsCancellationRequested)
                    {
                        logger.LogWarning(exception, "The consumer stream broke");
                    }
                }

                if (_stopping && IsDrained())
                {
                    break;
                }

                if (Environment.TickCount64 - started > options.MaxReconnectDelay.TotalMilliseconds)
                {
                    delay = options.MinReconnectDelay;
                }

                try
                {
                    // Jitter keeps consumers that lost the same server from returning together.
                    await Task.Delay(
                        delay * (0.5 + Random.Shared.NextDouble() / 2), _stopping ? abort.Token : stop);
                }
                catch (OperationCanceledException)
                {
                }

                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, options.MaxReconnectDelay.Ticks));
            }
        }
        finally
        {
            Abandon();
        }
    }

    private async Task RunStreamAsync(CancellationToken abort)
    {
        using var session = CancellationTokenSource.CreateLinkedTokenSource(abort);
        using var call = client.Consume(headers, cancellationToken: session.Token);
        lock (_gate)
        {
            foreach (var running in _running.Values)
            {
                running.HeartbeatDue = 0;
            }

            foreach (var ack in _acks.Values)
            {
                ack.Sent = false;
            }
        }

        Task sending = Task.CompletedTask;
        try
        {
            try
            {
                await call.RequestStream.WriteAsync(
                    new Proto.ConsumeRequest
                    {
                        Subscribe = new Proto.Subscribe
                        {
                            Queue = queue,
                            Consumer = options.Consumer,
                            MaxInFlight = options.MaxInFlight
                        }
                    },
                    session.Token);
                sending = SendAsync(call.RequestStream, session.Token);
            }
            catch (Exception exception) when (exception is RpcException or IOException or InvalidOperationException)
            {
                // Reading reports why the server closed the stream.
            }

            while (await call.ResponseStream.MoveNext(session.Token))
            {
                Receive(call.ResponseStream.Current);
            }
        }
        finally
        {
            await session.CancelAsync();
            await sending;
        }
    }

    private void Receive(Proto.ConsumeResponse response)
    {
        foreach (var result in response.Results)
        {
            bool known;
            lock (_gate)
            {
                known = _acks.Remove((result.TaskId, result.Version));
            }

            if (known)
            {
                Report(result);
            }
        }

        foreach (var heartbeat in response.Heartbeats)
        {
            Renewed(heartbeat);
        }

        foreach (var delivery in response.Tasks)
        {
            // A stopping consumer starts nothing; the task returns when its lease expires.
            if (!_stopping)
            {
                Start(delivery);
            }
        }

        _changed.Release();
    }

    private void Report(Proto.AckResult result)
    {
        var status = result.Status switch
        {
            Proto.AckStatus.Accepted => AcknowledgmentStatus.Accepted,
            Proto.AckStatus.NotFound => AcknowledgmentStatus.NotFound,
            Proto.AckStatus.VersionMismatch => AcknowledgmentStatus.VersionMismatch,
            Proto.AckStatus.NotInFlight => AcknowledgmentStatus.NotInFlight,
            Proto.AckStatus.Invalid => AcknowledgmentStatus.Invalid,
            _ => AcknowledgmentStatus.Error
        };
        try
        {
            options.OnAcknowledged?.Invoke(new Acknowledgment(result.TaskId, result.Version, status));
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "OnAcknowledged failed for task {TaskId}", result.TaskId);
        }
    }

    private void Renewed(Proto.HeartbeatResult heartbeat)
    {
        lock (_gate)
        {
            if (!_running.TryGetValue(heartbeat.TaskId, out var running) || running.Version != heartbeat.Version)
            {
                return;
            }

            if (heartbeat.Status == Proto.AckStatus.Accepted)
            {
                running.Interval = HeartbeatInterval(heartbeat.LeaseRemainingMs, heartbeat.LeaseExpiresAtUnixMs);
                running.ExpireIn(heartbeat.LeaseRemainingMs);
            }
            else if (heartbeat.Status != Proto.AckStatus.Error)
            {
                logger.LogWarning("Task {TaskId} lost its lease: {Status}", heartbeat.TaskId, heartbeat.Status);
                _running.Remove(heartbeat.TaskId);
                running.Cancel();
            }
        }
    }

    private void Start(Proto.TaskDelivery delivery)
    {
        var interval = HeartbeatInterval(delivery.LeaseRemainingMs, delivery.LeaseExpiresAtUnixMs);
        var running = new Running(delivery.Version)
        {
            Interval = interval,
            HeartbeatDue = Environment.TickCount64 + (long)interval.TotalMilliseconds
        };
        running.ExpireIn(delivery.LeaseRemainingMs);
        lock (_gate)
        {
            // A delivery of a task still being handled means the older attempt lost its lease.
            if (_running.Remove(delivery.TaskId, out var previous))
            {
                previous.Cancel();
            }

            _running.Add(delivery.TaskId, running);
        }

        var task = new RotorTask(
            delivery.TaskId,
            delivery.Payload.Memory,
            DateTimeOffset.FromUnixTimeMilliseconds(delivery.ScheduleAtUnixMs),
            delivery.Version);
        _ = Task.Run(() => HandleAsync(task, running));
    }

    private async Task HandleAsync(RotorTask task, Running running)
    {
        var holdsSlot = false;
        Proto.Ack? ack = null;
        try
        {
            // Waiting tasks are renewed too. There are some only after a reconnect.
            await _slots.WaitAsync(running.Token);
            holdsSlot = true;
            if (!_stopping)
            {
                ack = ToAck(task, await handler(task, running.Token));
            }
        }
        catch (OperationCanceledException) when (running.Token.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Handling task {TaskId} failed", task.Id);
        }

        lock (_gate)
        {
            // Not there if the lease was lost.
            if (_running.TryGetValue(task.Id, out var current) && current == running)
            {
                _running.Remove(task.Id);
                running.StopExpiry();
                if (ack is not null)
                {
                    _acks[(task.Id, task.Version)] = new PendingAck(ack);
                }
            }
        }

        if (holdsSlot)
        {
            _slots.Release();
        }

        _changed.Release();
    }

    private static Proto.Ack ToAck(RotorTask task, TaskResult result)
    {
        var ack = new Proto.Ack { TaskId = task.Id, Version = task.Version };
        if (result.ScheduleAt is not { } scheduleAt)
        {
            ack.Complete = new Proto.Complete();
            return ack;
        }

        ack.Reschedule = new Proto.Reschedule { ScheduleAtUnixMs = scheduleAt.ToUnixTimeMilliseconds() };
        if (result.Payload is { } payload)
        {
            ack.Reschedule.Payload = ByteString.CopyFrom(payload.Span);
        }

        // Sending it would break every stream it was tried on.
        return ack.CalculateSize() <= MaxAckBytes
            ? ack
            : throw new InvalidOperationException("The new payload is too large to send.");
    }

    private async Task SendAsync(IClientStreamWriter<Proto.ConsumeRequest> requests, CancellationToken cancellationToken)
    {
        try
        {
            var drainSent = false;
            while (true)
            {
                while (true)
                {
                    var acks = NextAcks();

                    // Ahead of the acks, or the capacity they free would be filled with more tasks.
                    if (_stopping && !drainSent)
                    {
                        await requests.WriteAsync(
                            new Proto.ConsumeRequest { Drain = new Proto.Drain() }, cancellationToken);
                        drainSent = true;
                    }

                    if (acks.Acks.Count == 0)
                    {
                        break;
                    }

                    await requests.WriteAsync(new Proto.ConsumeRequest { Acks = acks }, cancellationToken);
                }

                while (DueHeartbeats() is { Tasks.Count: > 0 } heartbeat)
                {
                    await requests.WriteAsync(new Proto.ConsumeRequest { Heartbeat = heartbeat }, cancellationToken);
                }

                if (_stopping && IsDrained())
                {
                    // The server then ends the stream.
                    await requests.CompleteAsync();
                    return;
                }

                await _changed.WaitAsync(UntilNextHeartbeat(), cancellationToken);
                while (_changed.Wait(0))
                {
                    // One pass serves all the changes so far.
                }
            }
        }
        catch (Exception exception) when (exception is RpcException or IOException or OperationCanceledException
            or InvalidOperationException)
        {
            // The reading side observes the failure and reconnects.
        }
    }

    private Proto.AckBatch NextAcks()
    {
        var batch = new Proto.AckBatch();
        var bytes = 0;
        lock (_gate)
        {
            foreach (var pending in _acks.Values)
            {
                if (pending.Sent)
                {
                    continue;
                }

                var size = 1 + CodedOutputStream.ComputeMessageSize(pending.Ack);
                if (batch.Acks.Count == MaxBatchItems || (bytes > 0 && bytes + size > MaxBatchBytes))
                {
                    break;
                }

                pending.Sent = true;
                batch.Acks.Add(pending.Ack);
                bytes += size;
            }
        }

        return batch;
    }

    private Proto.Heartbeat DueHeartbeats()
    {
        var heartbeat = new Proto.Heartbeat();
        var now = Environment.TickCount64;
        lock (_gate)
        {
            foreach (var (taskId, running) in _running)
            {
                if (!running.Token.IsCancellationRequested
                    && running.HeartbeatDue <= now
                    && heartbeat.Tasks.Count < MaxBatchItems)
                {
                    running.HeartbeatDue = now + (long)running.Interval.TotalMilliseconds;
                    heartbeat.Tasks.Add(new Proto.TaskRef { TaskId = taskId, Version = running.Version });
                }
            }
        }

        return heartbeat;
    }

    private TimeSpan UntilNextHeartbeat()
    {
        var now = Environment.TickCount64;
        var wait = (long)Tick.TotalMilliseconds;
        lock (_gate)
        {
            foreach (var running in _running.Values)
            {
                if (!running.Token.IsCancellationRequested)
                {
                    wait = Math.Min(wait, running.HeartbeatDue - now);
                }
            }
        }

        return TimeSpan.FromMilliseconds(Math.Max(1, wait));
    }

    // A server that does not send the time left leaves only its own clock to go by.
    private TimeSpan HeartbeatInterval(long leaseRemainingMs, long leaseExpiresAtUnixMs)
    {
        var left = leaseRemainingMs > 0
            ? leaseRemainingMs
            : leaseExpiresAtUnixMs - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        return options.HeartbeatInterval ?? TimeSpan.FromMilliseconds(Math.Clamp(left / 3, 10, 10_000));
    }

    private bool IsDrained()
    {
        lock (_gate)
        {
            return _running.Count == 0 && _acks.Count == 0;
        }
    }

    private void Abandon()
    {
        lock (_gate)
        {
            if (_running.Count + _acks.Count > 0)
            {
                logger.LogWarning(
                    "The consumer stopped with {Running} tasks unfinished and {Acks} acknowledgments unanswered",
                    _running.Count,
                    _acks.Count);
            }

            _stopping = true;
            foreach (var running in _running.Values)
            {
                running.Cancel();
            }

            _running.Clear();
        }
    }

    // The source is never disposed: it has no timer, and a handler may still be using its token.
    private sealed class Running
    {
        private readonly CancellationTokenSource _cancellation = new();

        public Running(long version)
        {
            Version = version;
            Token = _cancellation.Token;
        }

        public long Version { get; }

        public CancellationToken Token { get; }

        public TimeSpan Interval { get; set; }

        public long HeartbeatDue { get; set; }

        /// <summary>Cancels the handler when the lease runs out, whether or not the server can be reached.</summary>
        public void ExpireIn(long milliseconds)
        {
            if (milliseconds > 0)
            {
                _cancellation.CancelAfter(TimeSpan.FromMilliseconds(milliseconds));
            }
        }

        public void StopExpiry() => _cancellation.CancelAfter(Timeout.InfiniteTimeSpan);

        // Off the caller's thread, which holds the lock.
        public void Cancel() => _ = _cancellation.CancelAsync();
    }

    private sealed class PendingAck(Proto.Ack ack)
    {
        public Proto.Ack Ack { get; } = ack;

        public bool Sent { get; set; }
    }
}
