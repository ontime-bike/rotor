using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Rotor.Core;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Transport.Grpc;

public sealed class RotorGrpcService(
    Func<RotorNode> node,
    GrpcTaskDispatcher dispatcher,
    IHostApplicationLifetime lifetime,
    ILogger<RotorGrpcService> logger) : V1.Rotor.RotorBase
{
    private const int MaxPendingAcks = 1000;
    private const int MaxResponseItems = 500;
    // Well below the 4 MiB that gRPC clients accept by default.
    private const int MaxResponseBytes = 2 * 1024 * 1024;

    public override async Task<EnqueueResponse> Enqueue(
        EnqueueRequest request, ServerCallContext context)
    {
        if (request.Tasks.Any(t => t.TaskId.Length == 0 || !IsTimestamp(t.ScheduleAtUnixMs)))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Every task needs an ID and a valid schedule."));
        }

        var rotor = node();
        var created = await Task.WhenAll(request.Tasks.Select(t => rotor.EnqueueAsync(
            t.TaskId,
            t.Payload.Memory,
            DateTimeOffset.FromUnixTimeMilliseconds(t.ScheduleAtUnixMs),
            context.CancellationToken)));
        return new EnqueueResponse { Created = { created } };
    }

    public override async Task<DeleteResponse> Delete(DeleteRequest request, ServerCallContext context)
    {
        if (request.TaskId.Length == 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "A task ID is required."));
        }

        return new DeleteResponse
        {
            Deleted = await node().DeleteAsync(request.TaskId, request.Version, context.CancellationToken)
        };
    }

    public override async Task Consume(
        IAsyncStreamReader<ConsumeRequest> requestStream,
        IServerStreamWriter<ConsumeResponse> responseStream,
        ServerCallContext context)
    {
        // Streams never end on their own, so they must close for the server to shut down.
        using var closing = CancellationTokenSource.CreateLinkedTokenSource(
            context.CancellationToken, lifetime.ApplicationStopping);
        try
        {
            if (!await requestStream.MoveNext(closing.Token)
                || requestStream.Current.Subscribe is not { MaxInFlight: > 0 } subscribe)
            {
                throw new RpcException(new Status(
                    StatusCode.InvalidArgument, "The first message must subscribe with a positive max_in_flight."));
            }

            var session = dispatcher.Register(subscribe.Consumer, subscribe.MaxInFlight);
            using var pendingAcks = new SemaphoreSlim(MaxPendingAcks);
            var writing = WriteAsync(session, pendingAcks, responseStream, closing);
            try
            {
                while (await requestStream.MoveNext(closing.Token))
                {
                    foreach (var ack in requestStream.Current.Acks?.Acks ?? [])
                    {
                        // Acks run concurrently so that they can share a WAL flush.
                        await pendingAcks.WaitAsync(closing.Token);
                        _ = AcknowledgeAsync(session, ack);
                    }

                    foreach (var task in requestStream.Current.Heartbeat?.Tasks ?? [])
                    {
                        await pendingAcks.WaitAsync(closing.Token);
                        _ = RenewAsync(session, task);
                    }
                }

                // The client half-closed: deliver the results of the acks it already sent.
                // Every permit is back once all of them have been written.
                for (var i = 0; i < MaxPendingAcks; i++)
                {
                    await pendingAcks.WaitAsync(closing.Token);
                }
            }
            finally
            {
                dispatcher.Unregister(session);
                await writing;
            }
        }
        catch (Exception exception) when (closing.IsCancellationRequested
            && exception is OperationCanceledException or IOException or RpcException)
        {
            if (lifetime.ApplicationStopping.IsCancellationRequested)
            {
                throw new RpcException(new Status(StatusCode.Unavailable, "The server is shutting down."));
            }
        }
    }

    private async Task AcknowledgeAsync(ConsumerSession session, Ack ack)
    {
        AckStatus status;
        try
        {
            status = await ApplyAsync(ack);
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Acknowledgment of task {TaskId} failed", ack.TaskId);
            status = AckStatus.Error;
        }

        // A faulted or rejected ack no longer occupies the consumer either.
        dispatcher.Release(session, ack.TaskId, ack.Version);
        session.Responses.Writer.TryWrite(
            new Outbound(Result: new AckResult { TaskId = ack.TaskId, Version = ack.Version, Status = status }));
    }

    private async Task RenewAsync(ConsumerSession session, TaskRef task)
    {
        var result = new HeartbeatResult { TaskId = task.TaskId, Version = task.Version, Status = AckStatus.Invalid };
        if (task.TaskId.Length > 0)
        {
            // Runs up to the first await on the read loop, so acks read later release after this.
            dispatcher.BeginRenew(session, task.TaskId, task.Version);
            LeaseRenewal? outcome = null;
            try
            {
                var renewal = await node().RenewLeaseAsync(task.TaskId, task.Version);
                outcome = renewal;
                result.Status = ToStatus(renewal.Result);
                result.LeaseExpiresAtUnixMs = renewal.LeaseExpiresAtUnixMs ?? 0;
            }
            catch (Exception exception)
            {
                // The capacity stays held until the last known expiry.
                logger.LogError(exception, "Heartbeat of task {TaskId} failed", task.TaskId);
                result.Status = AckStatus.Error;
            }
            finally
            {
                dispatcher.CompleteRenew(session, task.TaskId, task.Version, outcome);
            }
        }

        session.Responses.Writer.TryWrite(new Outbound(Heartbeat: result));
    }

    private static AckStatus ToStatus(RescheduleResult result) => result switch
    {
        RescheduleResult.Accepted => AckStatus.Accepted,
        RescheduleResult.NotFound => AckStatus.NotFound,
        RescheduleResult.VersionMismatch => AckStatus.VersionMismatch,
        _ => AckStatus.NotInFlight
    };

    private async Task<AckStatus> ApplyAsync(Ack ack)
    {
        if (ack.TaskId.Length == 0)
        {
            return AckStatus.Invalid;
        }

        switch (ack.OutcomeCase)
        {
            case Ack.OutcomeOneofCase.Reschedule when IsTimestamp(ack.Reschedule.ScheduleAtUnixMs):
                var result = await node().RescheduleAsync(
                    ack.TaskId,
                    ack.Version,
                    DateTimeOffset.FromUnixTimeMilliseconds(ack.Reschedule.ScheduleAtUnixMs),
                    ack.Reschedule.HasPayload ? ack.Reschedule.Payload.Memory : (ReadOnlyMemory<byte>?)null);
                return ToStatus(result);
            case Ack.OutcomeOneofCase.Complete:
                return await node().DeleteAsync(ack.TaskId, ack.Version) ? AckStatus.Accepted : AckStatus.VersionMismatch;
            default:
                return AckStatus.Invalid;
        }
    }

    private async Task WriteAsync(
        ConsumerSession session,
        SemaphoreSlim pendingAcks,
        IServerStreamWriter<ConsumeResponse> responseStream,
        CancellationTokenSource closing)
    {
        var reader = session.Responses.Reader;
        try
        {
            while (await reader.WaitToReadAsync(closing.Token))
            {
                var response = new ConsumeResponse();
                var bytes = 0;
                while (response.Tasks.Count + response.Results.Count + response.Heartbeats.Count < MaxResponseItems
                    && reader.TryPeek(out var item))
                {
                    // A field tag, then the length-prefixed message. An item over the limit is sent alone.
                    var size = 1 + CodedOutputStream.ComputeMessageSize((IMessage?)item.Task ?? (IMessage?)item.Result ?? item.Heartbeat!);
                    if (bytes > 0 && bytes + size > MaxResponseBytes)
                    {
                        break;
                    }

                    reader.TryRead(out _);
                    if (item.Task is { } task)
                    {
                        if (dispatcher.TryStartSending(session, task))
                        {
                            response.Tasks.Add(task);
                            bytes += size;
                        }
                    }
                    else if (item.Heartbeat is { } heartbeat)
                    {
                        response.Heartbeats.Add(heartbeat);
                        bytes += size;
                    }
                    else
                    {
                        response.Results.Add(item.Result);
                        bytes += size;
                    }
                }

                if (response.Tasks.Count + response.Results.Count + response.Heartbeats.Count == 0)
                {
                    continue;
                }

                await responseStream.WriteAsync(response, closing.Token);
                if (response.Results.Count + response.Heartbeats.Count is var written and > 0)
                {
                    pendingAcks.Release(written);
                }
            }
        }
        catch (Exception exception) when (exception is OperationCanceledException or IOException or InvalidOperationException)
        {
            // The stream is gone; unacknowledged tasks return when their leases expire.
            await closing.CancelAsync();
        }
    }

    private static bool IsTimestamp(long unixMs) =>
        unixMs >= DateTimeOffset.MinValue.ToUnixTimeMilliseconds()
        && unixMs <= DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();
}
