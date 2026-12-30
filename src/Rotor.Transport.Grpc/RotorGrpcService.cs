using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Transport.Grpc;

public sealed class RotorGrpcService(
    Func<RotorNode> node,
    GrpcTaskDispatcher dispatcher,
    IHostApplicationLifetime lifetime,
    ILogger<RotorGrpcService> logger,
    RotorRouter? router = null) : V1.Rotor.RotorBase
{
    private readonly RotorRouter _router = router ?? new RotorRouter(node);

    private const int MaxPendingAcks = 1000;
    private const int MaxResponseItems = 500;
    // Well below the 4 MiB that gRPC clients accept by default.
    private const int MaxResponseBytes = 2 * 1024 * 1024;

    public override async Task<CreateQueueResponse> CreateQueue(CreateQueueRequest request, ServerCallContext context)
    {
        if (!QueueId.IsValidName(request.Queue))
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                $"A queue name has 1 to {QueueId.MaxNameLength} ASCII letters, digits, '.', '_' or '-'."));
        }

        return new CreateQueueResponse
        {
            Created = await node().CreateQueueAsync(request.Queue, context.CancellationToken)
        };
    }

    public override async Task<DeleteQueueResponse> DeleteQueue(DeleteQueueRequest request, ServerCallContext context)
    {
        RequireQueueName(request.Queue);
        return new DeleteQueueResponse
        {
            Deleted = await node().DeleteQueueAsync(request.Queue, context.CancellationToken)
        };
    }

    public override async Task<ListQueuesResponse> ListQueues(ListQueuesRequest request, ServerCallContext context) =>
        new() { Queues = { await node().ListQueuesAsync(context.CancellationToken) } };

    public override async Task<EnqueueResponse> Enqueue(
        EnqueueRequest request, ServerCallContext context)
    {
        if (request.Tasks.Any(t => t.TaskId.Length == 0 || !RotorOperations.IsTimestamp(t.ScheduleAtUnixMs)))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Every task needs an ID and a valid schedule."));
        }

        await RequireQueueAsync(request.Queue, context.CancellationToken);
        var created = await AvailableAsync(
            () => _router.EnqueueAsync(request.Queue, request.Tasks, context.CancellationToken));
        return new EnqueueResponse { Created = { created } };
    }

    public override async Task<DeleteResponse> Delete(DeleteRequest request, ServerCallContext context)
    {
        if (request.TaskId.Length == 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "A task ID is required."));
        }

        await RequireQueueAsync(request.Queue, context.CancellationToken);
        return new DeleteResponse
        {
            Deleted = await AvailableAsync(() => _router.DeleteAsync(request, context.CancellationToken))
        };
    }

    private static void RequireQueueName(string queue)
    {
        if (queue.Length == 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "A queue name is required."));
        }
    }

    private async Task RequireQueueAsync(string queue, CancellationToken cancellationToken)
    {
        RequireQueueName(queue);
        try
        {
            await node().Queues.ResolveAsync(queue, cancellationToken);
        }
        catch (QueueNotFoundException exception)
        {
            throw NotFound(exception.Message);
        }
    }

    private static RpcException NotFound(string message) => new(new Status(StatusCode.NotFound, message));

    private static async Task<T> AvailableAsync<T>(Func<Task<T>> operation)
    {
        try
        {
            return await operation();
        }
        catch (QueueNotFoundException exception)
        {
            throw NotFound(exception.Message);
        }
        catch (RpcException exception) when (exception.StatusCode == StatusCode.NotFound)
        {
            throw NotFound(exception.Status.Detail);
        }
        catch (Exception exception) when (exception is PartitionNotOwnedException or RpcException)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "The owner of the partition cannot be reached."));
        }
    }

    public override async Task Consume(
        IAsyncStreamReader<ConsumeRequest> requestStream,
        IServerStreamWriter<ConsumeResponse> responseStream,
        ServerCallContext context)
    {
        // Streams never end on their own, so they must close for the server to shut down.
        // Not disposed, because a refresh of the queues may still be cancelling it when the call ends.
        var deleted = new CancellationTokenSource();
        using var closing = CancellationTokenSource.CreateLinkedTokenSource(
            context.CancellationToken, lifetime.ApplicationStopping, deleted.Token);
        var queue = "";
        void OnQueueRemoved(string name)
        {
            if (name == queue)
            {
                deleted.Cancel();
            }
        }

        try
        {
            if (!await requestStream.MoveNext(closing.Token)
                || requestStream.Current.Subscribe is not { MaxInFlight: > 0 } subscribe)
            {
                throw new RpcException(new Status(
                    StatusCode.InvalidArgument, "The first message must subscribe with a positive max_in_flight."));
            }

            RequireQueueName(subscribe.Queue);
            queue = subscribe.Queue;
            node().Queues.Removed += OnQueueRemoved;
            await RequireQueueAsync(queue, closing.Token);
            var session = dispatcher.Register(queue, subscribe.Consumer, subscribe.MaxInFlight);
            using var pendingAcks = new SemaphoreSlim(MaxPendingAcks);
            var writing = WriteAsync(session, pendingAcks, responseStream, closing);
            try
            {
                while (await requestStream.MoveNext(closing.Token))
                {
                    if (requestStream.Current.Drain is not null)
                    {
                        dispatcher.Drain(session);
                    }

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

            if (deleted.IsCancellationRequested)
            {
                throw NotFound($"Queue '{queue}' was deleted.");
            }
        }
        finally
        {
            if (queue.Length > 0)
            {
                node().Queues.Removed -= OnQueueRemoved;
            }
        }
    }

    private async Task AcknowledgeAsync(ConsumerSession session, Ack ack)
    {
        AckStatus status;
        try
        {
            status = await _router.AcknowledgeAsync(session.Queue, ack);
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
                result = await _router.RenewAsync(session.Queue, task);
                outcome = result.Status switch
                {
                    AckStatus.Accepted => new LeaseRenewal(RescheduleResult.Accepted, result.LeaseExpiresAtUnixMs),
                    AckStatus.NotFound => new LeaseRenewal(RescheduleResult.NotFound),
                    AckStatus.VersionMismatch => new LeaseRenewal(RescheduleResult.VersionMismatch),
                    _ => new LeaseRenewal(RescheduleResult.NotInFlight)
                };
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

        if (result.Status == AckStatus.Accepted)
        {
            result.LeaseRemainingMs = dispatcher.RemainingMs(result.LeaseExpiresAtUnixMs);
        }

        session.Responses.Writer.TryWrite(new Outbound(Heartbeat: result));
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
