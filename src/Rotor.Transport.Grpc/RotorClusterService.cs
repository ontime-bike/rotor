using Grpc.Core;
using Microsoft.Extensions.Hosting;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Transport.Grpc.Cluster.V1;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Transport.Grpc;

/// <summary>Serves the requests other nodes forward to this one.</summary>
public sealed class RotorClusterService(
    Func<RotorNode> node,
    GrpcTaskDispatcher dispatcher,
    IHostApplicationLifetime lifetime) : Cluster.V1.RotorCluster.RotorClusterBase
{
    public override async Task Relay(
        IAsyncStreamReader<RelayRequest> requestStream,
        IServerStreamWriter<CapacityGrant> responseStream,
        ServerCallContext context)
    {
        // Streams never end on their own, so they must close for the server to shut down.
        using var closing = CancellationTokenSource.CreateLinkedTokenSource(
            context.CancellationToken, lifetime.ApplicationStopping);
        await new RelaySession(dispatcher, closing).RunAsync(requestStream, responseStream);
    }

    public override async Task<ClusterEnqueueResponse> Enqueue(EnqueueRequest request, ServerCallContext context)
    {
        var created = await Task.WhenAll(request.Tasks.Select(
            t => RotorOperations.TryEnqueueAsync(node(), t, context.CancellationToken)));
        return new ClusterEnqueueResponse
        {
            Outcomes =
            {
                created.Select(c => c switch
                {
                    true => EnqueueOutcome.Created,
                    false => EnqueueOutcome.Exists,
                    null => EnqueueOutcome.NotApplied
                })
            }
        };
    }

    public override Task<DeleteResponse> Delete(DeleteRequest request, ServerCallContext context) =>
        OwnedAsync(async () => new DeleteResponse
        {
            Deleted = await node().DeleteAsync(request.TaskId, request.Version, context.CancellationToken)
        });

    public override Task<AckResult> Acknowledge(Ack request, ServerCallContext context) =>
        OwnedAsync(async () => new AckResult
        {
            TaskId = request.TaskId,
            Version = request.Version,
            Status = await RotorOperations.AcknowledgeAsync(node(), request)
        });

    public override Task<HeartbeatResult> Renew(TaskRef request, ServerCallContext context) =>
        OwnedAsync(() => RotorOperations.RenewAsync(node(), request));

    private static async Task<T> OwnedAsync<T>(Func<Task<T>> operation)
    {
        try
        {
            return await operation();
        }
        catch (PartitionNotOwnedException exception)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, exception.Message));
        }
    }
}
