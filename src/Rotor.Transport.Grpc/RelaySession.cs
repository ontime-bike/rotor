using System.Threading.Channels;
using Grpc.Core;
using Rotor.Core.Dispatch;
using Rotor.Transport.Grpc.Cluster.V1;

namespace Rotor.Transport.Grpc;

/// <summary>Holds the room one node has asked this one for, and hands its tasks to the local consumers.</summary>
internal sealed class RelaySession(GrpcTaskDispatcher dispatcher, CancellationTokenSource closing)
{
    private readonly Lock _gate = new();
    private readonly Dictionary<long, CancellationTokenSource> _wanted = [];
    private readonly Channel<CapacityGrant> _grants = Channel.CreateUnbounded<CapacityGrant>();
    private readonly List<Task> _work = [];

    // Granted slots that have neither carried a task nor been given back.
    private int _held;

    public async Task RunAsync(
        IAsyncStreamReader<RelayRequest> requests, IServerStreamWriter<CapacityGrant> responses)
    {
        var writing = WriteAsync(responses);
        try
        {
            while (await requests.MoveNext(closing.Token))
            {
                Handle(requests.Current);
            }
        }
        catch (Exception exception) when (closing.IsCancellationRequested
            && exception is OperationCanceledException or IOException or RpcException)
        {
        }
        finally
        {
            await closing.CancelAsync();
            await Task.WhenAll(_work);
            await writing;
            dispatcher.Unreserve(_held);
        }
    }

    private void Handle(RelayRequest request)
    {
        _work.RemoveAll(task => task.IsCompletedSuccessfully);
        switch (request.MessageCase)
        {
            case RelayRequest.MessageOneofCase.Want when request.Want.Max > 0:
                var cancellation = CancellationTokenSource.CreateLinkedTokenSource(closing.Token);
                lock (_gate)
                {
                    _wanted[request.Want.Id] = cancellation;
                }

                _work.Add(GrantAsync(request.Want, cancellation));
                break;
            case RelayRequest.MessageOneofCase.Cancel:
                lock (_gate)
                {
                    _wanted.GetValueOrDefault(request.Cancel)?.Cancel();
                }

                break;
            case RelayRequest.MessageOneofCase.GiveBack:
                dispatcher.Unreserve(Take(request.GiveBack));
                break;
            case RelayRequest.MessageOneofCase.Deliver:
                var batch = request.Deliver.Tasks
                    .Select(t => new TaskDispatch(
                        t.TaskId, t.Payload.Memory, t.ScheduleAtUnixMs, t.Version, t.LeaseExpiresAtUnixMs))
                    .ToArray();
                Take(batch.Length);
                _work.Add(DispatchAsync(batch));
                break;
        }
    }

    private int Take(int count)
    {
        lock (_gate)
        {
            var taken = Math.Clamp(count, 0, _held);
            _held -= taken;
            return taken;
        }
    }

    private async Task GrantAsync(CapacityRequest want, CancellationTokenSource cancellation)
    {
        try
        {
            var count = await dispatcher.ReserveAsync(want.Max, cancellation.Token);
            lock (_gate)
            {
                _held += count;
            }

            _grants.Writer.TryWrite(new CapacityGrant { Id = want.Id, Count = count });
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            lock (_gate)
            {
                _wanted.Remove(want.Id);
                cancellation.Dispose();
            }
        }
    }

    private async Task DispatchAsync(TaskDispatch[] batch)
    {
        try
        {
            await dispatcher.DispatchAsync(batch, closing.Token);
        }
        catch (OperationCanceledException)
        {
            // The owner redelivers these when their leases expire.
        }
    }

    private async Task WriteAsync(IServerStreamWriter<CapacityGrant> responses)
    {
        try
        {
            await foreach (var grant in _grants.Reader.ReadAllAsync(closing.Token))
            {
                await responses.WriteAsync(grant, closing.Token);
            }
        }
        catch (Exception exception) when (exception is OperationCanceledException or IOException or InvalidOperationException)
        {
            await closing.CancelAsync();
        }
    }
}
