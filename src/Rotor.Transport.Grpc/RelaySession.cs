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

    // Granted slots that have neither carried a task nor been given back, per queue.
    private readonly Dictionary<string, int> _held = new(StringComparer.Ordinal);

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
            foreach (var (queue, held) in _held)
            {
                dispatcher.Unreserve(queue, held);
            }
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
                dispatcher.Unreserve(request.GiveBack.Queue, Take(request.GiveBack.Queue, request.GiveBack.Count));
                break;
            case RelayRequest.MessageOneofCase.Deliver:
                var batch = request.Deliver.Tasks
                    .Select(t => new TaskDispatch(
                        t.TaskId, t.Payload.Memory, t.ScheduleAtUnixMs, t.Version, t.LeaseExpiresAtUnixMs))
                    .ToArray();
                Take(request.Deliver.Queue, batch.Length);
                _work.Add(DispatchAsync(request.Deliver.Queue, batch));
                break;
        }
    }

    private int Take(string queue, int count)
    {
        lock (_gate)
        {
            var held = _held.GetValueOrDefault(queue);
            var taken = Math.Clamp(count, 0, held);
            _held[queue] = held - taken;
            return taken;
        }
    }

    private async Task GrantAsync(CapacityRequest want, CancellationTokenSource cancellation)
    {
        try
        {
            var count = await dispatcher.ReserveAsync(want.Queue, want.Max, cancellation.Token);
            lock (_gate)
            {
                _held[want.Queue] = _held.GetValueOrDefault(want.Queue) + count;
            }

            _grants.Writer.TryWrite(new CapacityGrant { Id = want.Id, Count = count, Queue = want.Queue });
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

    private async Task DispatchAsync(string queue, TaskDispatch[] batch)
    {
        try
        {
            await dispatcher.DispatchAsync(queue, batch, closing.Token);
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
