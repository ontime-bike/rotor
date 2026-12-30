using System.Threading.Channels;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Logging;
using Rotor.Transport.Grpc.Cluster.V1;

namespace Rotor.Transport.Grpc;

/// <summary>The relay stream to one other node. Once broken it stays so, and the room it granted is gone.</summary>
internal sealed class PeerLink : IDisposable
{
    private readonly Lock _gate = new();
    private readonly Dictionary<long, TaskCompletionSource<int>> _pending = [];
    private readonly Channel<RelayRequest> _outgoing = Channel.CreateUnbounded<RelayRequest>();
    private readonly CancellationTokenSource _closing = new();
    private readonly GrpcChannel _channel;
    private readonly string _address;
    private readonly ILogger? _logger;
    private long _lastId;
    private bool _broken;

    public PeerLink(string address, ClusterConnector connector, ILogger? logger)
    {
        _address = address;
        _logger = logger;
        _channel = connector.Connect(address);
        var call = new Cluster.V1.RotorCluster.RotorClusterClient(_channel).Relay(cancellationToken: _closing.Token);
        _ = RunAsync(call);
    }

    public bool IsBroken
    {
        get
        {
            lock (_gate)
            {
                return _broken;
            }
        }
    }

    /// <summary>Completes once the node has reserved between 1 and <paramref name="max"/> slots.</summary>
    public async Task<int> ReserveAsync(string queue, int max, CancellationToken cancellationToken)
    {
        var granted = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        long id;
        lock (_gate)
        {
            if (_broken)
            {
                throw new IOException("The link to the node is broken.");
            }

            id = ++_lastId;
            _pending[id] = granted;
            Send(new RelayRequest { Want = new CapacityRequest { Id = id, Max = max, Queue = queue } });
        }

        using var registration = cancellationToken.Register(() =>
        {
            lock (_gate)
            {
                if (_pending.Remove(id))
                {
                    granted.TrySetCanceled(cancellationToken);
                    Send(new RelayRequest { Cancel = id });
                }
            }
        });
        return await granted.Task;
    }

    public void Send(RelayRequest request) => _outgoing.Writer.TryWrite(request);

    public void Dispose()
    {
        lock (_gate)
        {
            if (_broken)
            {
                return;
            }

            _broken = true;
            foreach (var granted in _pending.Values)
            {
                granted.TrySetException(new IOException("The link to the node is broken."));
            }

            _pending.Clear();
        }

        _closing.Cancel();
        _channel.Dispose();
    }

    private async Task RunAsync(AsyncDuplexStreamingCall<RelayRequest, CapacityGrant> call)
    {
        try
        {
            await Task.WhenAny(ReadAsync(call.ResponseStream), WriteAsync(call.RequestStream)).Unwrap();
        }
        catch (Exception exception) when (exception is RpcException or IOException
            or OperationCanceledException or InvalidOperationException or ObjectDisposedException)
        {
            // Whoever still needs the node opens a new link.
            if (!_closing.IsCancellationRequested)
            {
                _logger?.LogWarning(exception, "The relay to {Address} broke", _address);
            }
        }
        finally
        {
            Dispose();
            call.Dispose();
        }
    }

    private async Task ReadAsync(IAsyncStreamReader<CapacityGrant> responses)
    {
        while (await responses.MoveNext(_closing.Token))
        {
            var grant = responses.Current;
            lock (_gate)
            {
                if (!_pending.Remove(grant.Id, out var granted) || !granted.TrySetResult(grant.Count))
                {
                    Send(new RelayRequest
                    {
                        GiveBack = new GiveBack { Queue = grant.Queue, Count = grant.Count }
                    });
                }
            }
        }
    }

    private async Task WriteAsync(IClientStreamWriter<RelayRequest> requests)
    {
        await foreach (var request in _outgoing.Reader.ReadAllAsync(_closing.Token))
        {
            await requests.WriteAsync(request, _closing.Token);
        }
    }
}
