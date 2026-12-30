using System.Collections.Concurrent;
using System.Threading.Channels;
using Grpc.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Rotor.Cluster.SingleNode;
using Rotor.Core;
using Rotor.Core.Dispatch;
using Rotor.Storage.Memory;
using Rotor.Transport.Grpc;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Integration.Tests;

public sealed class ResponseWriterTests
{
    [Fact]
    public async Task QueuedTasksKeepTheirCapacityAndAreDroppedOnceExpired()
    {
        await using var stream = new SlowConsumerStream(maxInFlight: 2);
        await stream.DispatchAsync("sent");
        await stream.Responses.Writing;
        await stream.DispatchAsync("queued");
        stream.Time.Advance(TimeSpan.FromSeconds(31));

        // Only the delivery already being written may be given up on.
        await stream.DispatchAsync("next");
        var blocked = stream.DispatchAsync("last");
        Assert.False(blocked.IsCompleted);

        stream.Responses.Open();
        await blocked.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal("sent", await stream.Responses.NextTaskIdAsync());
        Assert.Equal("next", await stream.Responses.NextTaskIdAsync());
        Assert.Equal("last", await stream.Responses.NextTaskIdAsync());
    }

    [Fact]
    public async Task ResponsesStayBelowTheGrpcMessageLimit()
    {
        await using var stream = new SlowConsumerStream(maxInFlight: 100);
        await stream.DispatchAsync("first");
        await stream.Responses.Writing;
        int[] sizes = [500_000, 3_800_000, 900_000, 900_000, 900_000];
        for (var i = 0; i < sizes.Length; i++)
        {
            await stream.DispatchAsync($"{i}", sizes[i]);
        }

        stream.Responses.Open();
        for (var i = 0; i <= sizes.Length; i++)
        {
            await stream.Responses.NextTaskIdAsync();
        }

        Assert.All(stream.Responses.Written, response => Assert.True(response.CalculateSize() < 4 * 1024 * 1024));
    }

    private sealed class SlowConsumerStream : IAsyncDisposable
    {
        private readonly GrpcTaskDispatcher _dispatcher;
        private readonly RequestReader _requests;
        private readonly CancellationTokenSource _cancel = new();
        private readonly Task _consuming;
        private readonly RotorNode _node;

        public SlowConsumerStream(int maxInFlight)
        {
            _dispatcher = new GrpcTaskDispatcher(Time);
            _node = RotorNode.StartAsync(
                new RotorOptions(), new MemoryStorage(), new SingleNodeCoordinator(), _dispatcher)
                .GetAwaiter().GetResult();
            _node.CreateQueueAsync(QueueDefaults.Queue).GetAwaiter().GetResult();
            var service = new RotorGrpcService(
                () => _node,
                _dispatcher,
                new Lifetime(),
                NullLogger<RotorGrpcService>.Instance);
            _requests = new RequestReader(new ConsumeRequest
            {
                Subscribe = new Subscribe { Queue = QueueDefaults.Queue, Consumer = "slow", MaxInFlight = maxInFlight }
            });
            _consuming = service.Consume(_requests, Responses, new CallContext(_cancel.Token));
        }

        public FakeTimeProvider Time { get; } = new();

        public GatedWriter Responses { get; } = new();

        public Task DispatchAsync(string taskId, int payloadBytes = 1) =>
            _dispatcher.DispatchAsync(
                QueueDefaults.Queue,
                [
                    new TaskDispatch(
                        taskId, new byte[payloadBytes], 0, 1, Time.GetUtcNow().ToUnixTimeMilliseconds() + 30_000)
                ],
                _cancel.Token).AsTask();

        public async ValueTask DisposeAsync()
        {
            await _cancel.CancelAsync();
            await _consuming;
            await _node.DisposeAsync();
            _cancel.Dispose();
        }
    }

    /// <summary>Holds every write until it is opened.</summary>
    private sealed class GatedWriter : IServerStreamWriter<ConsumeResponse>
    {
        private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Channel<string> _taskIds = Channel.CreateUnbounded<string>();

        private readonly TaskCompletionSource _writing = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ConcurrentQueue<ConsumeResponse> Written { get; } = new();

        public WriteOptions? WriteOptions { get; set; }

        /// <summary>Completes when the first write has started.</summary>
        public Task Writing => _writing.Task.WaitAsync(TimeSpan.FromSeconds(10));

        public void Open() => _open.TrySetResult();

        public async Task<string> NextTaskIdAsync() =>
            await _taskIds.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        public Task WriteAsync(ConsumeResponse message) => WriteAsync(message, CancellationToken.None);

        public async Task WriteAsync(ConsumeResponse message, CancellationToken cancellationToken)
        {
            _writing.TrySetResult();
            await _open.Task.WaitAsync(cancellationToken);
            Written.Enqueue(message);
            foreach (var task in message.Tasks)
            {
                _taskIds.Writer.TryWrite(task.TaskId);
            }
        }
    }

    private sealed class RequestReader(ConsumeRequest first) : IAsyncStreamReader<ConsumeRequest>
    {
        private bool _read;

        public ConsumeRequest Current => first;

        public async Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            if (_read)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            return _read = true;
        }
    }

    private sealed class Lifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => default;

        public CancellationToken ApplicationStopping => default;

        public CancellationToken ApplicationStopped => default;

        public void StopApplication()
        {
        }
    }

    private sealed class CallContext(CancellationToken cancellationToken) : ServerCallContext
    {
        protected override CancellationToken CancellationTokenCore => cancellationToken;
        protected override string MethodCore => "Consume";
        protected override string HostCore => "localhost";
        protected override string PeerCore => "test";
        protected override DateTime DeadlineCore => DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => [];
        protected override Metadata ResponseTrailersCore => [];
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => new(null, []);

        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => Task.CompletedTask;

        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) =>
            throw new NotSupportedException();
    }
}
