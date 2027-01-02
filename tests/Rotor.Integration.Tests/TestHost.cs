using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Rotor.Core;
using Rotor.Host;
using Rotor.Transport.Grpc.V1;
using GrpcClient = Rotor.Transport.Grpc.V1.Rotor.RotorClient;

namespace Rotor.Integration.Tests;

internal sealed class TestHost : IAsyncDisposable
{
    private static readonly ConcurrentDictionary<int, bool> HandedOut = new();

    private readonly WebApplication _app;
    private readonly GrpcChannel _channel;

    private TestHost(WebApplication app, int grpcPort, int httpPort)
    {
        _app = app;
        _channel = GrpcChannel.ForAddress($"http://127.0.0.1:{grpcPort}");
        Client = new GrpcClient(_channel);
        Http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{httpPort}") };
    }

    public GrpcClient Client { get; }

    public RotorNode Node => _app.Services.GetRequiredService<RotorNodeService>().Node;

    public GrpcChannel Channel => _channel;

    public IServiceProvider Services => _app.Services;

    public HttpClient Http { get; }

    public string Address { get; private set; } = "";

    public static Task<TestHost> StartAsync(params string[] settings) => StartAsync(null, null, settings);

    public static async Task<TestHost> StartAsync(
        Action<IServiceCollection>? configure, int? port, params string[] settings)
    {
        var grpcPort = port ?? FreePort();
        var httpPort = FreePort();
        var app = RotorHost.Build(
        [
            $"--Kestrel:Endpoints:Grpc:Url=http://127.0.0.1:{grpcPort}",
            $"--Kestrel:Endpoints:Http:Url=http://127.0.0.1:{httpPort}",
            "--Rotor:Storage:Provider=Memory",
            "--Rotor:PartitionCount=4",
            "--Rotor:SlotGranularityMs=10",
            "--Logging:LogLevel:Default=Warning",
            .. settings
        ], configure);
        await app.StartAsync();
        var host = new TestHost(app, grpcPort, httpPort) { Address = $"http://127.0.0.1:{grpcPort}" };
        await host.Node.CreateQueueAsync(QueueDefaults.Queue);
        return host;
    }

    public async Task EnqueueAsync(string taskId, string payload, DateTimeOffset? scheduleAt = null) =>
        await Client.EnqueueAsync(new EnqueueRequest
        {
            Queue = QueueDefaults.Queue,
            Tasks =
            {
                new NewTask
                {
                    TaskId = taskId,
                    Payload = ByteString.CopyFromUtf8(payload),
                    ScheduleAtUnixMs = (scheduleAt ?? DateTimeOffset.UtcNow).ToUnixTimeMilliseconds()
                }
            }
        });

    /// <summary>Announces the shutdown without yet closing connections.</summary>
    public void BeginShutdown() => _app.Lifetime.StopApplication();

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
        _channel.Dispose();
        Http.Dispose();
    }

    // The system may offer a port again before the host it was meant for has bound it.
    public static int FreePort()
    {
        while (true)
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            if (HandedOut.TryAdd(port, true))
            {
                return port;
            }
        }
    }
}

internal sealed class TestConsumer : IDisposable
{
    private readonly AsyncDuplexStreamingCall<ConsumeRequest, ConsumeResponse> _call;
    private readonly Queue<TaskDelivery> _tasks = new();
    private readonly Queue<AckResult> _results = new();
    private readonly Queue<HeartbeatResult> _heartbeats = new();
    private readonly CancellationTokenSource _timeout = new(TimeSpan.FromSeconds(20));
    private Task<bool>? _reading;

    private TestConsumer(AsyncDuplexStreamingCall<ConsumeRequest, ConsumeResponse> call) => _call = call;

    public static async Task<TestConsumer> SubscribeAsync(TestHost host, int maxInFlight = 100)
    {
        var consumer = new TestConsumer(host.Client.Consume());
        await consumer._call.RequestStream.WriteAsync(new ConsumeRequest
        {
            Subscribe = new Subscribe { Queue = QueueDefaults.Queue, Consumer = "test", MaxInFlight = maxInFlight }
        });
        return consumer;
    }

    public async Task<TaskDelivery> NextTaskAsync()
    {
        while (_tasks.Count == 0)
        {
            await ReadAsync();
        }

        return _tasks.Dequeue();
    }

    public async Task<AckStatus> AckAsync(Ack ack)
    {
        await SendAsync(ack);
        while (_results.Count == 0)
        {
            await ReadAsync();
        }

        return _results.Dequeue().Status;
    }

    public Task SendAsync(Ack ack) =>
        _call.RequestStream.WriteAsync(new ConsumeRequest { Acks = new AckBatch { Acks = { ack } } });

    public async Task<HeartbeatResult> HeartbeatAsync(TaskDelivery task)
    {
        await _call.RequestStream.WriteAsync(HeartbeatFor(task));
        while (_heartbeats.Count == 0)
        {
            await ReadAsync();
        }

        return _heartbeats.Dequeue();
    }

    public static ConsumeRequest HeartbeatFor(TaskDelivery task) =>
        new() { Heartbeat = new Heartbeat { Tasks = { new TaskRef { TaskId = task.TaskId, Version = task.Version } } } };

    public Task SendAsync(ConsumeRequest request) => _call.RequestStream.WriteAsync(request);

    /// <summary>True if no task arrives within the given time.</summary>
    public async Task<bool> IsIdleAsync(TimeSpan duration)
    {
        if (_tasks.Count > 0)
        {
            return false;
        }

        var elapsed = Task.Delay(duration);
        while (_tasks.Count == 0)
        {
            _reading ??= _call.ResponseStream.MoveNext(_timeout.Token);
            if (await Task.WhenAny(_reading, elapsed) != _reading)
            {
                return true;
            }

            await ReadAsync();
        }

        return false;
    }

    /// <summary>Half-closes the stream and returns the results still to be delivered.</summary>
    public async Task<List<AckResult>> CompleteAsync()
    {
        await _call.RequestStream.CompleteAsync();
        while (await (_reading ?? _call.ResponseStream.MoveNext(_timeout.Token)))
        {
            _reading = null;
            Collect();
        }

        return [.. _results];
    }

    public static Ack Reschedule(TaskDelivery task, DateTimeOffset at, string? payload = null)
    {
        var reschedule = new Reschedule { ScheduleAtUnixMs = at.ToUnixTimeMilliseconds() };
        if (payload is not null)
        {
            reschedule.Payload = ByteString.CopyFromUtf8(payload);
        }

        return new Ack { TaskId = task.TaskId, Version = task.Version, Reschedule = reschedule };
    }

    public static Ack Complete(TaskDelivery task) =>
        new() { TaskId = task.TaskId, Version = task.Version, Complete = new Complete() };

    public void Dispose()
    {
        _call.Dispose();
        _timeout.Dispose();
    }

    private async Task ReadAsync()
    {
        var reading = _reading ?? _call.ResponseStream.MoveNext(_timeout.Token);
        _reading = null;
        Assert.True(await reading, "The server ended the stream.");
        Collect();
    }

    private void Collect()
    {
        foreach (var task in _call.ResponseStream.Current.Tasks)
        {
            _tasks.Enqueue(task);
        }

        foreach (var result in _call.ResponseStream.Current.Results)
        {
            _results.Enqueue(result);
        }

        foreach (var heartbeat in _call.ResponseStream.Current.Heartbeats)
        {
            _heartbeats.Enqueue(heartbeat);
        }
    }
}
