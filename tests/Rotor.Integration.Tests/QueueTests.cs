using System.Text;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Rotor.Client;
using Rotor.Cluster.Distributed;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Core.Storage;
using Rotor.Storage.AzureBlob;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Integration.Tests;

public sealed class QueueTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task UnknownQueuesAreNotFound()
    {
        await using var host = await TestHost.StartAsync();

        await ExpectAsync(StatusCode.NotFound, async () => await host.Client.EnqueueAsync(
            new EnqueueRequest { Queue = "nope", Tasks = { new NewTask { TaskId = "a" } } }));
        await ExpectAsync(StatusCode.NotFound, async () => await host.Client.DeleteAsync(
            new DeleteRequest { Queue = "nope", TaskId = "a", Version = 1 }));
        await ExpectAsync(StatusCode.NotFound, () => SubscribeAsync(host, "nope"));
        await ExpectAsync(StatusCode.InvalidArgument, async () => await host.Client.EnqueueAsync(
            new EnqueueRequest { Tasks = { new NewTask { TaskId = "a" } } }));
        await ExpectAsync(StatusCode.InvalidArgument, () => SubscribeAsync(host, ""));
        await ExpectAsync(StatusCode.InvalidArgument, async () => await host.Client.CreateQueueAsync(
            new CreateQueueRequest { Queue = "a/b" }));
    }

    [Theory]
    [InlineData("", StatusCode.InvalidArgument)]
    [InlineData("nope", StatusCode.NotFound)]
    public async Task ARefusedSubscriptionLeavesNoDeletionHandlerBehind(string queue, StatusCode status)
    {
        await using var host = await TestHost.StartAsync();
        var handlers = host.Node.Queues.RemovedHandlers;

        await ExpectAsync(status, () => SubscribeAsync(host, queue));

        Assert.Equal(handlers, host.Node.Queues.RemovedHandlers);
    }

    [Fact]
    public async Task TheSdkManagesQueuesAndStopsAConsumerWhoseQueueIsDeleted()
    {
        await using var host = await TestHost.StartAsync();
        using var client = new RotorClient(new RotorClientOptions { Address = host.Address });

        Assert.True(await client.CreateQueueAsync("orders"));
        Assert.False(await client.CreateQueueAsync("orders"));
        Assert.Equal(["orders", "q"], await client.ListQueuesAsync());
        Assert.True(await client.EnqueueAsync("orders", "a", "x"u8.ToArray()));

        var handled = new TaskCompletionSource<string>();
        using var stop = new CancellationTokenSource(Patience);
        var consuming = client.ConsumeAsync(
            "orders",
            (task, _) =>
            {
                handled.TrySetResult(task.Id);
                return Task.FromResult(TaskResult.Complete());
            },
            cancellationToken: stop.Token);
        Assert.Equal("a", await handled.Task.WaitAsync(Patience));

        Assert.True(await client.DeleteQueueAsync("orders"));
        Assert.False(await client.DeleteQueueAsync("orders"));
        var exception = await Assert.ThrowsAsync<RpcException>(() => consuming.WaitAsync(Patience));
        Assert.Equal(StatusCode.NotFound, exception.StatusCode);
    }

    [Fact]
    public async Task ConsumersReceiveOnlyTheirQueueAndAFullOrAbsentOneHoldsNothingBack()
    {
        await using var host = await TestHost.StartAsync();
        foreach (var queue in new[] { "full", "offline" })
        {
            await host.Node.CreateQueueAsync(queue);
        }

        using var full = await SubscribeAsync(host, "full", maxInFlight: 1);
        await EnqueueAsync(host, "offline", "a");
        await EnqueueAsync(host, "full", "a");
        await EnqueueAsync(host, "full", "b");
        await ReadTaskAsync(full);
        using var consumer = await TestConsumer.SubscribeAsync(host);
        await host.EnqueueAsync("a", "for q");

        Assert.Equal("for q", (await consumer.NextTaskAsync()).Payload.ToStringUtf8());
        Assert.True(await consumer.IsIdleAsync(TimeSpan.FromMilliseconds(200)));
        Assert.Equal(TaskState.Scheduled, (await host.Node.GetAsync("offline", "a"))!.State);
    }

    [Fact]
    public async Task QueuesWorkAcrossNodes()
    {
        var storage = new SharedStorage();
        var cluster = new InMemoryClusterStore(TimeProvider.System);
        await using var a = await StartNodeAsync("a", storage, cluster);
        await using var b = await StartNodeAsync("b", storage, cluster);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        await a.Client.CreateQueueAsync(new CreateQueueRequest { Queue = "orders" });
        var id = Enumerable.Range(0, 1000).Select(i => $"task-{i}").First(i => b.Node.Owns("orders", i));

        // Added through the node that does not own the task, and consumed there.
        await EnqueueAsync(a, "orders", id);
        using var consumer = await SubscribeAsync(a, "orders");
        var task = await ReadTaskAsync(consumer);
        Assert.Equal(id, task.TaskId);
        await consumer.RequestStream.WriteAsync(new ConsumeRequest
        {
            Acks = new AckBatch { Acks = { TestConsumer.Complete(task) } }
        });
        Assert.True(await consumer.ResponseStream.MoveNext(default).WaitAsync(Patience));
        Assert.Equal(AckStatus.Accepted, Assert.Single(consumer.ResponseStream.Current.Results).Status);
        Assert.Null(await b.Node.GetAsync("orders", id));

        await EnqueueAsync(a, "orders", id);
        await ReadTaskAsync(consumer);
        await b.Client.DeleteQueueAsync(new DeleteQueueRequest { Queue = "orders" });

        await ExpectAsync(StatusCode.NotFound, async () => await consumer.ResponseStream.MoveNext(default));
        await EventuallyAsync(() => b.Node.GetStatsAsync().GetAwaiter().GetResult() is { Scheduled: 0, InFlight: 0 });
    }

    [AzuriteFact]
    public async Task AzureBlobKeepsQueues()
    {
        var container = $"test-{Guid.NewGuid():N}";
        IRotorStorage Open() => new AzureBlobStorage(Azurite.ConnectionString, container);
        var storage = Open();
        Assert.Empty(await storage.ListQueuesAsync(default));
        await storage.InitializeAsync(4, default);

        Assert.True(await storage.CreateQueueAsync(new QueueId("Orders", 1), default));
        Assert.False(await storage.CreateQueueAsync(new QueueId("Orders", 2), default));
        Assert.True(await storage.CreateQueueAsync(new QueueId("orders", 3), default));
        Assert.True(await storage.CreateQueueAsync(new QueueId("..", 4), default));

        var queues = await Open().ListQueuesAsync(default);
        Assert.Equal(
            [new QueueId("..", 4), new QueueId("Orders", 1), new QueueId("orders", 3)],
            queues.OrderBy(q => q.Name, StringComparer.Ordinal));
        Assert.True(await storage.DeleteQueueAsync("Orders", default));
        Assert.False(await storage.DeleteQueueAsync("Orders", default));
        Assert.Equal(2, (await Open().ListQueuesAsync(default)).Count);
    }

    private static async Task<TestHost> StartNodeAsync(
        string nodeId, IRotorStorage storage, IClusterStore cluster)
    {
        var address = $"http://127.0.0.1:{TestHost.FreePort()}";
        return await TestHost.StartAsync(
            services =>
            {
                services.AddSingleton(storage);
                services.AddSingleton(cluster);
                services.AddSingleton(new DistributedOptions
                {
                    Node = new ClusterNode(nodeId, address),
                    LeaseDuration = TimeSpan.FromSeconds(2),
                    Interval = TimeSpan.FromMilliseconds(100)
                });
            },
            null,
            $"--Kestrel:Endpoints:Internal:Url={address}",
            "--Rotor:Cluster:Mode=Distributed",
            "--Rotor:Cluster:AdvertisedAddress=unused",
            "--Rotor:Storage:Provider=AzureBlob",
            "--Rotor:Durability:Mode=Immediate");
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(Patience);
        while (!condition())
        {
            await Task.Delay(20, deadline.Token);
        }
    }

    private static async Task EnqueueAsync(TestHost host, string queue, string id) =>
        await host.Client.EnqueueAsync(new EnqueueRequest
        {
            Queue = queue,
            Tasks = { new NewTask { TaskId = id, ScheduleAtUnixMs = 1 } }
        });

    private static async Task<AsyncDuplexStreamingCall<ConsumeRequest, ConsumeResponse>> SubscribeAsync(
        TestHost host, string queue, int maxInFlight = 10)
    {
        var call = host.Client.Consume(deadline: DateTime.UtcNow + Patience);
        await call.RequestStream.WriteAsync(new ConsumeRequest
        {
            Subscribe = new Subscribe { Queue = queue, Consumer = "test", MaxInFlight = maxInFlight }
        });

        // A refused subscription ends the call, which only reading shows.
        if (queue.Length == 0 || !host.Node.Queues.Contains(queue))
        {
            await call.ResponseStream.MoveNext(default);
        }

        return call;
    }

    private static async Task<TaskDelivery> ReadTaskAsync(
        AsyncDuplexStreamingCall<ConsumeRequest, ConsumeResponse> call)
    {
        Assert.True(await call.ResponseStream.MoveNext(default));
        return Assert.Single(call.ResponseStream.Current.Tasks);
    }

    private static async Task ExpectAsync(StatusCode status, Func<Task> call) =>
        Assert.Equal(status, (await Assert.ThrowsAsync<RpcException>(call)).StatusCode);
}
