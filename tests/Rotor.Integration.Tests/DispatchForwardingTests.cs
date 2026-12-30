using Microsoft.Extensions.DependencyInjection;
using Rotor.Cluster.Distributed;
using Rotor.Core;
using Rotor.Core.Storage;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Integration.Tests;

public sealed class DispatchForwardingTests
{
    private static readonly TimeSpan Idle = TimeSpan.FromMilliseconds(500);

    private readonly SharedStorage _storage = new();
    private readonly InMemoryClusterStore _cluster = new(TimeProvider.System);

    [Fact]
    public async Task AConsumerOfOneNodeProcessesTheTasksOfAnother()
    {
        var (a, b) = await StartPairAsync();
        await using var first = a;
        await using var second = b;
        var id = IdsOwnedBy(b, 1)[0];
        using var consumer = await TestConsumer.SubscribeAsync(a);
        await b.EnqueueAsync(id, "payload");

        var task = await consumer.NextTaskAsync();
        Assert.Equal((id, "payload"), (task.TaskId, task.Payload.ToStringUtf8()));
        Assert.Equal(AckStatus.Accepted, (await consumer.HeartbeatAsync(task)).Status);
        Assert.Equal(
            AckStatus.Accepted,
            await consumer.AckAsync(TestConsumer.Reschedule(task, DateTimeOffset.UtcNow, "again")));

        var again = await consumer.NextTaskAsync();
        Assert.Equal("again", again.Payload.ToStringUtf8());
        Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Complete(again)));
        Assert.Equal(new PartitionStats(0, 0), await b.Node.GetStatsAsync());
    }

    [Fact]
    public async Task MaxInFlightCoversTheTasksOfAllNodes()
    {
        var (a, b) = await StartPairAsync();
        await using var first = a;
        await using var second = b;
        string[] ids = [.. IdsOwnedBy(a, 10), .. IdsOwnedBy(b, 10)];
        foreach (var id in ids)
        {
            await a.EnqueueAsync(id, "payload");
        }

        Assert.Equal(new PartitionStats(10, 0), await b.Node.GetStatsAsync());
        using var consumer = await TestConsumer.SubscribeAsync(a, maxInFlight: 3);
        var held = new Queue<TaskDelivery>();
        for (var i = 0; i < 3; i++)
        {
            held.Enqueue(await consumer.NextTaskAsync());
        }

        Assert.True(await consumer.IsIdleAsync(Idle));
        Assert.Equal(3, (await a.Node.GetStatsAsync()).InFlight + (await b.Node.GetStatsAsync()).InFlight);

        var received = held.Select(t => t.TaskId).ToList();
        while (held.TryDequeue(out var task))
        {
            Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Complete(task)));
            if (received.Count < ids.Length)
            {
                var next = await consumer.NextTaskAsync();
                received.Add(next.TaskId);
                held.Enqueue(next);
            }
        }

        Assert.Equal(ids.Order(), received.Order());

        // No slot was lost on the way.
        foreach (var id in (string[])[.. IdsOwnedBy(a, 12).Skip(10), .. IdsOwnedBy(b, 11).Skip(10)])
        {
            await a.EnqueueAsync(id, "payload");
        }

        for (var i = 0; i < 3; i++)
        {
            await consumer.NextTaskAsync();
        }
    }

    [Fact]
    public async Task RenewedTasksOfAnotherNodeKeepTheirSlot()
    {
        var (a, b) = await StartPairAsync("--Rotor:DefaultLeaseDurationMs=1000");
        await using var first = a;
        await using var second = b;
        var ids = IdsOwnedBy(b, 2);
        using var consumer = await TestConsumer.SubscribeAsync(a, maxInFlight: 1);
        await b.EnqueueAsync(ids[0], "payload");
        var task = await consumer.NextTaskAsync();
        await b.EnqueueAsync(ids[1], "payload");

        for (var i = 0; i < 8; i++)
        {
            Assert.Equal(AckStatus.Accepted, (await consumer.HeartbeatAsync(task)).Status);
            Assert.True(await consumer.IsIdleAsync(TimeSpan.FromMilliseconds(300)));
        }

        Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Complete(task)));
        Assert.Equal(ids[1], (await consumer.NextTaskAsync()).TaskId);
    }

    [Fact]
    public async Task TasksReturnWhenTheNodeHoldingTheirConsumerLeaves()
    {
        var (a, b) = await StartPairAsync("--Rotor:DefaultLeaseDurationMs=2000");
        await using var second = b;
        var id = IdsOwnedBy(b, 1)[0];
        TaskDelivery task;
        using (var consumer = await TestConsumer.SubscribeAsync(a))
        {
            await b.EnqueueAsync(id, "payload");
            task = await consumer.NextTaskAsync();
            await a.DisposeAsync();
        }

        using var survivor = await TestConsumer.SubscribeAsync(b);
        var redelivered = await survivor.NextTaskAsync();
        Assert.Equal(id, redelivered.TaskId);
        Assert.True(redelivered.Version > task.Version);
    }

    [Fact]
    public async Task AConsumerKeepsReceivingAfterTheOwnerLeaves()
    {
        var (a, b) = await StartPairAsync("--Rotor:DefaultLeaseDurationMs=2000");
        await using var first = a;
        var ids = IdsOwnedBy(b, 2);
        using var consumer = await TestConsumer.SubscribeAsync(a, maxInFlight: 2);
        await b.EnqueueAsync(ids[0], "payload");
        var task = await consumer.NextTaskAsync();

        await b.DisposeAsync();
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 4);

        var redelivered = await consumer.NextTaskAsync();
        Assert.Equal(task.TaskId, redelivered.TaskId);
        await a.EnqueueAsync(ids[1], "payload");
        Assert.Equal(ids[1], (await consumer.NextTaskAsync()).TaskId);
    }

    [Fact]
    public async Task ANewNodeReceivesTheTasksThatWereWaitingForRoom()
    {
        await using var a = await StartNodeAsync("a");
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 4);
        for (var i = 0; i < 20; i++)
        {
            await a.EnqueueAsync($"task-{i}", "payload");
        }

        await using var b = await StartNodeAsync("b");
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        using var consumer = await TestConsumer.SubscribeAsync(b);
        var received = new HashSet<string>();
        while (received.Count < 20)
        {
            received.Add((await consumer.NextTaskAsync()).TaskId);
        }
    }

    [Fact]
    public async Task ATaskWhoseConsumerLeftBeforeDeliveryGoesToAnotherNode()
    {
        var storage = new GatedStorage(_storage);
        await using var a = await StartNodeAsync("a");
        await using var b = await StartNodeAsync("b", storage);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        var id = IdsOwnedBy(b, 1)[0];
        await b.EnqueueAsync(id, "payload", DateTimeOffset.UtcNow.AddSeconds(1));
        var gate = new TaskCompletionSource();
        using var other = await TestConsumer.SubscribeAsync(a);
        using (var leaving = await TestConsumer.SubscribeAsync(b))
        {
            // Holds the flush that comes between reserving the consumer's room and sending the task to it.
            storage.AppendGate = gate;
            await storage.AppendHeld.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await leaving.CompleteAsync();
        }

        gate.SetResult();

        Assert.Equal(id, (await other.NextTaskAsync()).TaskId);
    }

    private async Task<(TestHost A, TestHost B)> StartPairAsync(params string[] settings)
    {
        var a = await StartNodeAsync("a", settings);
        var b = await StartNodeAsync("b", settings);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        return (a, b);
    }

    private static string[] IdsOwnedBy(TestHost host, int count) =>
        Enumerable.Range(0, 1000).Select(i => $"task-{i}").Where(host.Node.Owns).Take(count).ToArray();

    private Task<TestHost> StartNodeAsync(string nodeId, params string[] settings) =>
        StartNodeAsync(nodeId, _storage, settings);

    private async Task<TestHost> StartNodeAsync(string nodeId, IRotorStorage storage, params string[] settings)
    {
        var address = $"http://127.0.0.1:{TestHost.FreePort()}";
        var node = new ClusterNode(nodeId, address);
        return await TestHost.StartAsync(
            services =>
            {
                services.AddSingleton(storage);
                services.AddSingleton<IClusterStore>(_cluster);
                services.AddSingleton(new DistributedOptions
                {
                    Node = node,
                    LeaseDuration = TimeSpan.FromSeconds(2),
                    Interval = TimeSpan.FromMilliseconds(100)
                });
            },
            null,
            [
                $"--Kestrel:Endpoints:Internal:Url={address}",
                "--Rotor:Cluster:Mode=Distributed",
                "--Rotor:Cluster:AdvertisedAddress=unused",
                "--Rotor:Storage:Provider=AzureBlob",
                "--Rotor:Durability:Mode=Immediate",
                .. settings
            ]);
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The cluster did not reach the expected state.");
            await Task.Delay(20);
        }
    }
}
