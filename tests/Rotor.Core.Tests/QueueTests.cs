using Rotor.Cluster.SingleNode;
using Rotor.Core.Dispatch;
using Rotor.Core.Engine;
using Rotor.Storage.FileSystem;
using Rotor.Storage.Memory;

namespace Rotor.Core.Tests;

public sealed class QueueTests
{
    private static readonly byte[] Payload = [1];

    private static Task<bool> AddAsync(RotorNode node, string queue, string taskId) =>
        node.EnqueueAsync(queue, taskId, Payload, TestNode.Start.AddHours(1));

    [Fact]
    public async Task QueuesAreCreatedListedAndDeleted()
    {
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());

        Assert.True(await node.CreateQueueAsync("orders.v2_a-1"));
        Assert.False(await node.CreateQueueAsync("orders.v2_a-1"));
        Assert.Equal(["orders.v2_a-1", "q"], await node.ListQueuesAsync());
        Assert.True(await node.DeleteQueueAsync("orders.v2_a-1"));
        Assert.False(await node.DeleteQueueAsync("orders.v2_a-1"));
        Assert.False(await node.DeleteQueueAsync("../nope"));
        Assert.Equal(["q"], await node.ListQueuesAsync());
    }

    [Theory]
    [InlineData("")]
    [InlineData("a/b")]
    [InlineData("a b")]
    [InlineData("é")]
    public async Task InvalidNamesAreRejected(string name)
    {
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());

        await Assert.ThrowsAsync<ArgumentException>(() => node.CreateQueueAsync(name));
        await Assert.ThrowsAsync<ArgumentException>(
            () => node.CreateQueueAsync(new string('a', QueueId.MaxNameLength + 1)));
    }

    [Fact]
    public async Task UnknownQueuesAreRejected()
    {
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());

        await Assert.ThrowsAsync<QueueNotFoundException>(() => AddAsync(node, "nope", "a"));
        await Assert.ThrowsAsync<QueueNotFoundException>(() => node.DeleteAsync("nope", "a", 1));
        await Assert.ThrowsAsync<QueueNotFoundException>(() => node.GetAsync("nope", "a"));
        await Assert.ThrowsAsync<QueueNotFoundException>(
            () => node.RescheduleAsync("nope", "a", 1, TestNode.Start));
        await Assert.ThrowsAsync<QueueNotFoundException>(() => node.RenewLeaseAsync("nope", "a", 1));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConcurrentLookupsOfAnUncachedQueueListTheStorageOnce(bool exists)
    {
        var storage = new FaultyStorage(new MemoryStorage());
        var catalog = new QueueCatalog(storage, TestNode.Clock());
        if (exists)
        {
            await storage.CreateQueueAsync(new QueueId("new", 1), default);
        }

        storage.ListGate = new TaskCompletionSource();
        var lookups = Enumerable.Range(0, 20).Select(_ => catalog.ResolveAsync("new").AsTask()).ToArray();
        storage.ListGate.SetResult();
        var found = Task.WhenAll(lookups);

        if (exists)
        {
            Assert.All(await found, id => Assert.Equal(new QueueId("new", 1), id));
        }
        else
        {
            await Assert.ThrowsAsync<QueueNotFoundException>(() => found);
        }

        // The listing the first one started, and one more for those that arrived during it.
        Assert.InRange(storage.Listings, 1, 2);
    }

    [Fact]
    public async Task TaskIdsAreScopedToTheirQueue()
    {
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), new RecordingDispatcher(), TestNode.Clock(), TestNode.Options(partitions: 8));
        await node.CreateQueueAsync("other");

        Assert.True(await AddAsync(node, "q", "a"));
        Assert.True(await AddAsync(node, "other", "a"));
        Assert.False(await AddAsync(node, "other", "a"));
        Assert.True(await node.DeleteAsync("other", "a", 1));

        Assert.NotNull(await node.GetAsync("q", "a"));
        Assert.Null(await node.GetAsync("other", "a"));
        Assert.Contains(
            Enumerable.Range(0, 20), i => node.PartitionFor("q", $"{i}") != node.PartitionFor("other", $"{i}"));
    }

    [Fact]
    public async Task QueuesAndTheirTasksSurviveARestartAndDeletedOnesStayGone()
    {
        using var directory = new TempDirectory();
        var clock = TestNode.Clock();
        await using (var node = await TestNode.StartAsync(
            directory.Path, new RecordingDispatcher(), clock, TestNode.Options(snapshotOps: 3)))
        {
            await node.CreateQueueAsync("kept");
            await node.CreateQueueAsync("dropped");
            await node.CreateQueueAsync("recreated");
            foreach (var queue in new[] { "kept", "dropped", "recreated" })
            {
                await AddAsync(node, queue, "a");
            }

            await node.DeleteQueueAsync("dropped");
            await node.DeleteQueueAsync("recreated");
            clock.Advance(TimeSpan.FromSeconds(1));
            await node.CreateQueueAsync("recreated");
        }

        await using var restarted = await RotorNode.StartAsync(
            TestNode.Options(), new FileSystemStorage(directory.Path), new SingleNodeCoordinator(),
            new RecordingDispatcher(), clock);

        Assert.Equal(["kept", "q", "recreated"], await restarted.ListQueuesAsync());
        Assert.NotNull(await restarted.GetAsync("kept", "a"));
        Assert.Null(await restarted.GetAsync("recreated", "a"));
        Assert.True(SpinWait.SpinUntil(
            () => restarted.GetStatsAsync().GetAwaiter().GetResult().Scheduled == 1, TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task ATaskIdReusedBeforeThePurgeDoesNotRepeatTheDeletedTasksVersion()
    {
        var storage = new FaultyStorage(new MemoryStorage());
        var clock = TestNode.Clock();
        await using var node = await TestNode.StartAsync(
            storage, new RecordingDispatcher(), clock, TestNode.Options());
        await AddAsync(node, "q", "a");

        // Holds the partition loop in a flush, so that the next enqueue is queued before it sees the deletion.
        storage.Gate = new TaskCompletionSource();
        var blocker = AddAsync(node, "q", "blocker");
        await Task.Delay(200);
        await node.DeleteQueueAsync("q");
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await node.CreateQueueAsync("q");
        var reused = AddAsync(node, "q", "a");
        await Task.Delay(200);
        storage.Gate.SetResult();

        await blocker;
        Assert.True(await reused);
        Assert.Equal(2, (await node.GetAsync("q", "a"))!.Version);
    }

    [Fact]
    public async Task AQueueWithoutRoomDoesNotHoldBackTheOthers()
    {
        var clock = TestNode.Clock();
        var dispatcher = new BlockedQueueDispatcher("full");
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), dispatcher, clock, TestNode.Options());
        await node.CreateQueueAsync("full");

        await node.EnqueueAsync("full", "older", Payload, TestNode.Start.AddMinutes(-1));
        await node.EnqueueAsync("q", "newer", Payload, TestNode.Start);

        Assert.Equal("newer", (await dispatcher.Inner.NextAsync()).TaskId);
        Assert.Equal(TaskState.Scheduled, (await node.GetAsync("full", "older"))!.State);
    }

    [Fact]
    public async Task TheInFlightLimitAppliesToEachQueue()
    {
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), dispatcher, TestNode.Clock(), TestNode.Options(maxInFlight: 1));
        await node.CreateQueueAsync("other");

        foreach (var queue in new[] { "q", "other" })
        {
            await node.EnqueueAsync(queue, "1", Payload, TestNode.Start);
            await node.EnqueueAsync(queue, "2", Payload, TestNode.Start);
        }

        await dispatcher.NextAsync();
        await dispatcher.NextAsync();
        Assert.Equal(new PartitionStats(2, 2), await node.GetStatsAsync());
    }

    private sealed class BlockedQueueDispatcher(string blocked) : ITaskDispatcher
    {
        public RecordingDispatcher Inner { get; } = new();

        public async ValueTask<int> ReserveAsync(string queue, int max, CancellationToken cancellationToken)
        {
            if (queue == blocked)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            return max;
        }

        public void Unreserve(string queue, int count)
        {
        }

        public ValueTask DispatchAsync(
            string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken) =>
            Inner.DispatchAsync(queue, batch, cancellationToken);
    }
}
