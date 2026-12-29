using Rotor.Storage.Memory;

namespace Rotor.Core.Tests;

public class LifecycleTests
{
    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);

    [Theory]
    [InlineData(DurabilityMode.None)]
    [InlineData(DurabilityMode.Immediate)]
    [InlineData(DurabilityMode.CommitWindow)]
    public async Task DispatchesWhenDueAndAppliesRescheduleOnce(DurabilityMode mode)
    {
        using var directory = new TempDirectory();
        var clock = TestNode.Clock();
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(directory.Path, dispatcher, clock, TestNode.Options(mode));

        Assert.True(await node.EnqueueAsync("a", new byte[] { 1 }, TestNode.Start + Second));
        Assert.False(await node.EnqueueAsync("a", new byte[] { 2 }, TestNode.Start));
        await node.AdvanceAsync(clock, Second - TimeSpan.FromMilliseconds(1));
        Assert.Equal(TaskState.Scheduled, (await node.GetAsync("a"))!.State);
        Assert.True(dispatcher.IsEmpty);

        await node.AdvanceAsync(clock, TimeSpan.FromMilliseconds(1));
        var first = await dispatcher.NextAsync();
        Assert.Equal((1L, (byte)1), (first.Version, first.Payload.Span[0]));

        var later = clock.GetUtcNow() + Second;
        Assert.Equal(RescheduleResult.Accepted, await node.RescheduleAsync("a", 1, later, new byte[] { 3 }));
        Assert.Equal(RescheduleResult.VersionMismatch, await node.RescheduleAsync("a", 1, later));
        Assert.Equal(RescheduleResult.NotInFlight, await node.RescheduleAsync("a", 2, later));
        Assert.Equal(RescheduleResult.NotFound, await node.RescheduleAsync("missing", 1, later));

        await node.AdvanceAsync(clock, Second);
        var second = await dispatcher.NextAsync();
        Assert.Equal((2L, (byte)3), (second.Version, second.Payload.Span[0]));
    }

    [Fact]
    public async Task PastRescheduleIsDispatchedImmediatelyAndOldestFirst()
    {
        var clock = TestNode.Clock();
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), dispatcher, clock, TestNode.Options(maxInFlight: 1));

        await node.EnqueueAsync("first", default, TestNode.Start);
        Assert.Equal("first", (await dispatcher.NextAsync()).TaskId);
        await node.EnqueueAsync("waiting", default, TestNode.Start);

        var past = TestNode.Start - TimeSpan.FromDays(1);
        await node.RescheduleAsync("first", 1, past);

        var again = await dispatcher.NextAsync();
        Assert.Equal(("first", past.ToUnixTimeMilliseconds()), (again.TaskId, again.ScheduleAtUnixMs));
        Assert.True(dispatcher.IsEmpty);
        Assert.Equal(new PartitionStats(Scheduled: 1, InFlight: 1), await node.GetStatsAsync());
    }

    [Fact]
    public async Task ExpiredLeaseRedeliversWithNewVersion()
    {
        var clock = TestNode.Clock();
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(new MemoryStorage(), dispatcher, clock, TestNode.Options());

        await node.EnqueueAsync("a", default, TestNode.Start);
        Assert.Equal(1, (await dispatcher.NextAsync()).Version);

        await node.AdvanceAsync(clock, TimeSpan.FromMilliseconds(29_999));
        Assert.True(dispatcher.IsEmpty);

        await node.AdvanceAsync(clock, TimeSpan.FromMilliseconds(1));
        Assert.Equal(2, (await dispatcher.NextAsync()).Version);
        Assert.Equal(RescheduleResult.VersionMismatch, await node.RescheduleAsync("a", 1, clock.GetUtcNow()));
        Assert.Equal(RescheduleResult.Accepted, await node.RescheduleAsync("a", 2, clock.GetUtcNow() + Second));
    }

    [Fact]
    public async Task LeaseOfADeletedTaskDoesNotExpireItsReplacementEarly()
    {
        var clock = TestNode.Clock();
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(new MemoryStorage(), dispatcher, clock, TestNode.Options());
        await node.EnqueueAsync("a", default, TestNode.Start);
        await dispatcher.NextAsync();
        await node.DeleteAsync("a", 1);

        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(20));
        await node.EnqueueAsync("a", default, clock.GetUtcNow());
        await dispatcher.NextAsync();
        Assert.Equal(RescheduleResult.VersionMismatch, await node.RescheduleAsync("a", 1, clock.GetUtcNow()));
        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(10));

        Assert.Equal((TaskState.InFlight, 2L), ((await node.GetAsync("a"))!.State, (await node.GetAsync("a"))!.Version));
    }

    [Fact]
    public async Task DeleteRemovesScheduledTaskOnlyAtExpectedVersion()
    {
        var clock = TestNode.Clock();
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(new MemoryStorage(), dispatcher, clock, TestNode.Options());
        await node.EnqueueAsync("a", default, TestNode.Start + Second);

        Assert.False(await node.DeleteAsync("a", 2));
        Assert.True(await node.DeleteAsync("a", 1));
        await node.AdvanceAsync(clock, Second);

        Assert.Null(await node.GetAsync("a"));
        Assert.True(dispatcher.IsEmpty);
    }

    [Fact]
    public async Task ManyTasksAcrossPartitionsAreAllDispatched()
    {
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), dispatcher, TimeProvider.System, TestNode.Options(partitions: 8, maxBatch: 16));

        await Task.WhenAll(Enumerable.Range(0, 2000)
            .Select(i => node.EnqueueAsync($"task-{i}", default, DateTimeOffset.UtcNow)));

        var received = new HashSet<string>();
        for (var i = 0; i < 2000; i++)
        {
            Assert.True(received.Add((await dispatcher.NextAsync()).TaskId));
        }
    }

    [Fact]
    public async Task ExpiredDeliveriesStillQueuedAreNotSent()
    {
        var clock = TestNode.Clock();
        var dispatcher = new BlockingDispatcher();
        await using var node = await TestNode.StartAsync(new MemoryStorage(), dispatcher, clock, TestNode.Options(maxBatch: 1));
        await node.EnqueueAsync("a", default, TestNode.Start);
        await dispatcher.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await node.EnqueueAsync("b", default, TestNode.Start);

        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(30));
        await node.GetStatsAsync();
        await node.GetStatsAsync();
        dispatcher.Release.SetResult();

        await dispatcher.Inner.NextAsync();
        var retries = new[] { await dispatcher.Inner.NextAsync(), await dispatcher.Inner.NextAsync() };
        Assert.All(retries, d => Assert.Equal(2, d.Version));
    }

    [Fact]
    public async Task QueuedBatchIsOrderedOldestFirst()
    {
        var clock = TestNode.Clock();
        var dispatcher = new BlockingDispatcher();
        await using var node = await TestNode.StartAsync(new MemoryStorage(), dispatcher, clock, TestNode.Options());
        await node.EnqueueAsync("blocker", default, TestNode.Start);
        await dispatcher.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await node.EnqueueAsync("newer", default, TestNode.Start);
        await node.EnqueueAsync("older", default, TestNode.Start - TimeSpan.FromDays(1));

        dispatcher.Release.SetResult();

        await dispatcher.Inner.NextAsync();
        Assert.Equal("older", (await dispatcher.Inner.NextAsync()).TaskId);
        Assert.Equal("newer", (await dispatcher.Inner.NextAsync()).TaskId);
    }
}
