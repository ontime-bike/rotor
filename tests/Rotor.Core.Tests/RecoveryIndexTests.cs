using Rotor.Storage.FileSystem;

namespace Rotor.Core.Tests;

public sealed class RecoveryIndexTests
{
    [Fact]
    public async Task ReplayingOverwrittenTasksLeavesOnlyTheirLastStateToDispatch()
    {
        using var directory = new TempDirectory();
        // Without a snapshot, the next node replays every record.
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path)) { FailSnapshots = true };
        var now = TestNode.Start.AddSeconds(-1);
        var dispatcher = new RecordingDispatcher();
        await using (var first = await TestNode.StartAsync(storage, dispatcher, TestNode.Clock(), TestNode.Options()))
        {
            foreach (var id in new[] { "again", "later", "held", "deleted" })
            {
                await first.EnqueueAsync(id, new byte[] { 1 }, now);
            }

            var versions = new Dictionary<string, long>();
            while (versions.Count < 4)
            {
                var dispatch = await dispatcher.NextAsync();
                versions[dispatch.TaskId] = dispatch.Version;
            }

            await first.RescheduleAsync("again", versions["again"], now);
            var second = await dispatcher.NextAsync();
            await first.RescheduleAsync("again", second.Version, TestNode.Start.AddMinutes(20));
            await first.RescheduleAsync("later", versions["later"], TestNode.Start.AddMinutes(10));
            await first.DeleteAsync("deleted", versions["deleted"]);
        }

        var clock = TestNode.Clock();
        var redispatched = new RecordingDispatcher();
        // No periodic snapshot, which would fail, while the clock moves.
        await using var node = await TestNode.StartAsync(
            storage, redispatched, clock, TestNode.Options(snapshotSeconds: 3600));

        var stats = await node.GetStatsAsync();
        Assert.Equal((2, 1), (stats.Scheduled, stats.InFlight));

        // The lease of the held task has expired by then; the times it and the others had before are long past.
        await node.AdvanceAsync(clock, TimeSpan.FromMinutes(1));
        Assert.Equal("held", (await redispatched.NextAsync()).TaskId);
        Assert.True(redispatched.IsEmpty);

        await node.AdvanceAsync(clock, TimeSpan.FromMinutes(9));
        var next = new[] { (await redispatched.NextAsync()).TaskId, (await redispatched.NextAsync()).TaskId };
        Assert.Equal(["held", "later"], next.Order());
        Assert.True(redispatched.IsEmpty);

        // Those two leases have expired again.
        await node.AdvanceAsync(clock, TimeSpan.FromMinutes(10));
        var last = new List<string>();
        for (var i = 0; i < 3; i++)
        {
            last.Add((await redispatched.NextAsync()).TaskId);
        }

        Assert.Equal(["again", "held", "later"], last.Order());
        Assert.True(redispatched.IsEmpty);
    }
}
