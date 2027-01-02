using Rotor.Storage.FileSystem;

namespace Rotor.Core.Tests;

public sealed class SnapshotStaggerTests
{
    [Fact]
    public async Task PartitionsOpenedTogetherSnapshotAtDifferentTimes()
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path));
        var clock = TestNode.Clock();
        var options = TestNode.Options(partitions: 4, snapshotSeconds: 100);
        await using var node = await TestNode.StartAsync(storage, new RecordingDispatcher(), clock, options);
        for (var i = 0; i < 40; i++)
        {
            await node.EnqueueAsync($"task-{i}", default, TestNode.Start.AddHours(1));
        }

        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(49));
        await Task.Delay(200);
        Assert.Equal(0, storage.Snapshots);

        // Due after 100, 69, 88 and 57 seconds.
        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(26));
        await EventuallyAsync(() => storage.Snapshots == 2);

        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(26));
        await EventuallyAsync(() => storage.Snapshots == 4);
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition())
        {
            await Task.Delay(10, timeout.Token);
        }
    }
}
