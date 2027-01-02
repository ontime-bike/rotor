using Rotor.Core.Engine;
using Rotor.Storage.FileSystem;

namespace Rotor.Core.Tests;

public class DurabilityAndRecoveryTests
{
    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    [Fact]
    public async Task ImmediateDoesNotAcknowledgeOrDispatchBeforeTheFlush()
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path)) { Gate = new TaskCompletionSource() };
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(storage, dispatcher, TestNode.Clock(), TestNode.Options());

        var enqueue = node.EnqueueAsync("a", default, TestNode.Start);
        await Task.Delay(100);
        Assert.False(enqueue.IsCompleted);
        Assert.True(dispatcher.IsEmpty);

        storage.Gate.SetResult();
        Assert.True(await enqueue);
        Assert.Equal("a", (await dispatcher.NextAsync()).TaskId);
    }

    [Fact]
    public async Task CommitWindowAcknowledgesBeforeTheFlushAndFlushesWhenTheWindowCloses()
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path));
        var clock = TestNode.Clock();
        await using var node = await TestNode.StartAsync(
            storage, new RecordingDispatcher(), clock, TestNode.Options(DurabilityMode.CommitWindow, flushIntervalMs: 50));

        await node.EnqueueAsync("a", default, TestNode.Start + Hour);
        await node.EnqueueAsync("b", default, TestNode.Start + Hour);
        Assert.Equal(0, storage.Appends);

        await node.AdvanceAsync(clock, TimeSpan.FromMilliseconds(50));
        await node.GetStatsAsync();
        Assert.Equal(1, storage.Appends);
    }

    [Fact]
    public async Task CommitWindowFlushesWhenTheBatchIsFull()
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path));
        await using var node = await TestNode.StartAsync(
            storage, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options(DurabilityMode.CommitWindow, maxBatch: 2));

        await node.EnqueueAsync("a", default, TestNode.Start + Hour);
        await node.EnqueueAsync("b", default, TestNode.Start + Hour);
        await node.GetStatsAsync();

        Assert.Equal(1, storage.Appends);
    }

    [Theory]
    [InlineData(DurabilityMode.Immediate, 50_000)]
    [InlineData(DurabilityMode.Immediate, 50_000, false)]
    [InlineData(DurabilityMode.CommitWindow, 50_000, false)]
    [InlineData(DurabilityMode.Immediate, 1)]
    [InlineData(DurabilityMode.Immediate, 3)]
    [InlineData(DurabilityMode.CommitWindow, 50_000)]
    [InlineData(DurabilityMode.CommitWindow, 3)]
    public async Task StateSurvivesRestart(DurabilityMode mode, int snapshotOps, bool snapshotOnClose = true)
    {
        using var directory = new TempDirectory();
        var clock = TestNode.Clock();
        var options = TestNode.Options(mode, snapshotOps);
        var dispatcher = new RecordingDispatcher();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path)) { FailSnapshots = !snapshotOnClose };
        await using (var node = await TestNode.StartAsync(storage, dispatcher, clock, options))
        {
            await node.EnqueueAsync("rescheduled", new byte[] { 1 }, TestNode.Start);
            await dispatcher.NextAsync();
            await node.RescheduleAsync("rescheduled", 1, TestNode.Start + Hour);
            await node.EnqueueAsync("in-flight", new byte[] { 2 }, TestNode.Start);
            await dispatcher.NextAsync();
            await node.EnqueueAsync("deleted", default, TestNode.Start + Hour);
            await node.DeleteAsync("deleted", 1);
        }

        var recovered = new RecordingDispatcher();
        await using var restarted = await TestNode.StartAsync(directory.Path, recovered, clock, options);

        Assert.Equal(new PartitionStats(Scheduled: 1, InFlight: 1), await restarted.GetStatsAsync());
        var task = await restarted.GetAsync("rescheduled");
        Assert.Equal((2L, 1), (task!.Version, task.Payload.Span[0]));
        Assert.True(recovered.IsEmpty);

        await restarted.AdvanceAsync(clock, TimeSpan.FromSeconds(30));
        var redelivered = await recovered.NextAsync();
        Assert.Equal(("in-flight", 2L, (byte)2), (redelivered.TaskId, redelivered.Version, redelivered.Payload.Span[0]));
    }

    [Theory]
    [InlineData(DurabilityMode.Immediate, true)]
    [InlineData(DurabilityMode.CommitWindow, false)]
    public async Task CrashKeepsOnlyWhatWasFlushed(DurabilityMode mode, bool lastWriteSurvives)
    {
        using var directory = new TempDirectory();
        var clock = TestNode.Clock();
        var options = TestNode.Options(mode, maxBatch: 2);
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path));
        var node = await TestNode.StartAsync(storage, new RecordingDispatcher(), clock, options);
        await node.EnqueueAsync("a", default, TestNode.Start + Hour);
        await node.EnqueueAsync("b", default, TestNode.Start + Hour);
        await node.GetStatsAsync();
        await node.EnqueueAsync("last", default, TestNode.Start + Hour);
        storage.Crashed = true;
        if (mode == DurabilityMode.CommitWindow)
        {
            await Assert.ThrowsAsync<PartitionFaultedException>(async () => await node.DisposeAsync());
        }
        else
        {
            await node.DisposeAsync();
        }

        await using var restarted = await TestNode.StartAsync(directory.Path, new RecordingDispatcher(), clock, options);

        Assert.NotNull(await restarted.GetAsync("a"));
        Assert.NotNull(await restarted.GetAsync("b"));
        Assert.Equal(lastWriteSurvives, await restarted.GetAsync("last") is not null);
    }

    [Fact]
    public async Task FailedFlushFaultsThePartitionAndSendsNothing()
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path)) { Crashed = true };
        var dispatcher = new RecordingDispatcher();
        var node = await TestNode.StartAsync(storage, dispatcher, TestNode.Clock(), TestNode.Options());

        await Assert.ThrowsAsync<PartitionFaultedException>(() => node.EnqueueAsync("a", default, TestNode.Start));
        await Assert.ThrowsAsync<PartitionFaultedException>(() => node.GetAsync("a"));
        await Assert.ThrowsAsync<PartitionFaultedException>(async () => await node.DisposeAsync());
        Assert.True(dispatcher.IsEmpty);
        Assert.Equal(0, storage.Snapshots);
    }

    [Fact]
    public async Task APausedNodeDispatchesNothingButStillTakesResults()
    {
        using var directory = new TempDirectory();
        var dispatcher = new RecordingDispatcher();
        var clock = TestNode.Clock();
        await using var node = await TestNode.StartAsync(directory.Path, dispatcher, clock, TestNode.Options());
        await node.EnqueueAsync("a", default, TestNode.Start);
        var task = await dispatcher.NextAsync();

        node.PauseDispatch();
        await node.EnqueueAsync("b", default, TestNode.Start);
        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(1));

        Assert.True(dispatcher.IsEmpty);
        Assert.Equal(1, await node.CountInFlightAsync());
        Assert.Equal(RescheduleResult.Accepted, await node.RescheduleAsync("a", task.Version, TestNode.Start + Hour));
        Assert.Equal(0, await node.CountInFlightAsync());
    }

    [Theory]
    [InlineData(DurabilityMode.Immediate)]
    [InlineData(DurabilityMode.CommitWindow)]
    public async Task ClosingLeavesASnapshotAndNoWalToReplay(DurabilityMode mode)
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path));
        var options = TestNode.Options(mode);
        var clock = TestNode.Clock();
        await using (var node = await TestNode.StartAsync(storage, new RecordingDispatcher(), clock, options))
        {
            await node.EnqueueAsync("a", default, TestNode.Start + Hour);
        }

        Assert.Equal(1, storage.Snapshots);
        Assert.Empty(Directory.EnumerateFiles(directory.Path, "wal-*.log", SearchOption.AllDirectories));

        await using (var node = await TestNode.StartAsync(storage, new RecordingDispatcher(), clock, options))
        {
            Assert.NotNull(await node.GetAsync("a"));
        }

        // Nothing changed since, so there is nothing to write.
        Assert.Equal(1, storage.Snapshots);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task ASnapshotThatFailsOrHangsDoesNotStopTheClose(bool fails, bool hangs)
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path))
        {
            FailSnapshots = fails,
            HangSnapshots = hangs
        };
        var node = await TestNode.StartAsync(storage, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());
        await node.EnqueueAsync("a", default, TestNode.Start + Hour);
        node.LimitSnapshotsOnClose(TimeSpan.FromMilliseconds(200));

        await node.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        await using var restarted = await TestNode.StartAsync(
            directory.Path, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());
        Assert.NotNull(await restarted.GetAsync("a"));
    }

    [Fact]
    public async Task TornTailIsIgnoredAndLaterWritesAreRecovered()
    {
        using var directory = new TempDirectory();
        var clock = TestNode.Clock();
        var options = TestNode.Options();
        // Without the snapshot on close, as after a crash.
        var crashing = new FaultyStorage(new FileSystemStorage(directory.Path)) { FailSnapshots = true };
        await using (var node = await TestNode.StartAsync(crashing, new RecordingDispatcher(), clock, options))
        {
            await node.EnqueueAsync("a", default, TestNode.Start + Hour);
        }

        var segment = Assert.Single(Directory.GetFiles(directory.Path, "wal-*.log", SearchOption.AllDirectories));
        await using (var stream = new FileStream(segment, FileMode.Append))
        {
            stream.Write([200, 0, 0, 0, 1, 2, 3]);
        }

        await using (var node = await TestNode.StartAsync(crashing, new RecordingDispatcher(), clock, options))
        {
            await node.EnqueueAsync("b", default, TestNode.Start + Hour);
        }

        await using var restarted = await TestNode.StartAsync(directory.Path, new RecordingDispatcher(), clock, options);
        Assert.Equal(2, (await restarted.GetStatsAsync()).Scheduled);
    }

    [Fact]
    public async Task SnapshotTruncatesTheWal()
    {
        using var directory = new TempDirectory();
        await using var node = await TestNode.StartAsync(
            directory.Path, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options(snapshotOps: 2));

        await node.EnqueueAsync("a", default, TestNode.Start + Hour);
        await node.EnqueueAsync("b", default, TestNode.Start + Hour);
        await node.GetStatsAsync();

        Assert.Single(Directory.GetFiles(directory.Path, "snapshot.bin", SearchOption.AllDirectories));
        Assert.Empty(Directory.GetFiles(directory.Path, "wal-*.log", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task RefusesASecondOwnerAndADifferentPartitionCount()
    {
        using var directory = new TempDirectory();
        var node = await TestNode.StartAsync(
            directory.Path, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options(partitions: 2));

        await Assert.ThrowsAsync<IOException>(() => TestNode.StartAsync(
            directory.Path, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options(partitions: 2)));
        await node.DisposeAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => TestNode.StartAsync(
            directory.Path, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options(partitions: 3)));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(50_000)]
    public async Task ReusedTaskIdStaysAboveDeletedVersionsAfterRestart(int snapshotOps)
    {
        using var directory = new TempDirectory();
        var clock = TestNode.Clock();
        var options = TestNode.Options(snapshotOps: snapshotOps);
        await using (var node = await TestNode.StartAsync(directory.Path, new RecordingDispatcher(), clock, options))
        {
            await node.EnqueueAsync("a", default, TestNode.Start + Hour);
            await node.DeleteAsync("a", 1);
        }

        await using var restarted = await TestNode.StartAsync(directory.Path, new RecordingDispatcher(), clock, options);
        await restarted.EnqueueAsync("a", default, TestNode.Start + Hour);

        Assert.Equal(2, (await restarted.GetAsync("a"))!.Version);
    }

    [Fact]
    public async Task ConcurrentFirstStartsAgreeOnOnePartitionCount()
    {
        for (var attempt = 0; attempt < 20; attempt++)
        {
            using var directory = new TempDirectory();
            using var barrier = new Barrier(4);

            var succeeded = await Task.WhenAll(Enumerable.Range(1, 4).Select(count => Task.Factory.StartNew(
                () =>
                {
                    barrier.SignalAndWait();
                    try
                    {
                        new FileSystemStorage(directory.Path)
                            .InitializeAsync(count, CancellationToken.None).AsTask().GetAwaiter().GetResult();
                        return true;
                    }
                    catch (InvalidOperationException)
                    {
                        return false;
                    }
                },
                TaskCreationOptions.LongRunning)));

            Assert.Single(succeeded, true);
        }
    }

    [Fact]
    public async Task ClockRollbackDoesNotExtendTheCommitWindow()
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path));
        var clock = new RollbackClock();
        await using var node = await TestNode.StartAsync(
            storage, new RecordingDispatcher(), clock, TestNode.Options(DurabilityMode.CommitWindow, flushIntervalMs: 50));
        await node.EnqueueAsync("a", default, TestNode.Start + Hour);

        clock.Rollback = Hour;
        await node.AdvanceAsync(clock, TimeSpan.FromMilliseconds(50));
        await node.GetStatsAsync();

        Assert.Equal(1, storage.Appends);
    }

    [Fact]
    public async Task DispatcherFailingDuringShutdownStillReleasesStorage()
    {
        using var directory = new TempDirectory();
        var dispatcher = new FailsOnCancelDispatcher();
        var node = await TestNode.StartAsync(
            new FileSystemStorage(directory.Path), dispatcher, TestNode.Clock(), TestNode.Options());
        await node.EnqueueAsync("a", default, TestNode.Start);
        await dispatcher.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await node.DisposeAsync();

        await using var restarted = await TestNode.StartAsync(
            directory.Path, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());
    }
}
