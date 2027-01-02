using System.Threading.Channels;
using Microsoft.Extensions.Time.Testing;
using Rotor.Cluster.SingleNode;
using Rotor.Core.Dispatch;
using Rotor.Core.Storage;
using Rotor.Storage.FileSystem;

namespace Rotor.Core.Tests;

internal sealed class RecordingDispatcher : ITaskDispatcher
{
    private readonly Channel<TaskDispatch> _received = Channel.CreateUnbounded<TaskDispatch>();

    public ValueTask DispatchAsync(
        string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        foreach (var dispatch in batch)
        {
            _received.Writer.TryWrite(dispatch);
        }

        return ValueTask.CompletedTask;
    }

    public async Task<TaskDispatch> NextAsync() =>
        await _received.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

    public bool IsEmpty => !_received.Reader.TryPeek(out _);
}

internal sealed class BlockingDispatcher : ITaskDispatcher
{
    public RecordingDispatcher Inner { get; } = new();

    public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async ValueTask DispatchAsync(
        string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        Entered.TrySetResult();
        await Release.Task.WaitAsync(cancellationToken);
        await Inner.DispatchAsync(queue, batch, cancellationToken);
    }
}

/// <summary>Steps the wall clock back without affecting timestamps or timers.</summary>
internal sealed class RollbackClock() : FakeTimeProvider(TestNode.Start)
{
    public TimeSpan Rollback { get; set; }

    public override DateTimeOffset GetUtcNow() => base.GetUtcNow() - Rollback;

    public override long GetTimestamp() => base.GetUtcNow().UtcTicks;
}

internal sealed class FailsOnCancelDispatcher : ITaskDispatcher
{
    public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public async ValueTask DispatchAsync(
        string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        Entered.TrySetResult();
        try
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw new IOException("Connection aborted.");
        }
    }
}

internal sealed class TempDirectory : IDisposable
{
    public string Path { get; } = Directory.CreateTempSubdirectory("rotor-tests-").FullName;

    public void Dispose() => Directory.Delete(Path, recursive: true);
}

/// <summary>Records appends, can hold them back, and can "crash" so that nothing more reaches the inner storage.</summary>
internal sealed class FaultyStorage(IRotorStorage inner) : IRotorStorage
{
    private int _appends;

    public volatile bool Crashed;

    public int Appends => _appends;

    public TaskCompletionSource? Gate { get; set; }

    private int _snapshots;

    public int Snapshots => _snapshots;

    public bool FailSnapshots { get; init; }

    public bool HangSnapshots { get; init; }

    public ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) =>
        inner.InitializeAsync(partitionCount, cancellationToken);

    private int _listings;

    public int Listings => _listings;

    public TaskCompletionSource? ListGate { get; set; }

    public async ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _listings);
        if (ListGate is { } gate)
        {
            await gate.Task;
        }

        return await inner.ListQueuesAsync(cancellationToken);
    }

    public ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken) =>
        inner.CreateQueueAsync(queue, cancellationToken);

    public ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken) =>
        inner.DeleteQueueAsync(name, cancellationToken);

    public async ValueTask<IPartitionStorage> OpenPartitionAsync(int partitionId, long epoch, CancellationToken cancellationToken) =>
        new Partition(this, await inner.OpenPartitionAsync(partitionId, epoch, cancellationToken));

    private sealed class Partition(FaultyStorage owner, IPartitionStorage inner) : IPartitionStorage
    {
        public ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            inner.ReadSnapshotAsync(cancellationToken);

        public IAsyncEnumerable<Stream> ReadWalAsync(CancellationToken cancellationToken) =>
            inner.ReadWalAsync(cancellationToken);

        public async ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken)
        {
            if (owner.Gate is { } gate)
            {
                await gate.Task;
            }

            ThrowIfCrashed();
            await inner.AppendWalAsync(batch, cancellationToken);
            Interlocked.Increment(ref owner._appends);
        }

        public async ValueTask WriteSnapshotAsync(
            Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
        {
            ThrowIfCrashed();
            if (owner.FailSnapshots)
            {
                throw new IOException("The snapshot failed.");
            }

            if (owner.HangSnapshots)
            {
                await new TaskCompletionSource().Task;
            }

            await inner.WriteSnapshotAsync(write, cancellationToken);
            Interlocked.Increment(ref owner._snapshots);
        }

        public ValueTask DisposeAsync() => inner.DisposeAsync();

        private void ThrowIfCrashed()
        {
            if (owner.Crashed)
            {
                throw new IOException("Simulated crash.");
            }
        }
    }
}

internal static class TestNode
{
    public static readonly DateTimeOffset Start = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);

    public static FakeTimeProvider Clock() => new(Start);

    public static RotorOptions Options(
        DurabilityMode mode = DurabilityMode.Immediate,
        int snapshotOps = 50_000,
        int partitions = 1,
        int maxInFlight = 10_000,
        int flushIntervalMs = 20,
        int maxBatch = 500,
        int snapshotSeconds = 60) => new()
        {
            PartitionCount = partitions,
            MaxInFlightPerPartition = maxInFlight,
            SnapshotIntervalOps = snapshotOps,
            SnapshotIntervalSeconds = snapshotSeconds,
            DefaultLeaseDurationMs = 30_000,
            Durability = new DurabilityOptions { Mode = mode, FlushIntervalMs = flushIntervalMs, MaxBatchSize = maxBatch }
        };

    public static Task<RotorNode> StartAsync(
        string directory, RecordingDispatcher dispatcher, TimeProvider clock, RotorOptions options) =>
        StartAsync(new FileSystemStorage(directory), dispatcher, clock, options);

    /// <summary>Starts a node that has the queue the tests use.</summary>
    public static async Task<RotorNode> StartAsync(
        IRotorStorage storage, ITaskDispatcher dispatcher, TimeProvider clock, RotorOptions options)
    {
        var node = await RotorNode.StartAsync(options, storage, new SingleNodeCoordinator(), dispatcher, clock);
        await node.CreateQueueAsync(QueueDefaults.Queue);
        return node;
    }

    /// <summary>Advances the clock and makes every partition loop run at the new time.</summary>
    public static async Task AdvanceAsync(this RotorNode node, FakeTimeProvider clock, TimeSpan by)
    {
        clock.Advance(by);
        await node.GetStatsAsync();
    }
}
