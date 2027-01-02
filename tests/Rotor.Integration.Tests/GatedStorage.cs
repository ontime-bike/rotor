using Rotor.Core;
using Rotor.Core.Storage;

namespace Rotor.Integration.Tests;

/// <summary>Holds back partition opens, WAL appends or partition closes until released, or fails them.</summary>
internal sealed class GatedStorage(IRotorStorage inner) : IRotorStorage
{
    public TaskCompletionSource? OpenGate { get; set; }

    private int _opens;

    public int Opens => _opens;

    public int? UnopenablePartition { get; init; }

    public volatile bool FailNextAppend;

    public bool FailSnapshots { get; init; }

    private int _snapshotWrites;

    public int SnapshotWrites => _snapshotWrites;

    public TaskCompletionSource? AppendGate { get; set; }

    /// <summary>Completes when an append is first held back.</summary>
    public TaskCompletionSource AppendHeld { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TaskCompletionSource? CloseGate { get; set; }

    public ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) =>
        inner.InitializeAsync(partitionCount, cancellationToken);

    public ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken) =>
        inner.ListQueuesAsync(cancellationToken);

    public ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken) =>
        inner.CreateQueueAsync(queue, cancellationToken);

    public ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken) =>
        inner.DeleteQueueAsync(name, cancellationToken);

    public async ValueTask<IPartitionStorage> OpenPartitionAsync(
        int partitionId, long epoch, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _opens);
        if (partitionId == UnopenablePartition)
        {
            throw new IOException("The partition cannot be opened.");
        }

        if (OpenGate is { } gate)
        {
            await gate.Task.WaitAsync(cancellationToken);
        }

        return new Partition(this, await inner.OpenPartitionAsync(partitionId, epoch, cancellationToken));
    }

    private sealed class Partition(GatedStorage storage, IPartitionStorage inner) : IPartitionStorage
    {
        public ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            inner.ReadSnapshotAsync(cancellationToken);

        public IAsyncEnumerable<Stream> ReadWalAsync(CancellationToken cancellationToken) =>
            inner.ReadWalAsync(cancellationToken);

        public async ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken)
        {
            if (storage.FailNextAppend)
            {
                storage.FailNextAppend = false;
                throw new IOException("The append failed.");
            }

            if (storage.AppendGate is { } gate)
            {
                storage.AppendHeld.TrySetResult();
                await gate.Task;
            }

            await inner.AppendWalAsync(batch, cancellationToken);
        }

        public ValueTask WriteSnapshotAsync(
            Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref storage._snapshotWrites);
            return storage.FailSnapshots
                ? throw new IOException("The snapshot failed.")
                : inner.WriteSnapshotAsync(write, cancellationToken);
        }

        public async ValueTask DisposeAsync()
        {
            if (storage.CloseGate is { } gate)
            {
                await gate.Task;
            }

            await inner.DisposeAsync();
        }
    }
}
