using Rotor.Core;
using Rotor.Core.Storage;

namespace Rotor.Integration.Tests;

/// <summary>Holds back WAL appends or partition closes until released.</summary>
internal sealed class GatedStorage(IRotorStorage inner) : IRotorStorage
{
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
        int partitionId, long epoch, CancellationToken cancellationToken) =>
        new Partition(this, await inner.OpenPartitionAsync(partitionId, epoch, cancellationToken));

    private sealed class Partition(GatedStorage storage, IPartitionStorage inner) : IPartitionStorage
    {
        public ValueTask<ReadOnlyMemory<byte>?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            inner.ReadSnapshotAsync(cancellationToken);

        public IAsyncEnumerable<ReadOnlyMemory<byte>> ReadWalAsync(CancellationToken cancellationToken) =>
            inner.ReadWalAsync(cancellationToken);

        public async ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken)
        {
            if (storage.AppendGate is { } gate)
            {
                storage.AppendHeld.TrySetResult();
                await gate.Task;
            }

            await inner.AppendWalAsync(batch, cancellationToken);
        }

        public ValueTask WriteSnapshotAsync(ReadOnlyMemory<byte> snapshot, CancellationToken cancellationToken) =>
            inner.WriteSnapshotAsync(snapshot, cancellationToken);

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
