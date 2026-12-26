using Rotor.Core.Storage;

namespace Rotor.Storage.Memory;

/// <summary>Keeps nothing: tasks live only in the engine and are lost on restart.</summary>
public sealed class MemoryStorage : IRotorStorage
{
    public ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    public ValueTask<IPartitionStorage> OpenPartitionAsync(int partitionId, long epoch, CancellationToken cancellationToken) =>
        ValueTask.FromResult<IPartitionStorage>(new Partition());

    private sealed class Partition : IPartitionStorage
    {
        public ValueTask<ReadOnlyMemory<byte>?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult<ReadOnlyMemory<byte>?>(null);

        public IAsyncEnumerable<ReadOnlyMemory<byte>> ReadWalAsync(CancellationToken cancellationToken) =>
            AsyncEnumerable.Empty<ReadOnlyMemory<byte>>();

        public ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask WriteSnapshotAsync(ReadOnlyMemory<byte> snapshot, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
