namespace Rotor.Core.Storage;

public interface IRotorStorage
{
    /// <summary>Records the partition count on first use and throws if it later differs.</summary>
    ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken);

    ValueTask<IPartitionStorage> OpenPartitionAsync(int partitionId, long epoch, CancellationToken cancellationToken);
}

/// <summary>Storage of a single partition. Calls are never concurrent; the content is opaque to the backend.</summary>
public interface IPartitionStorage : IAsyncDisposable
{
    ValueTask<ReadOnlyMemory<byte>?> ReadSnapshotAsync(CancellationToken cancellationToken);

    /// <summary>WAL segments in the order they were written.</summary>
    IAsyncEnumerable<ReadOnlyMemory<byte>> ReadWalAsync(CancellationToken cancellationToken);

    /// <summary>The batch must be durable when this completes.</summary>
    ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken);

    /// <summary>Atomically replaces the snapshot, then discards the WAL written before it.</summary>
    ValueTask WriteSnapshotAsync(ReadOnlyMemory<byte> snapshot, CancellationToken cancellationToken);
}
