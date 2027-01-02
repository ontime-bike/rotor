namespace Rotor.Core.Storage;

public interface IRotorStorage
{
    /// <summary>Records the partition count on first use and throws if it later differs.</summary>
    ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken);

    ValueTask<IPartitionStorage> OpenPartitionAsync(int partitionId, long epoch, CancellationToken cancellationToken);

    /// <summary>Queue definitions are shared by all partitions, and by all nodes of shared storage.</summary>
    ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken);

    /// <summary>Atomically records the queue, or returns false if one with its name exists.</summary>
    ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken);

    /// <summary>Returns false if there is no queue with the name.</summary>
    ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken);
}

/// <summary>Storage of a single partition. Calls are never concurrent; the content is opaque to the backend.</summary>
public interface IPartitionStorage : IAsyncDisposable
{
    ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken);

    /// <summary>WAL segments in the order they were written. The caller disposes each stream.</summary>
    IAsyncEnumerable<Stream> ReadWalAsync(CancellationToken cancellationToken);

    /// <summary>The batch must be durable when this completes.</summary>
    ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken);

    /// <summary>
    /// Atomically replaces the snapshot with what <paramref name="write"/> puts in the stream, then discards the WAL
    /// written before it. Nothing is replaced if it throws. The stream takes only asynchronous writes.
    /// </summary>
    ValueTask WriteSnapshotAsync(
        Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken);
}
