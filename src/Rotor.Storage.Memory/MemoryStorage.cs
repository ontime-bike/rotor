using System.Collections.Concurrent;
using Rotor.Core;
using Rotor.Core.Storage;

namespace Rotor.Storage.Memory;

/// <summary>Keeps nothing: tasks live only in the engine and are lost on restart.</summary>
public sealed class MemoryStorage : IRotorStorage
{
    private readonly ConcurrentDictionary<string, QueueId> _queues = new(StringComparer.Ordinal);

    public ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken) =>
        ValueTask.FromResult<IReadOnlyList<QueueId>>(_queues.Values.ToArray());

    public ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_queues.TryAdd(queue.Name, queue));

    public ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_queues.TryRemove(name, out _));

    public ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    public ValueTask<IPartitionStorage> OpenPartitionAsync(int partitionId, long epoch, CancellationToken cancellationToken) =>
        ValueTask.FromResult<IPartitionStorage>(new Partition());

    private sealed class Partition : IPartitionStorage
    {
        public ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult<Stream?>(null);

        public IAsyncEnumerable<Stream> ReadWalAsync(CancellationToken cancellationToken) =>
            AsyncEnumerable.Empty<Stream>();

        public ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask WriteSnapshotAsync(
            Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken) =>
            write(Stream.Null, cancellationToken);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
