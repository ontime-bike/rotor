using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Rotor.Core;
using Rotor.Core.Storage;
using Rotor.Storage.Memory;

namespace Rotor.Integration.Tests;

/// <summary>Storage that several nodes in one process share, fenced by epoch.</summary>
internal sealed class SharedStorage : IRotorStorage
{
    private readonly ConcurrentDictionary<int, Data> _partitions = new();
    private readonly MemoryStorage _queues = new();

    public ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken) =>
        _queues.ListQueuesAsync(cancellationToken);

    public ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken) =>
        _queues.CreateQueueAsync(queue, cancellationToken);

    public ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken) =>
        _queues.DeleteQueueAsync(name, cancellationToken);

    public ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    public ValueTask<IPartitionStorage> OpenPartitionAsync(int partitionId, long epoch, CancellationToken cancellationToken)
    {
        var data = _partitions.GetOrAdd(partitionId, _ => new Data());
        lock (data)
        {
            if (data.Epoch > epoch)
            {
                throw new StaleEpochException(partitionId, epoch);
            }

            data.Epoch = epoch;
        }

        return ValueTask.FromResult<IPartitionStorage>(new Partition(data, partitionId, epoch));
    }

    private sealed class Data
    {
        public long Epoch;
        public byte[]? Snapshot;
        public readonly List<byte[]> Wal = [];
    }

    private sealed class Partition(Data data, int partitionId, long epoch) : IPartitionStorage
    {
        public ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken)
        {
            lock (data)
            {
                return ValueTask.FromResult<Stream?>(
                    data.Snapshot is null ? null : new MemoryStream(data.Snapshot.ToArray()));
            }
        }

        public async IAsyncEnumerable<Stream> ReadWalAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            byte[][] segments;
            lock (data)
            {
                segments = [.. data.Wal];
            }

            await Task.Yield();
            foreach (var segment in segments)
            {
                yield return new MemoryStream(segment.ToArray());
            }
        }

        public ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken) =>
            Write(() => data.Wal.Add(batch.ToArray()));

        public async ValueTask WriteSnapshotAsync(
            Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
        {
            var snapshot = new MemoryStream();
            await write(snapshot, cancellationToken);
            await Write(() =>
            {
                data.Snapshot = snapshot.ToArray();
                data.Wal.Clear();
            });
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private ValueTask Write(Action write)
        {
            lock (data)
            {
                if (data.Epoch != epoch)
                {
                    throw new StaleEpochException(partitionId, epoch);
                }

                write();
            }

            return ValueTask.CompletedTask;
        }
    }
}
