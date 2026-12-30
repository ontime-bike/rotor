using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Rotor.Core.Storage;

namespace Rotor.Integration.Tests;

/// <summary>Storage that several nodes in one process share, fenced by epoch.</summary>
internal sealed class SharedStorage : IRotorStorage
{
    private readonly ConcurrentDictionary<int, Data> _partitions = new();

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
        public ValueTask<ReadOnlyMemory<byte>?> ReadSnapshotAsync(CancellationToken cancellationToken)
        {
            lock (data)
            {
                return ValueTask.FromResult<ReadOnlyMemory<byte>?>(
                    data.Snapshot is null ? null : (ReadOnlyMemory<byte>?)data.Snapshot);
            }
        }

        public async IAsyncEnumerable<ReadOnlyMemory<byte>> ReadWalAsync(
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
                yield return segment;
            }
        }

        public ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken) =>
            Write(() => data.Wal.Add(batch.ToArray()));

        public ValueTask WriteSnapshotAsync(ReadOnlyMemory<byte> snapshot, CancellationToken cancellationToken) =>
            Write(() =>
            {
                data.Snapshot = snapshot.ToArray();
                data.Wal.Clear();
            });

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
