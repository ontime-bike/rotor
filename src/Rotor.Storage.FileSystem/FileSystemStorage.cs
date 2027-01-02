using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using Rotor.Core;
using Rotor.Core.Storage;

namespace Rotor.Storage.FileSystem;

/// <summary>
/// Layout: {root}/partition-count, {root}/queues/{hex of name} and {root}/partitions/{id}/{lock, snapshot.bin, wal-{n}.log}.
/// Fencing by epoch is not enforced; a lock file keeps a second process out of a partition.
/// </summary>
public sealed class FileSystemStorage(string rootPath) : IRotorStorage
{
    private readonly string _root = Path.GetFullPath(rootPath);

    public async ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken)
    {
        CreateDurableDirectory(_root);
        var path = Path.Combine(_root, "partition-count");

        // Makes check-and-write exclusive: File.Move without overwrite is not atomic on Unix.
        await using var guard = await LockAsync(path + ".lock", cancellationToken);
        if (!File.Exists(path))
        {
            var text = partitionCount.ToString(CultureInfo.InvariantCulture);
            WriteAtomically(path, Encoding.ASCII.GetBytes(text));
            return;
        }

        var stored = int.Parse(await File.ReadAllTextAsync(path, cancellationToken), CultureInfo.InvariantCulture);
        if (stored != partitionCount)
        {
            throw new InvalidOperationException(
                $"'{_root}' was created with {stored} partitions and cannot be opened with {partitionCount}.");
        }
    }

    private string QueueDirectory => Path.Combine(_root, "queues");

    public async ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken)
    {
        if (!Directory.Exists(QueueDirectory))
        {
            return [];
        }

        List<QueueId> queues = [];
        foreach (var path in Directory.EnumerateFiles(QueueDirectory))
        {
            var file = Path.GetFileName(path);
            if (file.Contains('.'))
            {
                continue;
            }

            try
            {
                var generation = long.Parse(
                    await File.ReadAllTextAsync(path, cancellationToken), CultureInfo.InvariantCulture);
                queues.Add(new QueueId(Encoding.UTF8.GetString(Convert.FromHexString(file)), generation));
            }
            catch (FileNotFoundException)
            {
                // Deleted while listing.
            }
        }

        return queues;
    }

    public async ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken)
    {
        CreateDurableDirectory(QueueDirectory);
        await using var guard = await LockAsync(QueueDirectory + ".lock", cancellationToken);
        var path = QueuePath(queue.Name);
        if (File.Exists(path))
        {
            return false;
        }

        WriteAtomically(path, Encoding.ASCII.GetBytes(queue.Generation.ToString(CultureInfo.InvariantCulture)));
        return true;
    }

    public async ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken)
    {
        CreateDurableDirectory(QueueDirectory);
        await using var guard = await LockAsync(QueueDirectory + ".lock", cancellationToken);
        var path = QueuePath(name);
        if (!File.Exists(path))
        {
            return false;
        }

        File.Delete(path);
        DirectorySync.Flush(QueueDirectory);
        return true;
    }

    private string QueuePath(string name) =>
        Path.Combine(QueueDirectory, Convert.ToHexString(Encoding.UTF8.GetBytes(name)));

    public ValueTask<IPartitionStorage> OpenPartitionAsync(int partitionId, long epoch, CancellationToken cancellationToken)
    {
        var directory = Path.Combine(_root, "partitions", partitionId.ToString(CultureInfo.InvariantCulture));
        CreateDurableDirectory(directory);
        return ValueTask.FromResult<IPartitionStorage>(new Partition(directory));
    }

    private static void CreateDurableDirectory(string path)
    {
        if (Directory.Exists(path))
        {
            return;
        }

        var parent = Path.GetDirectoryName(path)!;
        CreateDurableDirectory(parent);
        Directory.CreateDirectory(path);
        DirectorySync.Flush(parent);
    }

    private static async Task<FileStream> LockAsync(string path, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            }
            catch (IOException) when (attempt < 250)
            {
                await Task.Delay(20, cancellationToken);
            }
        }
    }

    private static void WriteAtomically(string path, ReadOnlySpan<byte> content)
    {
        var temporary = path + ".tmp";
        using (var stream = new FileStream(temporary, FileMode.Create, FileAccess.Write))
        {
            stream.Write(content);
            stream.Flush(flushToDisk: true);
        }

        File.Move(temporary, path, overwrite: true);
        DirectorySync.Flush(Path.GetDirectoryName(path)!);
    }

    private sealed class Partition : IPartitionStorage
    {
        private const int ChunkBytes = 64 * 1024;

        private readonly string _directory;
        private readonly FileStream _lock;
        private FileStream? _segment;
        private long _nextSegment;

        public Partition(string directory)
        {
            _directory = directory;
            _lock = new FileStream(Path.Combine(directory, "lock"), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            // Never append to an existing segment: it may end in a torn write.
            _nextSegment = Segments().Select(s => s.Number).DefaultIfEmpty(0).Max() + 1;
        }

        private string SnapshotPath => Path.Combine(_directory, "snapshot.bin");

        public ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            ValueTask.FromResult<Stream?>(File.Exists(SnapshotPath) ? File.OpenRead(SnapshotPath) : null);

        public async IAsyncEnumerable<Stream> ReadWalAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var segment in Segments().OrderBy(s => s.Number))
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return File.OpenRead(segment.Path);
            }

            await Task.CompletedTask;
        }

        public ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken)
        {
            if (_segment is null)
            {
                var name = string.Create(CultureInfo.InvariantCulture, $"wal-{_nextSegment++:D20}.log");
                _segment = new FileStream(Path.Combine(_directory, name), FileMode.CreateNew, FileAccess.Write, FileShare.Read, bufferSize: 0);
                DirectorySync.Flush(_directory);
            }

            _segment.Write(batch.Span);
            _segment.Flush(flushToDisk: true);
            return ValueTask.CompletedTask;
        }

        public async ValueTask WriteSnapshotAsync(
            Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
        {
            var temporary = SnapshotPath + ".tmp";
            using (var file = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None, bufferSize: 0))
            {
                // Written synchronously, so that a caller who gave up cannot find the snapshot replaced later on.
                using var chunks = new ChunkedWriteStream(ChunkBytes, (chunk, _) =>
                {
                    file.Write(chunk.Span);
                    return ValueTask.CompletedTask;
                });
                await write(chunks, cancellationToken);
                file.Write(chunks.Remainder.Span);
                file.Flush(flushToDisk: true);
            }

            cancellationToken.ThrowIfCancellationRequested();
            File.Move(temporary, SnapshotPath, overwrite: true);
            DirectorySync.Flush(_directory);
            _segment?.Dispose();
            _segment = null;
            foreach (var segment in Segments().OrderBy(s => s.Number).ToList())
            {
                File.Delete(segment.Path);
            }
        }

        public ValueTask DisposeAsync()
        {
            _segment?.Dispose();
            _lock.Dispose();
            return ValueTask.CompletedTask;
        }

        private IEnumerable<(long Number, string Path)> Segments() =>
            Directory.EnumerateFiles(_directory, "wal-*.log")
                .Select(path => (long.Parse(Path.GetFileNameWithoutExtension(path).AsSpan(4), CultureInfo.InvariantCulture), path));
    }
}
