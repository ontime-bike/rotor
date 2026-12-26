using System.Globalization;
using System.Runtime.CompilerServices;
using Rotor.Core.Storage;

namespace Rotor.Storage.FileSystem;

/// <summary>
/// Layout: {root}/partition-count and {root}/partitions/{id}/{lock, snapshot.bin, wal-{n}.log}.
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
            WriteAtomically(path, System.Text.Encoding.ASCII.GetBytes(text));
            return;
        }

        var stored = int.Parse(await File.ReadAllTextAsync(path, cancellationToken), CultureInfo.InvariantCulture);
        if (stored != partitionCount)
        {
            throw new InvalidOperationException(
                $"'{_root}' was created with {stored} partitions and cannot be opened with {partitionCount}.");
        }
    }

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

        public async ValueTask<ReadOnlyMemory<byte>?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            File.Exists(SnapshotPath)
                ? await File.ReadAllBytesAsync(SnapshotPath, cancellationToken)
                : (ReadOnlyMemory<byte>?)null;

        public async IAsyncEnumerable<ReadOnlyMemory<byte>> ReadWalAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var segment in Segments().OrderBy(s => s.Number))
            {
                yield return await File.ReadAllBytesAsync(segment.Path, cancellationToken);
            }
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

        public ValueTask WriteSnapshotAsync(ReadOnlyMemory<byte> snapshot, CancellationToken cancellationToken)
        {
            WriteAtomically(SnapshotPath, snapshot.Span);
            _segment?.Dispose();
            _segment = null;
            foreach (var segment in Segments().OrderBy(s => s.Number).ToList())
            {
                File.Delete(segment.Path);
            }

            return ValueTask.CompletedTask;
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
