using System.Buffers.Binary;
using System.IO.Compression;
using System.IO.Hashing;
using System.Text;

namespace Rotor.Core.Storage;

/// <summary>
/// Layout: magic, last applied sequence, highest deleted version, task count, tasks, CRC32 of everything before it. All
/// of that is gzipped and followed by the CRC32 of the compressed bytes, as a gzip stream cut short in its trailer still
/// reads as complete. Snapshots that are not gzipped are read as they are.
/// </summary>
public static class SnapshotCodec
{
    private const uint Magic = 0x33544F52; // "ROT3"

    private const int WriteBytes = 64 * 1024;

    public static ReadOnlyMemory<byte> Encode(long lastAppliedSequence, long deletedVersion, IReadOnlyCollection<TaskItem> tasks)
    {
        var stream = new MemoryStream();
        // Completes at once, as every write to memory does.
        WriteAsync(stream, lastAppliedSequence, deletedVersion, tasks).GetAwaiter().GetResult();
        return stream.GetBuffer().AsMemory(0, (int)stream.Length);
    }

    /// <summary>
    /// Writes the snapshot piece by piece, holding only the piece being encoded. <paramref name="written"/> is told the
    /// size of what reaches <paramref name="destination"/>.
    /// </summary>
    public static async ValueTask WriteAsync(
        Stream destination,
        long lastAppliedSequence,
        long deletedVersion,
        IReadOnlyCollection<TaskItem> tasks,
        CancellationToken cancellationToken = default,
        Action<int>? written = null,
        Action<int>? encoded = null)
    {
        var output = new ChecksumWriteStream(destination, written, cancellationToken);
        // Not disposed if writing fails, as that would write the rest of it.
        var compressed = new GZipStream(output, CompressionLevel.Fastest, leaveOpen: true);
        var crc = new Crc32();
        var piece = new MemoryStream();
        using var writer = new BinaryWriter(piece, Encoding.UTF8);
        writer.Write(Magic);
        writer.Write(lastAppliedSequence);
        writer.Write(deletedVersion);
        writer.Write(tasks.Count);
        foreach (var task in tasks)
        {
            writer.Write(task.Queue.Name);
            writer.Write(task.Queue.Generation);
            writer.Write(task.TaskId);
            writer.Write(task.Version);
            writer.Write(task.ScheduleAtUnixMs);
            writer.Write((byte)task.State);
            writer.Write(task.LeaseExpiresAtUnixMs ?? -1);
            writer.Write(task.Payload.Length);
            writer.Write(task.Payload.Span);
            if (piece.Length >= WriteBytes)
            {
                await FlushPieceAsync();
            }
        }

        await FlushPieceAsync();
        writer.Write(crc.GetCurrentHashAsUInt32());
        await FlushPieceAsync();
        await compressed.DisposeAsync();
        var trailer = new byte[sizeof(uint)];
        BinaryPrimitives.WriteUInt32LittleEndian(trailer, output.Checksum);
        await output.WriteAsync(trailer, cancellationToken);

        async ValueTask FlushPieceAsync()
        {
            writer.Flush();
            var bytes = piece.GetBuffer().AsMemory(0, (int)piece.Length);
            crc.Append(bytes.Span);
            await compressed.WriteAsync(bytes, cancellationToken);
            encoded?.Invoke(bytes.Length);
            piece.SetLength(0);
        }
    }

    public static Snapshot Decode(ReadOnlyMemory<byte> data)
    {
        var tasks = new List<TaskItem>();
        var (lastApplied, deletedVersion) = ReadAsync(new MemoryStream(data.ToArray(), writable: false), tasks.Add)
            .GetAwaiter().GetResult();
        return new Snapshot(lastApplied, deletedVersion, [.. tasks]);
    }

    /// <summary>
    /// Passes on each task as it is read. The checksum is verified last, so the tasks are to be discarded if this throws.
    /// </summary>
    public static async Task<(long LastAppliedSequence, long DeletedVersion)> ReadAsync(
        Stream data, Action<TaskItem> add, CancellationToken cancellationToken = default)
    {
        var head = new byte[2];
        var headLength = await data.ReadAtLeastAsync(head, head.Length, throwOnEndOfStream: false, cancellationToken);
        var gzipped = headLength == 2 && head[0] == 0x1F && head[1] == 0x8B;
        var input = new ChecksumReadStream(data, head.AsSpan(0, headLength), gzipped ? sizeof(uint) : 0);
        await using var decompressed = gzipped ? new GZipStream(input, CompressionMode.Decompress) : null;

        var crc = new Crc32();
        var reader = new Reader(new StreamBuffer((Stream?)decompressed ?? input, crc), cancellationToken);
        if ((uint)await reader.Int32Async() != Magic)
        {
            throw new InvalidDataException("Unknown snapshot format.");
        }

        var lastApplied = await reader.Int64Async();
        var deletedVersion = await reader.Int64Async();
        var count = await reader.Int32Async();
        for (var i = 0; i < count; i++)
        {
            var queue = new QueueId(await reader.StringAsync(), await reader.Int64Async());
            var taskId = await reader.StringAsync();
            var version = await reader.Int64Async();
            var scheduleAt = await reader.Int64Async();
            var state = (TaskState)await reader.ByteAsync();
            var lease = await reader.Int64Async();
            var payload = (await reader.BytesAsync(await reader.Int32Async())).ToArray();
            add(new TaskItem(queue, taskId, payload, scheduleAt, version, state, lease < 0 ? null : lease));
        }

        var expected = crc.GetCurrentHashAsUInt32();
        if ((uint)await reader.Int32Async() != expected || await reader.HasMoreAsync())
        {
            throw new InvalidDataException("Snapshot is truncated or corrupt.");
        }

        if (gzipped && !await input.VerifyTrailerAsync(cancellationToken))
        {
            throw new InvalidDataException("Snapshot is truncated or corrupt.");
        }

        return (lastApplied, deletedVersion);
    }

    private readonly struct Reader(StreamBuffer buffer, CancellationToken cancellationToken)
    {
        public async ValueTask<ReadOnlyMemory<byte>> BytesAsync(int count) =>
            count >= 0 && await buffer.TryFillAsync(count, cancellationToken)
                ? buffer.Take(count)
                : throw new InvalidDataException("Snapshot is truncated or corrupt.");

        public ValueTask<bool> HasMoreAsync() => buffer.TryFillAsync(1, cancellationToken);

        public async ValueTask<byte> ByteAsync() => (await BytesAsync(1)).Span[0];

        public async ValueTask<int> Int32Async() => BinaryPrimitives.ReadInt32LittleEndian((await BytesAsync(4)).Span);

        public async ValueTask<long> Int64Async() => BinaryPrimitives.ReadInt64LittleEndian((await BytesAsync(8)).Span);

        // As BinaryWriter writes it: the byte length, 7 bits at a time, then UTF-8.
        public async ValueTask<string> StringAsync()
        {
            var length = 0;
            for (var shift = 0; shift < 35; shift += 7)
            {
                var next = await ByteAsync();
                length |= (next & 0x7F) << shift;
                if (next < 0x80)
                {
                    return Encoding.UTF8.GetString((await BytesAsync(length)).Span);
                }
            }

            throw new InvalidDataException("Snapshot is truncated or corrupt.");
        }
    }
}
