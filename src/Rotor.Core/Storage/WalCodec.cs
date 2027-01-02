using System.Buffers.Binary;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
using System.Text;

namespace Rotor.Core.Storage;

/// <summary>WAL frames are [int32 body length][uint32 CRC32 of body][body], little-endian.</summary>
public static class WalCodec
{
    private const int HeaderSize = 8;

    // Marks an entry that names its queue.
    private const byte QueueFlag = 0x80;

    public static void Write(MemoryStream destination, WalEntry entry)
    {
        var start = (int)destination.Position;
        destination.Position = start + HeaderSize;
        using (var writer = new BinaryWriter(destination, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write(entry.Sequence);
            writer.Write(entry.Epoch);
            writer.Write((byte)((byte)entry.Type | QueueFlag));
            writer.Write(entry.Queue.Name);
            writer.Write(entry.Queue.Generation);
            writer.Write(entry.TaskId);
            writer.Write(entry.Version);
            writer.Write(entry.ScheduleAtUnixMs);
            writer.Write(entry.LeaseExpiresAtUnixMs ?? -1);
            writer.Write(entry.Payload?.Length ?? -1);
            if (entry.Payload is { } payload)
            {
                writer.Write(payload.Span);
            }
        }

        var frame = destination.GetBuffer().AsSpan(start, (int)destination.Position - start);
        var body = frame[HeaderSize..];
        BinaryPrimitives.WriteInt32LittleEndian(frame, body.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(frame[4..], Crc32.HashToUInt32(body));
    }

    /// <summary>Decodes a segment, stopping at the first incomplete or corrupt frame (a torn write).</summary>
    public static IEnumerable<WalEntry> Read(ReadOnlyMemory<byte> segment) =>
        ReadAsync(new MemoryStream(segment.ToArray(), writable: false)).ToBlockingEnumerable();

    public static async IAsyncEnumerable<WalEntry> ReadAsync(
        Stream segment, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var buffer = new StreamBuffer(segment);
        while (await buffer.TryFillAsync(HeaderSize, cancellationToken))
        {
            var header = buffer.Take(HeaderSize);
            var length = BinaryPrimitives.ReadInt32LittleEndian(header.Span);
            var crc = BinaryPrimitives.ReadUInt32LittleEndian(header.Span[4..]);
            if (length <= 0 || !await buffer.TryFillAsync(length, cancellationToken))
            {
                yield break;
            }

            var body = buffer.Take(length);
            if (Crc32.HashToUInt32(body.Span) != crc)
            {
                yield break;
            }

            yield return ReadBody(body);
        }
    }

    private static WalEntry ReadBody(ReadOnlyMemory<byte> body)
    {
        using var reader = new BinaryReader(new MemoryStream(body.ToArray()), Encoding.UTF8);
        var sequence = reader.ReadInt64();
        var epoch = reader.ReadInt64();
        var type = reader.ReadByte();
        if ((type & QueueFlag) == 0)
        {
            throw new InvalidDataException("The WAL was written before queues existed and cannot be read.");
        }

        var queue = new QueueId(reader.ReadString(), reader.ReadInt64());
        var taskId = reader.ReadString();
        var version = reader.ReadInt64();
        var scheduleAt = reader.ReadInt64();
        var lease = reader.ReadInt64();
        var payloadLength = reader.ReadInt32();
        return new WalEntry(
            sequence,
            epoch,
            (WalEntryType)(type & ~QueueFlag),
            queue,
            taskId,
            version,
            scheduleAt,
            lease < 0 ? null : lease,
            payloadLength < 0 ? (ReadOnlyMemory<byte>?)null : reader.ReadBytes(payloadLength));
    }
}
