using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;

namespace Rotor.Core.Storage;

/// <summary>WAL frames are [int32 body length][uint32 CRC32 of body][body], little-endian.</summary>
public static class WalCodec
{
    private const int HeaderSize = 8;

    public static void Write(MemoryStream destination, WalEntry entry)
    {
        var start = (int)destination.Position;
        destination.Position = start + HeaderSize;
        using (var writer = new BinaryWriter(destination, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write(entry.Sequence);
            writer.Write(entry.Epoch);
            writer.Write((byte)entry.Type);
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
    public static IEnumerable<WalEntry> Read(ReadOnlyMemory<byte> segment)
    {
        while (segment.Length >= HeaderSize)
        {
            var length = BinaryPrimitives.ReadInt32LittleEndian(segment.Span);
            var crc = BinaryPrimitives.ReadUInt32LittleEndian(segment.Span[4..]);
            if (length <= 0 || length > segment.Length - HeaderSize)
            {
                yield break;
            }

            var body = segment.Slice(HeaderSize, length);
            if (Crc32.HashToUInt32(body.Span) != crc)
            {
                yield break;
            }

            yield return ReadBody(body);
            segment = segment[(HeaderSize + length)..];
        }
    }

    private static WalEntry ReadBody(ReadOnlyMemory<byte> body)
    {
        using var reader = new BinaryReader(new MemoryStream(body.ToArray()), Encoding.UTF8);
        var sequence = reader.ReadInt64();
        var epoch = reader.ReadInt64();
        var type = (WalEntryType)reader.ReadByte();
        var taskId = reader.ReadString();
        var version = reader.ReadInt64();
        var scheduleAt = reader.ReadInt64();
        var lease = reader.ReadInt64();
        var payloadLength = reader.ReadInt32();
        return new WalEntry(
            sequence,
            epoch,
            type,
            taskId,
            version,
            scheduleAt,
            lease < 0 ? null : lease,
            payloadLength < 0 ? (ReadOnlyMemory<byte>?)null : reader.ReadBytes(payloadLength));
    }
}
