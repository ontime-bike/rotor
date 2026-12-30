using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;

namespace Rotor.Core.Storage;

/// <summary>Layout: magic, last applied sequence, highest deleted version, task count, tasks, CRC32 of everything before it.</summary>
public static class SnapshotCodec
{
    private const uint Magic = 0x33544F52; // "ROT3"

    public static ReadOnlyMemory<byte> Encode(long lastAppliedSequence, long deletedVersion, IReadOnlyCollection<TaskItem> tasks)
    {
        var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream, Encoding.UTF8);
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
        }

        writer.Flush();
        writer.Write(Crc32.HashToUInt32(stream.GetBuffer().AsSpan(0, (int)stream.Length)));
        writer.Flush();
        return stream.GetBuffer().AsMemory(0, (int)stream.Length);
    }

    public static Snapshot Decode(ReadOnlyMemory<byte> data)
    {
        if (data.Length < 28
            || Crc32.HashToUInt32(data.Span[..^4]) != BinaryPrimitives.ReadUInt32LittleEndian(data.Span[^4..]))
        {
            throw new InvalidDataException("Snapshot is truncated or corrupt.");
        }

        using var reader = new BinaryReader(new MemoryStream(data.ToArray()), Encoding.UTF8);
        if (reader.ReadUInt32() != Magic)
        {
            throw new InvalidDataException("Unknown snapshot format.");
        }

        var lastApplied = reader.ReadInt64();
        var deletedVersion = reader.ReadInt64();
        var tasks = new TaskItem[reader.ReadInt32()];
        for (var i = 0; i < tasks.Length; i++)
        {
            var queue = new QueueId(reader.ReadString(), reader.ReadInt64());
            var taskId = reader.ReadString();
            var version = reader.ReadInt64();
            var scheduleAt = reader.ReadInt64();
            var state = (TaskState)reader.ReadByte();
            var lease = reader.ReadInt64();
            var payload = reader.ReadBytes(reader.ReadInt32());
            tasks[i] = new TaskItem(queue, taskId, payload, scheduleAt, version, state, lease < 0 ? null : lease);
        }

        return new Snapshot(lastApplied, deletedVersion, tasks);
    }
}
