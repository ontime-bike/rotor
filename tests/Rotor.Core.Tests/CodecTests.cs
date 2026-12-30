using Rotor.Core.Storage;

namespace Rotor.Core.Tests;

public class CodecTests
{
    private static byte[] Encode(params WalEntry[] entries)
    {
        var stream = new MemoryStream();
        foreach (var entry in entries)
        {
            WalCodec.Write(stream, entry);
        }

        return stream.ToArray();
    }

    private static WalEntry Entry(long sequence, byte[]? payload) =>
        new(sequence, 7, WalEntryType.Enqueue, new QueueId("orders", 9), "tâche", 3, 123, null, payload is null ? (ReadOnlyMemory<byte>?)null : payload);

    [Fact]
    public void WalRoundTripsAndKeepsAbsentAndEmptyPayloadsApart()
    {
        var read = WalCodec.Read(Encode(Entry(1, [1, 2]), Entry(2, null), Entry(3, []))).ToList();

        Assert.Equal([1L, 2, 3], read.Select(e => e.Sequence));
        Assert.Equal("tâche", read[0].TaskId);
        Assert.Equal(new QueueId("orders", 9), read[0].Queue);
        Assert.Equal([1, 2], read[0].Payload!.Value.ToArray());
        Assert.Null(read[1].Payload);
        Assert.Equal(0, read[2].Payload!.Value.Length);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(20)]
    public void WalStopsAtTornTail(int missingBytes)
    {
        var data = Encode(Entry(1, [1]), Entry(2, [2]));

        Assert.Equal([1L], WalCodec.Read(data.AsMemory(0, data.Length - missingBytes)).Select(e => e.Sequence));
    }

    [Fact]
    public void WalStopsAtBadChecksum()
    {
        var data = Encode(Entry(1, [1]));
        data[^1] ^= 0xFF;

        Assert.Empty(WalCodec.Read(data));
    }

    [Fact]
    public void SnapshotRoundTripsAndRejectsCorruption()
    {
        var data = SnapshotCodec.Encode(42, 3, [new TaskItem(new QueueId("orders", 9), "a", new byte[] { 9 }, 5, 2, TaskState.InFlight, 100)]).ToArray();

        var snapshot = SnapshotCodec.Decode(data);
        var task = Assert.Single(snapshot.Tasks);
        Assert.Equal(new QueueId("orders", 9), task.Queue);
        Assert.Equal((42L, 3L), (snapshot.LastAppliedSequence, snapshot.DeletedVersion));
        Assert.Equal(("a", 5L, 2L, TaskState.InFlight, 100L),
            (task.TaskId, task.ScheduleAtUnixMs, task.Version, task.State, task.LeaseExpiresAtUnixMs!.Value));
        Assert.Equal([9], task.Payload.ToArray());

        data[6] ^= 0xFF;
        Assert.Throws<InvalidDataException>(() => SnapshotCodec.Decode(data));
    }
}
