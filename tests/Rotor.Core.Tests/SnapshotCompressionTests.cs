using Rotor.Core.Storage;

namespace Rotor.Core.Tests;

public sealed class SnapshotCompressionTests
{
    // Written by the codec as it was before snapshots were gzipped.
    private const string Uncompressed =
        "524F54332A00000000000000030000000000000002000000066F726465727309000000000000000161020000000000000005000000"
        + "0000000001640000000000000003000000010203066F72646572730900000000000000016201000000000000000700000000000000"
        + "00FFFFFFFFFFFFFFFF000000003D1A8795";

    [Fact]
    public void RepetitiveTasksAreMuchSmallerThanTheirContent()
    {
        var tasks = Enumerable.Range(0, 1000)
            .Select(i => new TaskItem(new QueueId("orders", 9), $"task-{i}", new byte[256], i, 1, TaskState.Scheduled, null))
            .ToList();

        var data = SnapshotCodec.Encode(42, 3, tasks);

        Assert.InRange(data.Length, 1, 1000 * 256 / 5);
        var read = SnapshotCodec.Decode(data).Tasks;
        Assert.Equal(tasks.Select(t => t.TaskId), read.Select(t => t.TaskId));
        Assert.All(read, task => Assert.Equal(new byte[256], task.Payload.ToArray()));
    }

    [Fact]
    public void UncompressedSnapshotsAreStillRead()
    {
        var snapshot = SnapshotCodec.Decode(Convert.FromHexString(Uncompressed));

        Assert.Equal((42L, 3L), (snapshot.LastAppliedSequence, snapshot.DeletedVersion));
        Assert.Equal(["a", "b"], snapshot.Tasks.Select(t => t.TaskId));
        Assert.Equal([1, 2, 3], snapshot.Tasks[0].Payload.ToArray());
        Assert.Equal((TaskState.InFlight, 100L), (snapshot.Tasks[0].State, snapshot.Tasks[0].LeaseExpiresAtUnixMs!.Value));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(12)]
    public void CompressedSnapshotsCutShortAreRejected(int missing)
    {
        var data = SnapshotCodec.Encode(42, 3, [new TaskItem(new QueueId("orders", 9), "a", new byte[100], 5, 1, TaskState.Scheduled, null)]);

        Assert.Throws<InvalidDataException>(() => SnapshotCodec.Decode(data[..^missing]));
    }
}
