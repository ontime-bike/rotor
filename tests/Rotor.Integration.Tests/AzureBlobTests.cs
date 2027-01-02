using System.Text;
using Rotor.Cluster.Distributed;
using Rotor.Core.Storage;
using Rotor.Storage.AzureBlob;

namespace Rotor.Integration.Tests;

public sealed class AzureBlobTests
{
    private readonly string _container = $"test-{Guid.NewGuid():N}";

    private AzureBlobStorage Storage => new(Azurite.ConnectionString, _container);

    [AzuriteFact]
    public async Task WalAndSnapshotSurviveReopening()
    {
        await Storage.InitializeAsync(4, default);
        await using (var first = await Storage.OpenPartitionAsync(0, 1, default))
        {
            await first.AppendWalAsync(Bytes("old"), default);
            await first.WriteSnapshotAsync(Bytes("snapshot"), default);
            await first.AppendWalAsync(Bytes("one"), default);
            await first.AppendWalAsync(Bytes("two"), default);
        }

        await using var second = await Storage.OpenPartitionAsync(0, 2, default);
        await second.AppendWalAsync(Bytes("three"), default);

        await using var third = await Storage.OpenPartitionAsync(0, 3, default);
        Assert.Equal("snapshot", Text(await ReadAllAsync((await third.ReadSnapshotAsync(default))!)));
        Assert.Equal(["onetwo", "three"], await ReadWalAsync(third));
    }

    [AzuriteFact]
    public async Task LargeBatchesSpanBlocks()
    {
        await Storage.InitializeAsync(4, default);
        var batch = new byte[9 * 1024 * 1024];
        Random.Shared.NextBytes(batch);
        await using var partition = await Storage.OpenPartitionAsync(0, 1, default);

        await partition.AppendWalAsync(batch, default);

        await foreach (var segment in partition.ReadWalAsync(default))
        {
            Assert.True((await ReadAllAsync(segment)).AsSpan().SequenceEqual(batch));
        }
    }

    [AzuriteFact]
    public async Task ABatchThatDoesNotFitTheBlockLimitStartsANewSegment()
    {
        var storage = new AzureBlobStorage(Azurite.ConnectionString, _container) { MaxSegmentBlocks = 2 };
        await storage.InitializeAsync(4, default);
        var small = new byte[10];
        var large = new byte[5 * 1024 * 1024];
        Random.Shared.NextBytes(large);
        await using var partition = await storage.OpenPartitionAsync(0, 1, default);

        await partition.AppendWalAsync(small, default);
        await partition.AppendWalAsync(large, default);

        var segments = new List<byte[]>();
        await foreach (var segment in partition.ReadWalAsync(default))
        {
            segments.Add(await ReadAllAsync(segment));
        }

        Assert.Equal([small.Length, large.Length], segments.Select(s => s.Length));
        Assert.True(segments[1].AsSpan().SequenceEqual(large));
    }

    [AzuriteFact]
    public async Task SegmentsRotateBeforeExceedingTheSizeLimit()
    {
        var storage = new AzureBlobStorage(Azurite.ConnectionString, _container) { MaxSegmentBytes = 10 };
        await storage.InitializeAsync(4, default);
        await using var partition = await storage.OpenPartitionAsync(0, 1, default);

        foreach (var batch in new[] { "aaaa", "bbbb", "cccc", "larger than the limit", "dddd" })
        {
            await partition.AppendWalAsync(Bytes(batch), default);
        }

        Assert.Equal(["aaaabbbb", "cccc", "larger than the limit", "dddd"], await ReadWalAsync(partition));
    }

    [AzuriteFact]
    public async Task ANewerOwnerFencesOffTheOldOne()
    {
        await Storage.InitializeAsync(4, default);
        await using var stale = await Storage.OpenPartitionAsync(0, 1, default);
        await stale.AppendWalAsync(Bytes("kept"), default);

        await using var owner = await Storage.OpenPartitionAsync(0, 2, default);

        // Both the segment it already writes to and the manifest refuse it.
        await Assert.ThrowsAsync<StaleEpochException>(async () => await stale.AppendWalAsync(Bytes("lost"), default));
        await Assert.ThrowsAsync<StaleEpochException>(async () => await stale.WriteSnapshotAsync(Bytes("lost"), default));
        await Assert.ThrowsAsync<StaleEpochException>(async () => await Storage.OpenPartitionAsync(0, 1, default));
        Assert.Null(await owner.ReadSnapshotAsync(default));
        Assert.Equal(["kept"], await ReadWalAsync(owner));
    }

    [AzuriteFact]
    public async Task AnOwnerWithoutASegmentIsFencedOffToo()
    {
        await Storage.InitializeAsync(4, default);
        await using var stale = await Storage.OpenPartitionAsync(0, 1, default);

        await using var owner = await Storage.OpenPartitionAsync(0, 2, default);

        await Assert.ThrowsAsync<StaleEpochException>(async () => await stale.AppendWalAsync(Bytes("lost"), default));
        Assert.Empty(await ReadWalAsync(owner));
    }

    [AzuriteFact]
    public async Task PartitionCountCannotChange()
    {
        await Storage.InitializeAsync(4, default);
        await Storage.InitializeAsync(4, default);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await Storage.InitializeAsync(8, default));
    }

    [AzuriteFact]
    public async Task LeasesAreExclusiveAndEveryOneHasAHigherEpoch()
    {
        var store = new AzureBlobClusterStore(Azurite.ConnectionString, _container);
        await store.InitializeAsync(2, default);
        await store.InitializeAsync(2, default);
        var a = new ClusterNode("a", "http://a:8080");
        var b = new ClusterNode("b", "http://b:8080");
        var duration = TimeSpan.FromSeconds(15);
        await store.HeartbeatAsync(a, duration, default);
        Assert.Equal([a, b], (await store.HeartbeatAsync(b, duration, default)).OrderBy(n => n.Id));

        var first = (await store.TryAcquireAsync(0, a, duration, default))!;
        Assert.Null(await store.TryAcquireAsync(0, b, duration, default));
        Assert.True(await first.RenewAsync(default));
        Assert.Equal(a, Assert.Single(await store.GetOwnersAsync(default)).Value);

        await first.ReleaseAsync(default);
        Assert.Empty(await store.GetOwnersAsync(default));
        var second = (await store.TryAcquireAsync(0, b, duration, default))!;

        Assert.True(second.Epoch > first.Epoch);
        Assert.False(await first.RenewAsync(default));
        await store.RemoveNodeAsync("a", default);
        Assert.Equal([b], await store.HeartbeatAsync(b, duration, default));
    }

    private static async Task<byte[]> ReadAllAsync(Stream stream)
    {
        await using var source = stream;
        var bytes = new MemoryStream();
        await source.CopyToAsync(bytes);
        return bytes.ToArray();
    }

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static string Text(ReadOnlyMemory<byte> bytes) => Encoding.UTF8.GetString(bytes.Span);

    private static async Task<List<string>> ReadWalAsync(IPartitionStorage partition)
    {
        var segments = new List<string>();
        await foreach (var segment in partition.ReadWalAsync(default))
        {
            segments.Add(Text(await ReadAllAsync(segment)));
        }

        return segments;
    }
}
