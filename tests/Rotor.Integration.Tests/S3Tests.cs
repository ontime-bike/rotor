using System.Text;
using Amazon.Runtime;
using Amazon.S3.Model;
using Rotor.Cluster.Distributed;
using Rotor.Core;
using Rotor.Core.Storage;
using Rotor.Storage.S3;

namespace Rotor.Integration.Tests;

public sealed class S3Tests
{
    private readonly string _bucket = $"test-{Guid.NewGuid():N}";

    private S3Storage Storage => new(Minio.Client(), _bucket);

    [MinioFact]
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

        // A single node reopens with the epoch it had before.
        await using (var second = await Storage.OpenPartitionAsync(0, 1, default))
        {
            await second.AppendWalAsync(Bytes("three"), default);
        }

        await using var third = await Storage.OpenPartitionAsync(0, 2, default);
        Assert.Equal("snapshot", Text(await ReadAllAsync((await third.ReadSnapshotAsync(default))!)));
        Assert.Equal(["one", "two", "three"], await ReadWalAsync(third));
    }

    [MinioFact]
    public async Task ASnapshotCompactsTheWal()
    {
        await Storage.InitializeAsync(4, default);
        await using (var first = await Storage.OpenPartitionAsync(0, 1, default))
        {
            await first.AppendWalAsync(Bytes("one"), default);
            await first.WriteSnapshotAsync(Bytes("first"), default);
            await first.AppendWalAsync(Bytes("two"), default);
        }

        await using var second = await Storage.OpenPartitionAsync(0, 2, default);
        await second.AppendWalAsync(Bytes("three"), default);
        await second.WriteSnapshotAsync(Bytes("second"), default);

        Assert.Empty(await ReadWalAsync(second));
        Assert.Equal("second", Text(await ReadAllAsync((await second.ReadSnapshotAsync(default))!)));
        var objects = await ObjectsAsync("partitions/0/");
        Assert.Single(objects, o => o.Key.Contains("/snapshot-"));
        // Only the seal of the first log is left.
        Assert.Equal(0, Assert.Single(objects, o => o.Key.Contains("/wal/")).Size);
    }

    [MinioFact]
    public async Task RecoveryKeepsTheOrderOfManyObjects()
    {
        await Storage.InitializeAsync(4, default);
        var batches = Enumerable.Range(0, 50).Select(i => $"batch-{i}").ToList();
        await using (var first = await Storage.OpenPartitionAsync(0, 1, default))
        {
            foreach (var batch in batches)
            {
                await first.AppendWalAsync(Bytes(batch), default);
            }
        }

        await using var second = await Storage.OpenPartitionAsync(0, 2, default);
        Assert.Equal(batches, await ReadWalAsync(second));
    }

    [MinioFact]
    public async Task ANewerOwnerFencesOffTheOldOne()
    {
        await Storage.InitializeAsync(4, default);
        await using var stale = await Storage.OpenPartitionAsync(0, 1, default);
        await stale.AppendWalAsync(Bytes("kept"), default);

        await using var owner = await Storage.OpenPartitionAsync(0, 2, default);

        await Assert.ThrowsAsync<StaleEpochException>(async () => await stale.AppendWalAsync(Bytes("lost"), default));
        await Assert.ThrowsAsync<StaleEpochException>(async () => await stale.WriteSnapshotAsync(Bytes("lost"), default));
        await Assert.ThrowsAsync<StaleEpochException>(async () => await Storage.OpenPartitionAsync(0, 1, default));
        Assert.Null(await owner.ReadSnapshotAsync(default));
        Assert.Equal(["kept"], await ReadWalAsync(owner));

        // The refusal outlasts the compaction of what the old owner wrote.
        await owner.WriteSnapshotAsync(Bytes("snapshot"), default);
        await using var next = await Storage.OpenPartitionAsync(0, 3, default);
        await Assert.ThrowsAsync<StaleEpochException>(async () => await stale.AppendWalAsync(Bytes("lost"), default));
        Assert.Empty(await ReadWalAsync(next));
    }

    [MinioFact]
    public async Task EveryAcknowledgedAppendSurvivesATakeover()
    {
        await Storage.InitializeAsync(4, default);
        await using var old = await Storage.OpenPartitionAsync(0, 1, default);
        var acknowledged = new List<string>();
        var writing = Task.Run(async () =>
        {
            for (var i = 0; ; i++)
            {
                await old.AppendWalAsync(Bytes($"batch-{i}"), default);
                acknowledged.Add($"batch-{i}");
            }
        });
        await Task.Delay(200);

        await using var owner = await Storage.OpenPartitionAsync(0, 2, default);

        await Assert.ThrowsAsync<StaleEpochException>(() => writing.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.NotEmpty(acknowledged);
        Assert.Equal(acknowledged, await ReadWalAsync(owner));
    }

    [MinioFact]
    public async Task PartitionCountCannotChange()
    {
        await Storage.InitializeAsync(4, default);
        await Storage.InitializeAsync(4, default);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await Storage.InitializeAsync(8, default));
    }

    [MinioFact]
    public async Task QueuesAreCreatedOnceListedAndDeleted()
    {
        var storage = Storage;
        Assert.Empty(await storage.ListQueuesAsync(default));
        Assert.True(await storage.CreateQueueAsync(new QueueId("orders/eu", 1), default));
        Assert.False(await storage.CreateQueueAsync(new QueueId("orders/eu", 2), default));
        Assert.Equal([new QueueId("orders/eu", 1)], await storage.ListQueuesAsync(default));

        var other = Storage;
        Assert.True(await other.DeleteQueueAsync("orders/eu", default));
        Assert.False(await other.DeleteQueueAsync("orders/eu", default));
        Assert.Empty(await storage.ListQueuesAsync(default));

        Assert.True(await other.CreateQueueAsync(new QueueId("orders/eu", 3), default));
        Assert.Equal([new QueueId("orders/eu", 3)], await storage.ListQueuesAsync(default));
    }

    [MinioFact]
    public async Task LeasesAreExclusiveAndEveryOneHasAHigherEpoch()
    {
        var store = new S3ClusterStore(Minio.Client(), _bucket);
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

    [MinioFact]
    public async Task ALeaseThatIsNotRenewedExpires()
    {
        var store = new S3ClusterStore(Minio.Client(), _bucket);
        await store.InitializeAsync(1, default);
        var a = new ClusterNode("a", "http://a:8080");
        var b = new ClusterNode("b", "http://b:8080");
        var duration = TimeSpan.FromSeconds(2);
        await store.HeartbeatAsync(a, duration, default);
        var first = (await store.TryAcquireAsync(0, a, duration, default))!;

        await Task.Delay(TimeSpan.FromSeconds(5));

        Assert.Empty(await store.GetOwnersAsync(default));
        Assert.Equal([b], await store.HeartbeatAsync(b, duration, default));
        var second = (await store.TryAcquireAsync(0, b, duration, default))!;
        Assert.True(second.Epoch > first.Epoch);
        Assert.False(await first.RenewAsync(default));
    }

    [MinioFact]
    public async Task ASlowHeartbeatDoesNotExpireOtherNodesLeasesEarly()
    {
        using var slow = Minio.Client();
        slow.BeforeRequestEvent += (_, e) =>
        {
            if (e is WebServiceRequestEventArgs { Request: PutObjectRequest put } && put.Key.StartsWith("cluster/nodes/"))
            {
                Thread.Sleep(TimeSpan.FromSeconds(8));
            }
        };
        var store = new S3ClusterStore(Minio.Client(), _bucket);
        var delayed = new S3ClusterStore(slow, _bucket);
        await store.InitializeAsync(1, default);
        var a = new ClusterNode("a", "http://a:8080");
        var b = new ClusterNode("b", "http://b:8080");
        var duration = TimeSpan.FromSeconds(5);
        var heartbeat = Task.Run(async () => await delayed.HeartbeatAsync(b, duration, default));
        await Task.Delay(TimeSpan.FromSeconds(7));
        Assert.NotNull(await store.TryAcquireAsync(0, a, duration, default));
        await heartbeat;

        Assert.Null(await delayed.TryAcquireAsync(0, b, duration, default));
    }

    [MinioFact]
    public async Task ARenewalThatOvertakesAReleaseDoesNotKeepTheLeaseHeld()
    {
        using var client = Minio.Client();
        var store = new S3ClusterStore(client, _bucket);
        await store.InitializeAsync(1, default);
        var lease = (await store.TryAcquireAsync(
            0, new ClusterNode("a", "http://a:8080"), TimeSpan.FromSeconds(15), default))!;
        var renewed = false;
        client.BeforeRequestEvent += (_, e) =>
        {
            if (!renewed && e is WebServiceRequestEventArgs { Request: PutObjectRequest put }
                && put.ContentBody.Contains("\"Owner\":null"))
            {
                // Lands between the release choosing its ETag and writing.
                renewed = true;
                Assert.True(Task.Run(async () => await lease.RenewAsync(default)).GetAwaiter().GetResult());
            }
        };

        await lease.ReleaseAsync(default);

        Assert.True(renewed);
        Assert.Empty(await store.GetOwnersAsync(default));
        Assert.False(await lease.RenewAsync(default));
    }

    private async Task<List<S3Object>> ObjectsAsync(string prefix)
    {
        using var client = Minio.Client();
        var response = await client.ListObjectsV2Async(new ListObjectsV2Request { BucketName = _bucket, Prefix = prefix });
        return response.S3Objects ?? [];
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
