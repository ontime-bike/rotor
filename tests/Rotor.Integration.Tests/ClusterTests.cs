using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Rotor.Cluster.Distributed;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Core.Storage;
using Rotor.Storage.S3;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Integration.Tests;

public sealed class ClusterTests
{
    private const int Partitions = 4;

    private readonly SharedStorage _storage = new();
    private readonly InMemoryClusterStore _cluster = new(TimeProvider.System);

    [Fact]
    public async Task PartitionsAreRebalancedAsNodesJoinAndLeave()
    {
        await using var a = await StartNodeAsync("a");
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);

        var b = await StartNodeAsync("b");
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        Assert.Empty(a.Node.OwnedPartitions.Intersect(b.Node.OwnedPartitions));

        await b.DisposeAsync();
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
    }

    [Fact]
    public async Task RequestsForAnotherNodesPartitionsAreForwarded()
    {
        await using var a = await StartNodeAsync("a");
        await using var b = await StartNodeAsync("b");
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        var ids = Enumerable.Range(0, 100).Select(i => $"task-{i}").Where(id => !a.Node.Owns(id)).Take(2).ToArray();

        // Sent to the node that does not own them.
        var created = await a.Client.EnqueueAsync(new EnqueueRequest
        {
            Queue = QueueDefaults.Queue,
            Tasks = { ids.Select(id => new NewTask { TaskId = id, ScheduleAtUnixMs = 1 }) }
        });
        Assert.Equal([true, true], created.Created);
        Assert.Equal(new PartitionStats(2, 0), await b.Node.GetStatsAsync());

        using var owner = await TestConsumer.SubscribeAsync(b);
        var first = await owner.NextTaskAsync();
        var second = await owner.NextTaskAsync();
        using var other = await TestConsumer.SubscribeAsync(a);
        var heartbeat = await other.HeartbeatAsync(first);
        Assert.Equal(AckStatus.Accepted, heartbeat.Status);
        Assert.True(heartbeat.LeaseExpiresAtUnixMs >= first.LeaseExpiresAtUnixMs);
        Assert.Equal(
            AckStatus.Accepted,
            await other.AckAsync(TestConsumer.Reschedule(first, DateTimeOffset.UtcNow.AddHours(1))));
        Assert.Equal(AckStatus.VersionMismatch, await other.AckAsync(TestConsumer.Complete(first)));
        Assert.True((await a.Client.DeleteAsync(
            new DeleteRequest { Queue = QueueDefaults.Queue, TaskId = second.TaskId, Version = second.Version })).Deleted);
        Assert.Equal(new PartitionStats(1, 0), await b.Node.GetStatsAsync());
    }

    [Fact]
    public async Task AnotherNodeRecoversTheTasksOfOneThatLeft()
    {
        await using var a = await StartNodeAsync("a");
        var b = await StartNodeAsync("b");
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        var id = Enumerable.Range(0, 100).Select(i => $"task-{i}").First(b.Node.Owns);
        await b.EnqueueAsync(id, "payload");
        TaskDelivery task;
        using (var consumer = await TestConsumer.SubscribeAsync(b))
        {
            task = await consumer.NextTaskAsync();
            await consumer.CompleteAsync();
        }

        await b.DisposeAsync();
        await EventuallyAsync(() => a.Node.Owns(id));

        Assert.Equal(TaskState.InFlight, (await a.Node.GetAsync(id))!.State);
        using var survivor = await TestConsumer.SubscribeAsync(a);
        Assert.Equal(AckStatus.Accepted, await survivor.AckAsync(TestConsumer.Complete(task)));
    }

    [Fact]
    public async Task ADeadNodesPartitionsMoveWhenItsLeasesExpireAndItIsFencedOff()
    {
        var dead = new ClusterNode("dead", "http://127.0.0.1:1");
        var lease = TimeSpan.FromSeconds(2);
        await _cluster.HeartbeatAsync(dead, lease, default);
        var epochs = new List<long>();
        for (var i = 0; i < Partitions; i++)
        {
            epochs.Add((await _cluster.TryAcquireAsync(i, dead, lease, default))!.Epoch);
        }

        await using var stale = await _storage.OpenPartitionAsync(0, epochs[0], default);
        await using var a = await StartNodeAsync("a");
        var exception = await Assert.ThrowsAsync<RpcException>(() => a.EnqueueAsync("x", "x"));
        Assert.Equal(StatusCode.Unavailable, exception.StatusCode);

        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);

        await Assert.ThrowsAsync<StaleEpochException>(async () => await stale.AppendWalAsync(new byte[1], default));
    }

    [Fact]
    public async Task ANodeThatLosesTheClusterStoreGivesUpItsPartitions()
    {
        var link = new CuttableClusterStore(_cluster);
        await using var a = await StartNodeAsync("a");
        await using var b = await StartNodeAsync("b", link);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        var id = Enumerable.Range(0, 100).Select(i => $"task-{i}").First(b.Node.Owns);
        await b.EnqueueAsync(id, "payload", DateTimeOffset.UtcNow.AddHours(1));

        link.IsCut = true;

        await EventuallyAsync(() => b.Node.OwnedPartitions.Count == 0 && a.Node.OwnedPartitions.Count == Partitions);
        Assert.Equal(TaskState.Scheduled, (await a.Node.GetAsync(id))!.State);
    }

    [Fact]
    public async Task ASlowHeartbeatDoesNotStopLeaseRenewal()
    {
        var link = new CuttableClusterStore(_cluster);
        await using var a = await StartNodeAsync("a", link);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);

        link.HangHeartbeats = true;
        await Task.Delay(TimeSpan.FromSeconds(5));

        var other = new ClusterNode("other", "http://other");
        for (var i = 0; i < Partitions; i++)
        {
            Assert.Null(await _cluster.TryAcquireAsync(i, other, TimeSpan.FromSeconds(2), default));
        }
    }

    [Fact]
    public async Task ShutdownWaitsForPartitionsStillClosingAfterALostLease()
    {
        var link = new CuttableClusterStore(_cluster);
        var storage = new GatedStorage(_storage);
        var a = await StartNodeAsync("a", link, storage);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
        var gate = new TaskCompletionSource();
        storage.CloseGate = gate;
        link.IsCut = true;
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 0);

        var shutdown = a.DisposeAsync().AsTask();
        await Task.Delay(TimeSpan.FromSeconds(1));
        Assert.False(shutdown.IsCompleted);

        gate.SetResult();
        await shutdown.WaitAsync(TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task PartitionsAreLeasedOnlyAsFastAsTheyCanBeRecovered()
    {
        var storage = new GatedStorage(_storage) { OpenGate = new TaskCompletionSource() };
        await using var a = await StartNodeAsync("a", storage: storage, recoveries: 2);
        await EventuallyAsync(() => storage.Opens == 2);
        await Task.Delay(500);

        Assert.Equal(2, storage.Opens);
        Assert.Equal(2, (await _cluster.GetOwnersAsync(default)).Count);

        storage.OpenGate.SetResult();
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
    }

    [Fact]
    public async Task APartitionThatCannotBeOpenedDoesNotStarveTheOthers()
    {
        var storage = new GatedStorage(_storage) { UnopenablePartition = 0 };
        await using var a = await StartNodeAsync("a", storage: storage, recoveries: 1);

        await EventuallyAsync(() => a.Node.OwnedPartitions.Order().SequenceEqual(Enumerable.Range(1, Partitions - 1)));
    }

    [Fact]
    public async Task ANodeStoppedWhileRecoveringReleasesItsLeases()
    {
        var storage = new GatedStorage(_storage) { OpenGate = new TaskCompletionSource() };
        var a = await StartNodeAsync("a", storage: storage);
        await EventuallyAsync(() => storage.Opens == Partitions);

        await a.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Empty(await _cluster.GetOwnersAsync(default));
    }

    [Fact]
    public async Task AFaultedPartitionIsReopenedEvenIfClosingItHangs()
    {
        var storage = new GatedStorage(_storage);
        await using var a = await StartNodeAsync("a", storage: storage);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
        var gate = new TaskCompletionSource();
        storage.CloseGate = gate;
        storage.FailNextAppend = true;

        try
        {
            // Fails the first attempt, which faults the partition; the retry finds it reopened.
            await a.EnqueueAsync("x", "payload");
            await EventuallyAsync(() => storage.Opens == Partitions + 1
                && a.Node.OwnedPartitions.Count == Partitions && a.Node.FaultedPartitions.Count == 0);
            Assert.False(storage.FailNextAppend);
        }
        finally
        {
            // Otherwise a failure would leave the node unable to stop.
            gate.SetResult();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ALeavingNodeSnapshotsAndReleasesEvenIfThatFails(bool fails)
    {
        var storage = new GatedStorage(_storage) { FailSnapshots = fails };
        var a = await StartNodeAsync("a", storage: storage);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
        await a.EnqueueAsync("x", "payload", DateTimeOffset.UtcNow.AddHours(1));

        await a.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(1, storage.SnapshotWrites);
        Assert.Empty(await _cluster.GetOwnersAsync(default));
    }

    [Fact]
    public async Task APartitionWhoseLeaseWasLostIsNotSnapshotted()
    {
        var storage = new GatedStorage(_storage);
        var store = new CuttableClusterStore(_cluster);
        await using var a = await StartNodeAsync("a", store, storage);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
        await a.EnqueueAsync("x", "payload", DateTimeOffset.UtcNow.AddHours(1));

        store.IsCut = true;
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 0);

        Assert.Equal(0, storage.SnapshotWrites);
    }

    [Fact]
    public async Task ALeavingNodeServesThePartitionsWaitingToClose()
    {
        var storage = new GatedStorage(_storage);
        var a = await StartNodeAsync("a", storage: storage, closes: 2);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
        var node = a.Node;
        var gate = new TaskCompletionSource();
        storage.CloseGate = gate;

        var shutdown = a.DisposeAsync().AsTask();
        try
        {
            await EventuallyAsync(() => node.OwnedPartitions.Count == Partitions - 2);
            await Task.Delay(500);

            Assert.Equal(Partitions - 2, node.OwnedPartitions.Count);
            var id = Enumerable.Range(0, 100).Select(i => $"task-{i}").First(node.Owns);
            Assert.True(await node.EnqueueAsync(id, default, DateTimeOffset.UtcNow.AddHours(1)));
        }
        finally
        {
            gate.SetResult();
        }

        await shutdown.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Empty(await _cluster.GetOwnersAsync(default));
    }

    [Theory]
    [InlineData(null, 50)]
    [InlineData("25", 25)]
    public async Task TheShutdownTimeoutIsConfigurable(string? setting, int seconds)
    {
        await using var host = await TestHost.StartAsync(
            setting is null ? [] : [$"--Rotor:ShutdownTimeoutSeconds={setting}"]);

        var options = host.Services.GetRequiredService<IOptions<HostOptions>>().Value;
        Assert.Equal(TimeSpan.FromSeconds(seconds), options.ShutdownTimeout);
    }

    [Fact]
    public async Task ALeavingNodeIsUnlistedAndStillForwardsWhileItHandsOver()
    {
        var storage = new GatedStorage(_storage);
        await using var a = await StartNodeAsync("a");
        var b = await StartNodeAsync("b", storage: storage);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        var id = Enumerable.Range(0, 100).Select(i => $"task-{i}").First(b.Node.Owns);
        await b.EnqueueAsync(id, "payload", DateTimeOffset.UtcNow.AddHours(1));
        var gate = new TaskCompletionSource();
        storage.CloseGate = gate;

        var shutdown = b.DisposeAsync().AsTask();
        await EventuallyAsync(() => b.Node.OwnedPartitions.Count == 0);
        var request = b.EnqueueAsync(id, "payload");
        var other = new ClusterNode("other", "http://other");
        Assert.Equal(["a", "other"], (await _cluster.HeartbeatAsync(other, TimeSpan.FromSeconds(2), default))
            .Select(n => n.Id).Order());
        await _cluster.RemoveNodeAsync(other.Id, default);
        await Task.Delay(500);
        Assert.False(request.IsCompleted);
        gate.SetResult();

        await request;
        await shutdown.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.True(a.Node.Owns(id));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ABatchInterruptedByAHandoffStillReportsEveryTaskItCreated(bool forwarded)
    {
        var storage = new GatedStorage(_storage);
        await using var a = await StartNodeAsync("a");
        await using var b = await StartNodeAsync(
            "b",
            storage: storage,
            settings:
            [
                "--Rotor:ChannelCapacity=1",
                "--Rotor:Durability:Mode=Immediate",
                "--Rotor:Durability:MaxBatchSize=1"
            ]);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        var partition = b.Node.OwnedPartitions[0];
        var ids = Enumerable.Range(0, 1000).Select(i => $"task-{i}")
            .Where(id => b.Node.PartitionFor(id) == partition).Take(20).ToArray();
        var gate = new TaskCompletionSource();
        storage.AppendGate = gate;

        var response = (forwarded ? a : b).Client.EnqueueAsync(new EnqueueRequest
        {
            Queue = QueueDefaults.Queue,
            Tasks =
            {
                ids.Select(id => new NewTask
                {
                    TaskId = id,
                    ScheduleAtUnixMs = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds()
                })
            }
        });
        await storage.AppendHeld.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Task.Delay(200);

        // Some tasks are in the closing partition's queue and the rest are still waiting to get in.
        var closing = b.Node.ClosePartitionAsync(partition);
        gate.SetResult();
        await closing;
        await b.Node.OpenPartitionAsync(new PartitionAssignment(partition, 2), default);

        Assert.Equal(Enumerable.Repeat(true, ids.Length), (await response).Created);
    }

    [Theory]
    [InlineData(null, "http", 8082)]
    [InlineData("http://0.0.0.0:9000", "http", 9000)]
    [InlineData("https://*:9443", "https", 9443)]
    public async Task AdvertisedAddressDefaultsToTheMachineNameAndInternalPort(string? url, string scheme, int port)
    {
        await using var app = Rotor.Host.RotorHost.Build(
        [
            "--Rotor:Cluster:Mode=Distributed",
            "--Rotor:Storage:Provider=AzureBlob",
            .. url is null ? Array.Empty<string>() : [$"--Kestrel:Endpoints:Internal:Url={url}"]
        ]);

        Assert.Equal(
            $"{scheme}://{Environment.MachineName}:{port}",
            app.Services.GetRequiredService<DistributedOptions>().Node.Address);
    }

    [AzuriteFact]
    public async Task HostsShareAzureBlobStorageAndHandOver()
    {
        string[] settings =
        [
            "--Rotor:Cluster:Mode=Distributed",
            "--Rotor:Cluster:LeaseDurationSeconds=15",
            "--Rotor:Storage:Provider=AzureBlob",
            $"--Rotor:Storage:ConnectionString={Azurite.ConnectionString}",
            $"--Rotor:Storage:Container=test-{Guid.NewGuid():N}"
        ];
        async Task<TestHost> StartAsync()
        {
            var address = $"http://127.0.0.1:{TestHost.FreePort()}";
            return await TestHost.StartAsync(
            [
                .. settings,
                $"--Kestrel:Endpoints:Internal:Url={address}",
                $"--Rotor:Cluster:AdvertisedAddress={address}"
            ]);
        }

        var a = await StartAsync();
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
        await a.EnqueueAsync("a", "payload", DateTimeOffset.UtcNow.AddHours(1));
        await using var b = await StartAsync();

        await a.DisposeAsync();
        await EventuallyAsync(() => b.Node.OwnedPartitions.Count == Partitions);

        Assert.Equal("payload", System.Text.Encoding.UTF8.GetString((await b.Node.GetAsync("a"))!.Payload.Span));
    }

    [MinioFact]
    public async Task PartitionsFailOverThroughTheS3ClusterStore()
    {
        var bucket = $"test-{Guid.NewGuid():N}";
        var storage = new S3Storage(Minio.Client(), bucket);
        var link = new CuttableClusterStore(new S3ClusterStore(Minio.Client(), bucket));
        await using var a = await StartNodeAsync("a", new S3ClusterStore(Minio.Client(), bucket), storage);
        await using var b = await StartNodeAsync("b", link, storage);
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);
        var id = Enumerable.Range(0, 100).Select(i => $"task-{i}").First(b.Node.Owns);
        await b.EnqueueAsync(id, "payload", DateTimeOffset.UtcNow.AddHours(1));

        link.IsCut = true;

        await EventuallyAsync(() => b.Node.OwnedPartitions.Count == 0 && a.Node.OwnedPartitions.Count == Partitions);
        Assert.Equal(TaskState.Scheduled, (await a.Node.GetAsync(id))!.State);
    }

    [MinioFact]
    public async Task HostsShareS3StorageAndHandOver()
    {
        string[] settings =
        [
            "--Rotor:Cluster:Mode=Distributed",
            "--Rotor:Cluster:LeaseDurationSeconds=15",
            "--Rotor:Storage:Provider=S3",
            .. Minio.Settings("Rotor:Storage", $"test-{Guid.NewGuid():N}")
        ];
        async Task<TestHost> StartAsync()
        {
            var address = $"http://127.0.0.1:{TestHost.FreePort()}";
            return await TestHost.StartAsync(
            [
                .. settings,
                $"--Kestrel:Endpoints:Internal:Url={address}",
                $"--Rotor:Cluster:AdvertisedAddress={address}"
            ]);
        }

        var a = await StartAsync();
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == Partitions);
        await a.EnqueueAsync("a", "payload", DateTimeOffset.UtcNow.AddHours(1));
        await using var b = await StartAsync();

        await a.DisposeAsync();
        await EventuallyAsync(() => b.Node.OwnedPartitions.Count == Partitions);

        Assert.Equal("payload", System.Text.Encoding.UTF8.GetString((await b.Node.GetAsync("a"))!.Payload.Span));
    }

    [Theory]
    [InlineData("S3", null, typeof(S3ClusterStore))]
    [InlineData("S3", "", typeof(S3ClusterStore))]
    [InlineData("AzureBlob", "  ", typeof(AzureBlobClusterStore))]
    [InlineData("S3", "AzureBlob", typeof(AzureBlobClusterStore))]
    [InlineData("AzureBlob", null, typeof(AzureBlobClusterStore))]
    [InlineData("AzureBlob", "s3", typeof(S3ClusterStore))]
    [InlineData("AzureBlob", "Kubernetes", typeof(KubernetesClusterStore))]
    [InlineData("S3", "kubernetes", typeof(KubernetesClusterStore))]
    public async Task TheClusterStoreDefaultsToTheStorageProvider(string storage, string? store, Type expected)
    {
        var kubeconfig = Path.GetTempFileName();
        await File.WriteAllTextAsync(kubeconfig, """
            apiVersion: v1
            kind: Config
            clusters: [{ name: test, cluster: { server: "http://127.0.0.1:1" } }]
            users: [{ name: test, user: { token: test } }]
            contexts: [{ name: test, context: { cluster: test, user: test } }]
            current-context: test
            """);
        await using var app = Rotor.Host.RotorHost.Build(
        [
            "--Rotor:Cluster:Mode=Distributed",
            $"--Rotor:Storage:Provider={storage}",
            "--Rotor:Storage:Region=eu-west-1",
            "--Rotor:Cluster:ConnectionString=UseDevelopmentStorage=true",
            $"--Rotor:Cluster:Kubeconfig={kubeconfig}",
            .. store is null ? Array.Empty<string>() : [$"--Rotor:Cluster:Store={store}"]
        ]);

        Assert.IsType(expected, app.Services.GetRequiredService<IClusterStore>());
        File.Delete(kubeconfig);
    }

    private async Task<TestHost> StartNodeAsync(
        string nodeId, IClusterStore? store = null, IRotorStorage? storage = null, int recoveries = 4,
        int closes = 4, params string[] settings)
    {
        var address = $"http://127.0.0.1:{TestHost.FreePort()}";
        var node = new ClusterNode(nodeId, address);
        return await TestHost.StartAsync(
            services =>
            {
                services.AddSingleton(storage ?? _storage);
                services.AddSingleton(store ?? _cluster);
                services.AddSingleton(new DistributedOptions
                {
                    Node = node,
                    LeaseDuration = TimeSpan.FromSeconds(2),
                    Interval = TimeSpan.FromMilliseconds(100),
                    MaxConcurrentRecoveries = recoveries,
                    MaxConcurrentCloses = closes
                });
            },
            null,
            [
                $"--Kestrel:Endpoints:Internal:Url={address}",
                "--Rotor:Cluster:Mode=Distributed",
                "--Rotor:Cluster:AdvertisedAddress=unused",
                "--Rotor:Storage:Provider=AzureBlob",
                .. settings
            ]);
    }

    private sealed class CuttableClusterStore(IClusterStore inner) : IClusterStore
    {
        public volatile bool IsCut;
        public volatile bool HangHeartbeats;

        public ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) =>
            inner.InitializeAsync(partitionCount, cancellationToken);

        public async ValueTask<IReadOnlyList<ClusterNode>> HeartbeatAsync(
            ClusterNode self, TimeSpan ttl, CancellationToken cancellationToken)
        {
            if (HangHeartbeats)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            return await Check().HeartbeatAsync(self, ttl, cancellationToken);
        }

        public ValueTask RemoveNodeAsync(string nodeId, CancellationToken cancellationToken) =>
            Check().RemoveNodeAsync(nodeId, cancellationToken);

        public ValueTask<IReadOnlyDictionary<int, ClusterNode>> GetOwnersAsync(CancellationToken cancellationToken) =>
            Check().GetOwnersAsync(cancellationToken);

        public async ValueTask<IPartitionLease?> TryAcquireAsync(
            int partitionId, ClusterNode owner, TimeSpan duration, CancellationToken cancellationToken) =>
            await Check().TryAcquireAsync(partitionId, owner, duration, cancellationToken) is { } lease
                ? new Lease(this, lease)
                : null;

        private IClusterStore Check() => IsCut ? throw new IOException("The cluster store is unreachable.") : inner;

        private sealed class Lease(CuttableClusterStore store, IPartitionLease inner) : IPartitionLease
        {
            public long Epoch => inner.Epoch;

            public ValueTask<bool> RenewAsync(CancellationToken cancellationToken)
            {
                store.Check();
                return inner.RenewAsync(cancellationToken);
            }

            public ValueTask ReleaseAsync(CancellationToken cancellationToken)
            {
                store.Check();
                return inner.ReleaseAsync(cancellationToken);
            }
        }
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The cluster did not reach the expected state.");
            await Task.Delay(20);
        }
    }
}
