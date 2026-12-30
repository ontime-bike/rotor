using Rotor.Core;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Integration.Tests;

public sealed class LeaseRenewalTests
{
    private const string ShortLease = "--Rotor:DefaultLeaseDurationMs=1000";

    [Fact]
    public async Task HeartbeatsKeepTheTaskAndItsCapacityUntilTheyStop()
    {
        await using var host = await TestHost.StartAsync(ShortLease);
        using var consumer = await TestConsumer.SubscribeAsync(host, maxInFlight: 1);
        await host.EnqueueAsync("long", "x");
        var task = await consumer.NextTaskAsync();
        await host.EnqueueAsync("next", "x");

        for (var i = 0; i < 12; i++)
        {
            Assert.True(await consumer.IsIdleAsync(TimeSpan.FromMilliseconds(200)));
            var result = await consumer.HeartbeatAsync(task);
            Assert.Equal(AckStatus.Accepted, result.Status);
            Assert.True(result.LeaseExpiresAtUnixMs > task.LeaseExpiresAtUnixMs);
        }

        Assert.Equal(new PartitionStats(1, 1), await host.Node.GetStatsAsync());
        Assert.Equal(task.Version, (await host.Node.GetAsync("long"))!.Version);

        // Without heartbeats the lease expires, which frees the consumer's only slot.
        var first = await consumer.NextTaskAsync();
        Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Complete(first)));
        var second = await consumer.NextTaskAsync();
        Assert.Equal(["long", "next"], new[] { first.TaskId, second.TaskId }.Order());
        Assert.Equal(task.Version + 1, first.TaskId == "long" ? first.Version : second.Version);
        Assert.Equal(AckStatus.VersionMismatch, (await consumer.HeartbeatAsync(task)).Status);
    }

    [Fact]
    public async Task HeartbeatAfterReconnectCountsAgainstTheNewStream()
    {
        await using var host = await TestHost.StartAsync(ShortLease);
        await host.EnqueueAsync("long", "x");
        TaskDelivery task;
        using (var lost = await TestConsumer.SubscribeAsync(host, maxInFlight: 1))
        {
            task = await lost.NextTaskAsync();
            await lost.CompleteAsync();
        }

        using var consumer = await TestConsumer.SubscribeAsync(host, maxInFlight: 1);
        Assert.Equal(AckStatus.Accepted, (await consumer.HeartbeatAsync(task)).Status);
        await host.EnqueueAsync("next", "x");

        Assert.True(await consumer.IsIdleAsync(TimeSpan.FromMilliseconds(300)));
        Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Complete(task)));
        Assert.Equal("next", (await consumer.NextTaskAsync()).TaskId);
    }

    [Fact]
    public async Task HeartbeatSentJustBeforeTheAckDoesNotKeepCapacity()
    {
        await using var host = await TestHost.StartAsync();
        using var consumer = await TestConsumer.SubscribeAsync(host, maxInFlight: 1);
        for (var i = 0; i < 50; i++)
        {
            await host.EnqueueAsync($"{i}", "x");
        }

        // With the default 30 s lease, a slot left held would time the test out.
        for (var i = 0; i < 50; i++)
        {
            var task = await consumer.NextTaskAsync();
            await consumer.SendAsync(TestConsumer.HeartbeatFor(task));
            await consumer.SendAsync(TestConsumer.Complete(task));
        }
    }
}
