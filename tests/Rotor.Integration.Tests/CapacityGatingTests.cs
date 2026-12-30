using Rotor.Core;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Integration.Tests;

public sealed class CapacityGatingTests
{
    [Fact]
    public async Task TasksWaitUnleasedUntilAConsumerConnects()
    {
        await using var host = await TestHost.StartAsync("--Rotor:DefaultLeaseDurationMs=300");
        await host.EnqueueAsync("a", "a");
        await Task.Delay(TimeSpan.FromSeconds(1));
        Assert.Equal(new PartitionStats(1, 0), await host.Node.GetStatsAsync());

        using var consumer = await TestConsumer.SubscribeAsync(host);

        Assert.Equal(1, (await consumer.NextTaskAsync()).Version);
    }

    [Fact]
    public async Task FullConsumerHoldsBackLeasesUntilItAcknowledges()
    {
        await using var host = await TestHost.StartAsync();
        using var consumer = await TestConsumer.SubscribeAsync(host, maxInFlight: 2);
        for (var i = 0; i < 20; i++)
        {
            await host.EnqueueAsync($"{i}", "x");
        }

        var first = await consumer.NextTaskAsync();
        await consumer.NextTaskAsync();
        Assert.True(await consumer.IsIdleAsync(TimeSpan.FromMilliseconds(300)));
        Assert.Equal(new PartitionStats(18, 2), await host.Node.GetStatsAsync());

        await consumer.SendAsync(TestConsumer.Complete(first));
        Assert.Equal(1, (await consumer.NextTaskAsync()).Version);
        Assert.Equal(new PartitionStats(17, 2), await host.Node.GetStatsAsync());
    }

    [Fact]
    public async Task CompetingConsumersShareTasksAccordingToTheirPace()
    {
        await using var host = await TestHost.StartAsync();
        using var slow = await TestConsumer.SubscribeAsync(host, maxInFlight: 1);
        using var fast = await TestConsumer.SubscribeAsync(host, maxInFlight: 1);
        for (var i = 0; i < 10; i++)
        {
            await host.EnqueueAsync($"{i}", "x");
        }

        var held = await slow.NextTaskAsync();
        var processed = new HashSet<string>();
        for (var i = 0; i < 9; i++)
        {
            var task = await fast.NextTaskAsync();
            processed.Add(task.TaskId);
            Assert.Equal(AckStatus.Accepted, await fast.AckAsync(TestConsumer.Complete(task)));
        }

        Assert.Equal(9, processed.Count);
        Assert.DoesNotContain(held.TaskId, processed);
    }
}
