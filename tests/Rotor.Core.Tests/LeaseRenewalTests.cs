using Rotor.Storage.Memory;

namespace Rotor.Core.Tests;

public sealed class LeaseRenewalTests
{
    [Fact]
    public async Task RenewedTaskIsNotRedeliveredUntilRenewalsStop()
    {
        var clock = TestNode.Clock();
        var dispatcher = new RecordingDispatcher();
        await using var node = await TestNode.StartAsync(new MemoryStorage(), dispatcher, clock, TestNode.Options());
        await node.EnqueueAsync("a", new byte[1], TestNode.Start);
        var first = await dispatcher.NextAsync();

        for (var i = 0; i < 10; i++)
        {
            await node.AdvanceAsync(clock, TimeSpan.FromSeconds(20));
            var renewal = await node.RenewLeaseAsync("a", first.Version);
            Assert.Equal(RescheduleResult.Accepted, renewal.Result);
            Assert.Equal(clock.GetUtcNow().ToUnixTimeMilliseconds() + 30_000, renewal.LeaseExpiresAtUnixMs);
        }

        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(29));
        Assert.True(dispatcher.IsEmpty);

        await node.AdvanceAsync(clock, TimeSpan.FromSeconds(2));

        Assert.Equal(first.Version + 1, (await dispatcher.NextAsync()).Version);
        Assert.Equal(
            new LeaseRenewal(RescheduleResult.VersionMismatch), await node.RenewLeaseAsync("a", first.Version));
    }

    [Fact]
    public async Task OnlyInFlightTasksCanBeRenewed()
    {
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());
        await node.EnqueueAsync("later", new byte[1], TestNode.Start.AddHours(1));

        Assert.Equal(RescheduleResult.NotInFlight, (await node.RenewLeaseAsync("later", 1)).Result);
        Assert.Equal(RescheduleResult.NotFound, (await node.RenewLeaseAsync("missing", 1)).Result);
    }

    [Theory]
    [InlineData(DurabilityMode.Immediate)]
    [InlineData(DurabilityMode.CommitWindow)]
    public async Task RenewalSurvivesRestart(DurabilityMode mode)
    {
        using var directory = new TempDirectory();
        var clock = TestNode.Clock();
        var dispatcher = new RecordingDispatcher();
        long? expiresAt;
        await using (var node = await TestNode.StartAsync(
            new Rotor.Storage.FileSystem.FileSystemStorage(directory.Path), dispatcher, clock, TestNode.Options(mode)))
        {
            await node.EnqueueAsync("a", new byte[1], TestNode.Start);
            var task = await dispatcher.NextAsync();
            await node.AdvanceAsync(clock, TimeSpan.FromSeconds(20));
            expiresAt = (await node.RenewLeaseAsync("a", task.Version)).LeaseExpiresAtUnixMs;
        }

        await using var restarted = await TestNode.StartAsync(
            new Rotor.Storage.FileSystem.FileSystemStorage(directory.Path), dispatcher, clock, TestNode.Options(mode));
        await restarted.AdvanceAsync(clock, TimeSpan.FromSeconds(20));

        Assert.Equal(expiresAt, (await restarted.GetAsync("a"))!.LeaseExpiresAtUnixMs);
        Assert.True(dispatcher.IsEmpty);
    }
}
