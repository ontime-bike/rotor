using Rotor.Core.Engine;

namespace Rotor.Integration.Tests;

public sealed class SnapshotStaggerTests
{
    [Fact]
    public void EachPartitionHasItsOwnFirstSnapshotDeadlineWithinTheInterval()
    {
        var delays = Enumerable.Range(0, 64)
            .Select(p => PartitionEngine.FirstSnapshotDelayMs(p, 600_000))
            .Order()
            .ToArray();

        Assert.All(delays, delay => Assert.InRange(delay, 300_000, 600_000));
        Assert.All(delays.Zip(delays.Skip(1)), pair => Assert.True(pair.Second - pair.First >= 1000));
    }
}
