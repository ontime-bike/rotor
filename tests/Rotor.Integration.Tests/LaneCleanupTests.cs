using Microsoft.Extensions.Time.Testing;
using Rotor.Transport.Grpc;

namespace Rotor.Integration.Tests;

public sealed class LaneCleanupTests
{
    [Fact]
    public async Task LanesWithoutConsumersOrReservationsAreRemoved()
    {
        var time = new FakeTimeProvider();
        using var dispatcher = new GrpcTaskDispatcher(time);

        var session = dispatcher.Register("consumed", "test", maxInFlight: 1);
        var reserved = await dispatcher.ReserveAsync("consumed", 1, default);
        using var cancel = new CancellationTokenSource();
        var waiting = dispatcher.ReserveAsync("unconsumed", 1, cancel.Token).AsTask();
        dispatcher.Unregister(session);

        time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(2, dispatcher.LaneCount);

        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        dispatcher.Unreserve("consumed", reserved);
        time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(0, dispatcher.LaneCount);

        dispatcher.Register("consumed", "test", maxInFlight: 1);
        Assert.Equal(1, await dispatcher.ReserveAsync("consumed", 1, default));
    }
}
