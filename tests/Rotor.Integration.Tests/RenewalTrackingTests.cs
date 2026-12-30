using Microsoft.Extensions.Time.Testing;
using Rotor.Core;
using Rotor.Core.Dispatch;
using Rotor.Transport.Grpc;

namespace Rotor.Integration.Tests;

public sealed class RenewalTrackingTests : IDisposable
{
    private readonly FakeTimeProvider _time = new();
    private readonly GrpcTaskDispatcher _dispatcher;
    private readonly ConsumerSession _session;

    public RenewalTrackingTests()
    {
        _dispatcher = new GrpcTaskDispatcher(_time);
        _session = _dispatcher.Register(QueueDefaults.Queue, "test", maxInFlight: 1);
    }

    private long Now => _time.GetUtcNow().ToUnixTimeMilliseconds();

    public void Dispose() => _dispatcher.Dispose();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ExpiredRenewalsLeaveNothingBehind(bool outcomeKnown)
    {
        await DeliverAsync("a");
        _dispatcher.BeginRenew(_session, "a", 1);
        _dispatcher.BeginRenew(_session, "a", 1);
        for (var i = 0; i < 2; i++)
        {
            _dispatcher.CompleteRenew(
                _session, "a", 1, outcomeKnown ? new LeaseRenewal(RescheduleResult.Accepted, Now + 30_000) : null);
        }

        _time.Advance(TimeSpan.FromSeconds(31));
        await DeliverAsync("b");

        Assert.Empty(_session.Renewing);
        Assert.Equal(("b", 1L), Assert.Single(_session.Outstanding).Key);
    }

    [Theory]
    [InlineData(RescheduleResult.Accepted)]
    [InlineData(RescheduleResult.VersionMismatch)]
    [InlineData(null)]
    public async Task PendingHeartbeatKeepsCapacityPastTheOriginalExpiry(RescheduleResult? result)
    {
        await DeliverAsync("a");
        _dispatcher.BeginRenew(_session, "a", 1);
        _time.Advance(TimeSpan.FromSeconds(31));

        var next = DeliverAsync("b", leaseMs: 120_000);
        Assert.False(next.IsCompleted);
        Assert.Equal(0, _session.Capacity(Now));

        _dispatcher.CompleteRenew(
            _session,
            "a",
            1,
            result is { } r ? new LeaseRenewal(r, r == RescheduleResult.Accepted ? Now + 30_000 : null) : null);

        if (result == RescheduleResult.Accepted)
        {
            Assert.False(next.IsCompleted);
            _time.Advance(TimeSpan.FromSeconds(31));
        }

        await next.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Empty(_session.Renewing);
    }

    private async Task DeliverAsync(string taskId, long leaseMs = 30_000)
    {
        await _dispatcher.DispatchAsync(
            QueueDefaults.Queue, [new TaskDispatch(taskId, new byte[1], 0, 1, Now + leaseMs)], CancellationToken.None);
        Assert.True(_session.Responses.Reader.TryRead(out var item));
        Assert.True(_dispatcher.TryStartSending(_session, item.Task!));
    }
}
