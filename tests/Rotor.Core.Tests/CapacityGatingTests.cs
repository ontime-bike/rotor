using System.Threading.Channels;
using Rotor.Core.Dispatch;
using Rotor.Storage.Memory;

namespace Rotor.Core.Tests;

public sealed class CapacityGatingTests
{
    [Fact]
    public async Task NothingIsLeasedOrLoggedWithoutRoom()
    {
        var clock = TestNode.Clock();
        var dispatcher = new LimitedDispatcher();
        var storage = new FaultyStorage(new MemoryStorage());
        await using var node = await TestNode.StartAsync(storage, dispatcher, clock, TestNode.Options());
        await node.EnqueueAsync("a", new byte[1], TestNode.Start);
        var appends = storage.Appends;

        await node.AdvanceAsync(clock, TimeSpan.FromMinutes(5));

        Assert.Equal(new PartitionStats(1, 0), await node.GetStatsAsync());
        Assert.Equal(1, (await node.GetAsync("a"))!.Version);
        Assert.Equal(appends, storage.Appends);
        Assert.Equal(1, dispatcher.Requests);
    }

    [Fact]
    public async Task OnlyAsManyTasksAsThereIsRoomForAreLeasedOldestFirst()
    {
        var clock = TestNode.Clock();
        var dispatcher = new LimitedDispatcher();
        await using var node = await TestNode.StartAsync(new MemoryStorage(), dispatcher, clock, TestNode.Options());
        await node.EnqueueAsync("newer", new byte[1], TestNode.Start);
        await node.EnqueueAsync("older", new byte[1], TestNode.Start.AddSeconds(-1));

        dispatcher.Grant(1);
        Assert.Equal("older", (await dispatcher.Inner.NextAsync()).TaskId);
        Assert.Equal(new PartitionStats(1, 1), await node.GetStatsAsync());

        dispatcher.Grant(5);
        Assert.Equal("newer", (await dispatcher.Inner.NextAsync()).TaskId);
        await node.GetStatsAsync();
        Assert.Equal(4, dispatcher.Unreserved);
    }

    [Fact]
    public async Task RoomReservedForATaskThatIsGoneIsReturned()
    {
        var dispatcher = new LimitedDispatcher();
        await using var node = await TestNode.StartAsync(
            new MemoryStorage(), dispatcher, TestNode.Clock(), TestNode.Options());
        await node.EnqueueAsync("a", new byte[1], TestNode.Start);
        await node.DeleteAsync("a", 1);

        dispatcher.Grant(3);

        // The partition hears of the grant on another thread, so no command can be ordered after it.
        Assert.True(SpinWait.SpinUntil(() => dispatcher.Unreserved == 3, TimeSpan.FromSeconds(10)));
        Assert.True(dispatcher.Inner.IsEmpty);
    }

    /// <summary>Has no room until a test grants it to the oldest request.</summary>
    private sealed class LimitedDispatcher : ITaskDispatcher
    {
        private readonly Channel<TaskCompletionSource<int>> _requests = Channel.CreateUnbounded<TaskCompletionSource<int>>();
        private int _requested;
        private int _unreserved;

        public RecordingDispatcher Inner { get; } = new();

        public int Requests => _requested;

        public int Unreserved => _unreserved;

        public async ValueTask<int> ReserveAsync(string queue, int max, CancellationToken cancellationToken)
        {
            var request = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            Interlocked.Increment(ref _requested);
            _requests.Writer.TryWrite(request);
            return await request.Task.WaitAsync(cancellationToken);
        }

        public void Unreserve(string queue, int count) => Interlocked.Add(ref _unreserved, count);

        public void Grant(int count)
        {
            Assert.True(SpinWait.SpinUntil(() => _requests.Reader.Count > 0, TimeSpan.FromSeconds(10)));
            _requests.Reader.TryRead(out var request);
            request!.SetResult(count);
        }

        public ValueTask DispatchAsync(
            string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken) =>
            Inner.DispatchAsync(queue, batch, cancellationToken);
    }
}
