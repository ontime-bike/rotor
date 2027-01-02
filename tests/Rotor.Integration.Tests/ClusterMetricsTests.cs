using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging.Abstractions;
using Rotor.Cluster.Distributed;
using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Core.Dispatch;

namespace Rotor.Integration.Tests;

public sealed class ClusterMetricsTests
{
    private readonly SharedStorage _storage = new();

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RecoveriesAndPartitionStatesAreMeasured(bool fails)
    {
        using var recorded = new Recorded();
        var storage = new GatedStorage(_storage)
        {
            OpenGate = new TaskCompletionSource(),
            UnopenablePartition = fails ? 0 : null
        };
        await using var node = await RotorNode.StartAsync(
            new RotorOptions { PartitionCount = 1 }, storage, new Unassigned(), new IdleDispatcher());

        var opening = node.OpenPartitionAsync(new PartitionAssignment(0, 1), default);
        if (!fails)
        {
            await EventuallyAsync(() => node.PartitionStates == (0, 1, 0, 0));
        }

        storage.OpenGate.SetResult();
        if (fails)
        {
            await Assert.ThrowsAnyAsync<Exception>(() => opening);
        }
        else
        {
            await opening;
        }

        Assert.Equal((fails ? 0 : 1, 0, 0, 0), node.PartitionStates);
        Assert.Contains(
            recorded.All, m => m.Name == "rotor.partition.recovery_duration_ms" && m.Tags == $"result={(fails ? "error" : "ok")}");

        recorded.Observe();
        foreach (var state in (string[])["open", "opening", "closing", "faulted"])
        {
            Assert.Contains(recorded.All, m => m.Name == "rotor.partitions" && m.Tags == $"state={state}");
        }
    }

    [Fact]
    public async Task LeaseOperationsAndTransitionsAreMeasured()
    {
        using var recorded = new Recorded();
        var cluster = new InMemoryClusterStore(TimeProvider.System);
        var options = new DistributedOptions
        {
            Node = new ClusterNode("a", "http://a"),
            LeaseDuration = TimeSpan.FromSeconds(2),
            Interval = TimeSpan.FromMilliseconds(50)
        };
        var coordinator = new DistributedCoordinator(
            cluster, options, TimeProvider.System, NullLogger<DistributedCoordinator>.Instance);

        using var stop = new CancellationTokenSource();
        var running = coordinator.RunAsync(new Host(), 1, stop.Token);
        await EventuallyAsync(() => recorded.Count("rotor.cluster.lease_operations", "op=renew,result=ok") > 0);
        await stop.CancelAsync();
        await running;

        foreach (var operation in (string[])["acquire", "renew", "release"])
        {
            Assert.True(recorded.Count("rotor.cluster.lease_operations", $"op={operation},result=ok") > 0);
            Assert.Contains(
                recorded.All,
                m => m.Name == "rotor.cluster.lease_operation_duration_ms" && m.Tags == $"op={operation}");
        }

        Assert.Equal(1, recorded.Count("rotor.partition.transitions", "event=acquired"));
        Assert.Equal(1, recorded.Count("rotor.partition.transitions", "event=released"));
        Assert.Equal(0, recorded.Count("rotor.partition.transitions", "event=lost"));
    }

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (!condition())
        {
            await Task.Delay(20, timeout.Token);
        }
    }

    private sealed class Unassigned : IPartitionCoordinator
    {
        public ValueTask<IReadOnlyList<PartitionAssignment>> AcquireAsync(
            int partitionCount, CancellationToken cancellationToken) =>
            ValueTask.FromResult<IReadOnlyList<PartitionAssignment>>([]);
    }

    private sealed class IdleDispatcher : ITaskDispatcher
    {
        public ValueTask DispatchAsync(string queue, IReadOnlyList<TaskDispatch> tasks, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class Host : IPartitionHost
    {
        public IReadOnlyList<int> FaultedPartitions => [];

        public Task OpenPartitionAsync(PartitionAssignment assignment, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task ClosePartitionAsync(int partitionId, bool snapshot) => Task.CompletedTask;
    }

    // The meter is shared with the tests running alongside, so only what this test's own calls record is kept.
    private sealed class Recorded : IDisposable
    {
        private static readonly AsyncLocal<Recorded?> Current = new();

        private readonly MeterListener _listener = new();

        public ConcurrentQueue<(string Name, string Tags, double Value)> All { get; } = new();

        public Recorded()
        {
            Current.Value = this;
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == RotorMetrics.MeterName)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) => Add(instrument, value, tags));
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Add(instrument, value, tags));
            _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Add(instrument, value, tags));
            _listener.Start();
        }

        public double Count(string name, string tags) => All.Where(m => m.Name == name && m.Tags == tags).Sum(m => m.Value);

        public void Observe() => _listener.RecordObservableInstruments();

        public void Dispose() => _listener.Dispose();

        private void Add(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            if (Current.Value == this)
            {
                All.Enqueue((instrument.Name, string.Join(",", tags.ToArray().Select(t => $"{t.Key}={t.Value}")), value));
            }
        }
    }
}
