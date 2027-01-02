using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Security.Cryptography;
using Rotor.Core.Engine;
using Rotor.Storage.FileSystem;

namespace Rotor.Core.Tests;

public sealed class SnapshotMetricsTests
{
    [Theory]
    [InlineData("periodic", false)]
    [InlineData("periodic", true)]
    [InlineData("close", false)]
    [InlineData("close", true)]
    public async Task SnapshotsAreMeasured(string reason, bool fails)
    {
        using var recorded = new Recorded();
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path)) { FailSnapshots = fails };
        var options = TestNode.Options(snapshotOps: reason == "periodic" ? 1 : 50_000);

        var node = await TestNode.StartAsync(storage, new RecordingDispatcher(), TestNode.Clock(), options);
        await node.EnqueueAsync("a", RandomNumberGenerator.GetBytes(100), TestNode.Start.AddHours(1));
        if (reason == "periodic")
        {
            await recorded.WaitForAsync("rotor.snapshots", reason);
        }

        // A failed periodic snapshot faults the partition, which disposing reports.
        if (reason == "periodic" && fails)
        {
            await Assert.ThrowsAsync<PartitionFaultedException>(async () => await node.DisposeAsync());
        }
        else
        {
            await node.DisposeAsync();
        }

        var result = fails ? "error" : "ok";
        Assert.Contains(recorded.All, m => m.Name == "rotor.snapshots" && m.Reason == reason && m.Result == result && m.Value > 0);
        Assert.Contains(recorded.All, m => m.Name == "rotor.snapshot.duration_ms" && m.Reason == reason && m.Result == result);
        Assert.Equal(!fails, recorded.All.Any(m => m.Name == "rotor.snapshot.size_bytes" && m.Reason == reason && m.Value > 100));
        Assert.Equal(!fails, recorded.All.Any(m => m.Name == "rotor.snapshot.uncompressed_size_bytes" && m.Reason == reason && m.Value > 100));
    }

    // The meter is shared with the tests running alongside, so only what this test's own calls record is kept.
    private sealed class Recorded : IDisposable
    {
        private static readonly AsyncLocal<Recorded?> Current = new();

        private readonly MeterListener _listener = new();

        public ConcurrentQueue<(string Name, string? Reason, string? Result, double Value)> All { get; } = new();

        public Recorded()
        {
            Current.Value = this;
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == RotorMetrics.MeterName && instrument.Name.StartsWith("rotor.snapshot", StringComparison.Ordinal))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Add(instrument, value, tags));
            _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Add(instrument, value, tags));
            _listener.Start();
        }

        public async Task WaitForAsync(string name, string reason)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (!All.Any(m => m.Name == name && m.Reason == reason && m.Value > 0))
            {
                await Task.Delay(10, timeout.Token);
            }
        }

        public void Dispose() => _listener.Dispose();

        private void Add(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            if (Current.Value != this)
            {
                return;
            }

            string? reason = null, result = null;
            foreach (var tag in tags)
            {
                reason = tag.Key == "reason" ? (string?)tag.Value : reason;
                result = tag.Key == "result" ? (string?)tag.Value : result;
            }

            All.Enqueue((instrument.Name, reason, result, value));
        }
    }
}
