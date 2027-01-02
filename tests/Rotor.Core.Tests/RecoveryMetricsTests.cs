using System.Diagnostics.Metrics;
using Rotor.Storage.FileSystem;

namespace Rotor.Core.Tests;

public sealed class RecoveryMetricsTests
{
    [Theory]
    [InlineData(false, 3)]
    [InlineData(true, 0)]
    public async Task RecoveryPhasesAndReplayedRecordsAreMeasured(bool snapshotted, int records)
    {
        using var directory = new TempDirectory();
        var storage = new FaultyStorage(new FileSystemStorage(directory.Path)) { FailSnapshots = !snapshotted };
        await using (var first = await TestNode.StartAsync(storage, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options()))
        {
            for (var i = 0; i < 3; i++)
            {
                await first.EnqueueAsync($"task-{i}", new byte[10], TestNode.Start.AddHours(1));
            }
        }

        // The meter is shared with the tests running alongside, so only what this test's recovery records is kept.
        var current = new AsyncLocal<bool> { Value = true };
        var phases = new List<string?>();
        var replayed = new List<double>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == RotorMetrics.MeterName && instrument.Name.StartsWith("rotor.partition.recovery_", StringComparison.Ordinal))
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
        {
            if (!current.Value)
            {
                return;
            }

            if (instrument.Name == "rotor.partition.recovery_phase_duration_ms")
            {
                phases.Add((string?)tags[0].Value);
            }
            else if (instrument.Name == "rotor.partition.recovery_wal_records")
            {
                replayed.Add(value);
            }
        });
        listener.Start();

        await using var second = await TestNode.StartAsync(storage, new RecordingDispatcher(), TestNode.Clock(), TestNode.Options());

        Assert.Equal(["snapshot", "wal"], phases);
        Assert.Equal([records], replayed);
    }
}
