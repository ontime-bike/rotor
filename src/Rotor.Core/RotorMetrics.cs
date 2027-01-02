using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Rotor.Core.Engine;

namespace Rotor.Core;

public static class RotorMetrics
{
    public const string MeterName = "Rotor";

    public static readonly Meter Meter = new(MeterName);

    internal static readonly Counter<long> Enqueued = Meter.CreateCounter<long>("rotor.tasks.enqueued");
    internal static readonly Counter<long> Dispatched = Meter.CreateCounter<long>("rotor.tasks.dispatched");
    internal static readonly Counter<long> Rescheduled = Meter.CreateCounter<long>("rotor.tasks.rescheduled");
    internal static readonly Counter<long> RescheduleRejected = Meter.CreateCounter<long>("rotor.tasks.reschedule_rejected");
    internal static readonly Counter<long> LeaseExpired = Meter.CreateCounter<long>("rotor.tasks.lease_expired");

    internal static readonly Histogram<double> DispatchLag = Histogram(
        "rotor.dispatch.lag_ms",
        [1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000,
            120_000, 300_000, 600_000, 1_800_000, 3_600_000]);

    internal static readonly Histogram<double> WalFlushDuration = Histogram(
        "rotor.wal.flush_duration_ms", [0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 1000]);

    internal static readonly Histogram<double> WalBatchSize = Histogram(
        "rotor.wal.batch_size", [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500]);

    internal static readonly Counter<long> Snapshots = Meter.CreateCounter<long>("rotor.snapshots");

    internal static readonly Histogram<double> SnapshotDuration = Histogram(
        "rotor.snapshot.duration_ms", [50, 100, 250, 500, 1000, 2500, 5000, 10000, 20000, 30000, 60000]);

    internal static readonly Histogram<double> SnapshotSize = Histogram(
        "rotor.snapshot.size_bytes",
        [1024, 16_384, 262_144, 1_048_576, 4_194_304, 8_388_608, 16_777_216, 33_554_432, 67_108_864,
            134_217_728, 268_435_456, 1_073_741_824]);

    internal static readonly ConcurrentDictionary<PartitionEngine, byte> Partitions = new();

    static RotorMetrics()
    {
        Meter.CreateObservableGauge("rotor.partition.scheduled", () => Observe(q => q.Scheduled));
        Meter.CreateObservableGauge("rotor.partition.in_flight", () => Observe(q => q.InFlight));
    }

    internal static void CountSnapshot(string reason, bool ok, long count = 1) =>
        Snapshots.Add(count, new("reason", reason), new("result", ok ? "ok" : "error"));

    public static KeyValuePair<string, object?> QueueTag(string queue) => new("queue", queue);

    private static IEnumerable<Measurement<int>> Observe(Func<(string Queue, int Scheduled, int InFlight), int> value) =>
        Partitions.Keys.SelectMany(p => p.QueueGauges.Select(q => new Measurement<int>(
            value(q), new KeyValuePair<string, object?>("partition", p.PartitionId), QueueTag(q.Queue))));

    private static Histogram<double> Histogram(string name, double[] buckets) =>
        Meter.CreateHistogram(name, advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = buckets });
}
