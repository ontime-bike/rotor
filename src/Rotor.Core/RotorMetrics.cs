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
        "rotor.snapshot.duration_ms", [50, 100, 250, 500, 1000, 2500, 5000, 10000, 20000, 30000, 60000, 120_000, 300_000, 600_000]);

    private static readonly double[] SnapshotSizeBuckets =
        [1024, 16_384, 262_144, 1_048_576, 4_194_304, 8_388_608, 16_777_216, 33_554_432, 67_108_864,
            134_217_728, 268_435_456, 1_073_741_824];

    internal static readonly Histogram<double> SnapshotSize =
        Histogram("rotor.snapshot.size_bytes", SnapshotSizeBuckets);

    internal static readonly Histogram<double> SnapshotUncompressedSize =
        Histogram("rotor.snapshot.uncompressed_size_bytes", SnapshotSizeBuckets);

    internal static readonly Histogram<double> RecoveryDuration = Histogram(
        "rotor.partition.recovery_duration_ms",
        [50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 120_000, 300_000, 600_000]);

    internal static readonly Histogram<double> RecoveryPhaseDuration = Histogram(
        "rotor.partition.recovery_phase_duration_ms",
        [10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 120_000, 300_000, 600_000]);

    internal static readonly Histogram<double> RecoveryWalRecords = Histogram(
        "rotor.partition.recovery_wal_records",
        [0, 10, 100, 1000, 10_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000]);

    private static readonly Counter<long> Transitions = Meter.CreateCounter<long>("rotor.partition.transitions");

    private static readonly Counter<long> LeaseOperations =
        Meter.CreateCounter<long>("rotor.cluster.lease_operations");

    private static readonly Histogram<double> LeaseOperationDuration = Histogram(
        "rotor.cluster.lease_operation_duration_ms",
        [1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000]);

    internal static readonly ConcurrentDictionary<RotorNode, byte> Nodes = new();

    internal static readonly ConcurrentDictionary<PartitionEngine, byte> Partitions = new();

    static RotorMetrics()
    {
        Meter.CreateObservableGauge("rotor.partition.scheduled", () => Observe(q => q.Scheduled));
        Meter.CreateObservableGauge("rotor.partition.in_flight", () => Observe(q => q.InFlight));
        Meter.CreateObservableGauge("rotor.partitions", ObserveStates);
    }

    /// <summary>A partition was <c>acquired</c>, <c>released</c>, <c>lost</c> or <c>faulted</c>.</summary>
    public static void PartitionTransition(string transition, long count = 1) =>
        Transitions.Add(count, new KeyValuePair<string, object?>("event", transition));

    /// <summary>Makes a series of the lease operations start at zero.</summary>
    public static void DeclareLeaseOperation(string operation, string result) =>
        LeaseOperations.Add(0, new("op", operation), new("result", result));

    public static void LeaseOperation(string operation, string result, TimeSpan duration)
    {
        LeaseOperations.Add(1, new("op", operation), new("result", result));
        LeaseOperationDuration.Record(duration.TotalMilliseconds, new KeyValuePair<string, object?>("op", operation));
    }

    internal static void CountSnapshot(string reason, bool ok, long count = 1) =>
        Snapshots.Add(count, new("reason", reason), new("result", ok ? "ok" : "error"));

    public static KeyValuePair<string, object?> QueueTag(string queue) => new("queue", queue);

    private static IEnumerable<Measurement<int>> Observe(Func<(string Queue, int Scheduled, int InFlight), int> value) =>
        Partitions.Keys.SelectMany(p => p.QueueGauges.Select(q => new Measurement<int>(
            value(q), new KeyValuePair<string, object?>("partition", p.PartitionId), QueueTag(q.Queue))));

    private static IEnumerable<Measurement<int>> ObserveStates()
    {
        var counts = Nodes.Keys.Select(node => node.PartitionStates).ToArray();
        return
        [
            State("open", counts.Sum(c => c.Open)),
            State("opening", counts.Sum(c => c.Opening)),
            State("closing", counts.Sum(c => c.Closing)),
            State("faulted", counts.Sum(c => c.Faulted))
        ];

        static Measurement<int> State(string state, int count) =>
            new(count, new KeyValuePair<string, object?>("state", state));
    }

    private static Histogram<double> Histogram(string name, double[] buckets) =>
        Meter.CreateHistogram(name, advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = buckets });
}
