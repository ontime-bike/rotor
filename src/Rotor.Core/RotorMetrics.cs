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

    internal static readonly ConcurrentDictionary<PartitionEngine, byte> Partitions = new();

    static RotorMetrics()
    {
        Meter.CreateObservableGauge("rotor.partition.scheduled", () => Observe(q => q.Scheduled));
        Meter.CreateObservableGauge("rotor.partition.in_flight", () => Observe(q => q.InFlight));
    }

    public static KeyValuePair<string, object?> QueueTag(string queue) => new("queue", queue);

    private static IEnumerable<Measurement<int>> Observe(Func<(string Queue, int Scheduled, int InFlight), int> value) =>
        Partitions.Keys.SelectMany(p => p.QueueGauges.Select(q => new Measurement<int>(
            value(q), new KeyValuePair<string, object?>("partition", p.PartitionId), QueueTag(q.Queue))));

    private static Histogram<double> Histogram(string name, double[] buckets) =>
        Meter.CreateHistogram(name, advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = buckets });
}
