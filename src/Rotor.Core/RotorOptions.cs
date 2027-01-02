namespace Rotor.Core;

public sealed class RotorOptions
{
    public int PartitionCount { get; init; } = 64;
    public long SlotGranularityMs { get; init; } = 1000;
    /// <summary>How often a node looks for queues created or deleted by other nodes.</summary>
    public int QueueRefreshIntervalMs { get; init; } = 1000;

    public long DefaultLeaseDurationMs { get; init; } = 30_000;
    public int MaxInFlightPerPartition { get; init; } = 10_000;
    public int ChannelCapacity { get; init; } = 10_000;
    public int SnapshotIntervalOps { get; init; } = 50_000;
    public int SnapshotIntervalSeconds { get; init; } = 60;
    /// <summary>The longest a partition being closed spends writing its snapshot.</summary>
    public int SnapshotOnCloseTimeoutSeconds { get; init; } = 10;
    public DurabilityOptions Durability { get; init; } = new();

    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(PartitionCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SlotGranularityMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(DefaultLeaseDurationMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(QueueRefreshIntervalMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxInFlightPerPartition);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ChannelCapacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SnapshotIntervalOps);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SnapshotIntervalSeconds);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(SnapshotOnCloseTimeoutSeconds);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Durability.FlushIntervalMs);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Durability.MaxBatchSize);
    }
}

public enum DurabilityMode
{
    None,
    Immediate,
    CommitWindow
}

public sealed class DurabilityOptions
{
    public DurabilityMode Mode { get; init; } = DurabilityMode.CommitWindow;
    public int FlushIntervalMs { get; init; } = 20;
    public int MaxBatchSize { get; init; } = 500;
}
