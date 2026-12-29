namespace Rotor.Core.Engine;

/// <summary>
/// The partition stopped because its in-memory state may be ahead of storage. It must be reopened to recover.
/// The outcome of the failed operation is unknown.
/// </summary>
public sealed class PartitionFaultedException(int partitionId, Exception inner)
    : Exception($"Partition {partitionId} is faulted.", inner);
