namespace Rotor.Core.Cluster;

/// <summary>Lets a coordinator move partitions on and off this node while it runs.</summary>
public interface IPartitionHost
{
    /// <summary>Recovers the partition and starts dispatching it.</summary>
    Task OpenPartitionAsync(PartitionAssignment assignment, CancellationToken cancellationToken);

    /// <summary>Flushes and closes the partition. Does nothing if it is not open.</summary>
    /// <param name="snapshot">
    /// Whether to leave a snapshot for the next owner; not wanted if this node may no longer write the partition.
    /// </param>
    Task ClosePartitionAsync(int partitionId, bool snapshot);

    IReadOnlyList<int> FaultedPartitions { get; }
}

/// <summary>Finds the node that owns a partition.</summary>
public interface IPartitionLocator
{
    /// <summary>Null while no owner is known.</summary>
    string? AddressOf(int partitionId);

    /// <summary>The addresses of the other live nodes.</summary>
    IReadOnlyList<string> Peers { get; }

    Task RefreshAsync(CancellationToken cancellationToken);
}

/// <summary>The request was not applied because this node does not own the partition.</summary>
public sealed class PartitionNotOwnedException(int partitionId)
    : InvalidOperationException($"Partition {partitionId} is not owned by this node.")
{
    public int PartitionId { get; } = partitionId;
}
