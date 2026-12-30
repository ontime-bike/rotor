namespace Rotor.Cluster.Distributed;

public sealed record ClusterNode(string Id, string Address);

/// <summary>Shared state through which nodes find each other and take ownership of partitions.</summary>
public interface IClusterStore
{
    ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken);

    /// <summary>Keeps <paramref name="self"/> listed for <paramref name="ttl"/> and returns the live nodes.</summary>
    ValueTask<IReadOnlyList<ClusterNode>> HeartbeatAsync(ClusterNode self, TimeSpan ttl, CancellationToken cancellationToken);

    ValueTask RemoveNodeAsync(string nodeId, CancellationToken cancellationToken);

    /// <summary>The partitions under an unexpired lease.</summary>
    ValueTask<IReadOnlyDictionary<int, ClusterNode>> GetOwnersAsync(CancellationToken cancellationToken);

    /// <summary>Returns null if another node holds the partition. Each lease gets a higher epoch than the last.</summary>
    ValueTask<IPartitionLease?> TryAcquireAsync(
        int partitionId, ClusterNode owner, TimeSpan duration, CancellationToken cancellationToken);
}

public interface IPartitionLease
{
    long Epoch { get; }

    /// <summary>Returns false once the lease belongs to someone else.</summary>
    ValueTask<bool> RenewAsync(CancellationToken cancellationToken);

    ValueTask ReleaseAsync(CancellationToken cancellationToken);
}
