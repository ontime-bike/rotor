using Rotor.Core.Cluster;

namespace Rotor.Cluster.SingleNode;

/// <summary>Owns every partition. With no competing owners the epoch never changes.</summary>
public sealed class SingleNodeCoordinator : IPartitionCoordinator
{
    public ValueTask<IReadOnlyList<PartitionAssignment>> AcquireAsync(int partitionCount, CancellationToken cancellationToken) =>
        ValueTask.FromResult<IReadOnlyList<PartitionAssignment>>(
            Enumerable.Range(0, partitionCount).Select(id => new PartitionAssignment(id, Epoch: 1)).ToArray());
}
