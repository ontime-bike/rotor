namespace Rotor.Core.Cluster;

public readonly record struct PartitionAssignment(int PartitionId, long Epoch);

public interface IPartitionCoordinator
{
    ValueTask<IReadOnlyList<PartitionAssignment>> AcquireAsync(int partitionCount, CancellationToken cancellationToken);
}
