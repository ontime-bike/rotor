namespace Rotor.Core.Cluster;

public readonly record struct PartitionAssignment(int PartitionId, long Epoch);

public interface IPartitionCoordinator
{
    ValueTask<IReadOnlyList<PartitionAssignment>> AcquireAsync(int partitionCount, CancellationToken cancellationToken);

    /// <summary>
    /// Moves partitions while the node runs, until cancelled. Before returning it closes what it opened.
    /// </summary>
    Task RunAsync(IPartitionHost host, int partitionCount, CancellationToken cancellationToken) => Task.CompletedTask;
}
