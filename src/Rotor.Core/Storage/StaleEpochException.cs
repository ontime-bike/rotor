namespace Rotor.Core.Storage;

/// <summary>A newer owner has taken the partition, so this writer must stop.</summary>
public sealed class StaleEpochException(int partitionId, long epoch, Exception? innerException = null)
    : IOException($"Partition {partitionId} was taken over; epoch {epoch} can no longer write.", innerException);
