namespace Rotor.Core.Dispatch;

public sealed record TaskDispatch(
    string TaskId,
    ReadOnlyMemory<byte> Payload,
    long ScheduleAtUnixMs,
    long Version,
    long LeaseExpiresAtUnixMs);

/// <summary>
/// Tasks are leased only for room reserved beforehand. Every reserved slot must end either in one task passed to
/// <see cref="DispatchAsync"/> or in <see cref="Unreserve"/>. The defaults describe a dispatcher without a limit.
/// </summary>
public interface ITaskDispatcher
{
    /// <summary>
    /// Completes with between 1 and <paramref name="max"/> reserved slots once consumers have room, serving callers
    /// in the order they asked. Must only fail when cancelled.
    /// </summary>
    ValueTask<int> ReserveAsync(int max, CancellationToken cancellationToken) => ValueTask.FromResult(max);

    /// <summary>Returns reserved slots that will not be used.</summary>
    void Unreserve(int count)
    {
    }

    /// <summary>
    /// Sends tasks of one partition; each batch is ordered oldest first. Called concurrently for different partitions.
    /// Tasks that are not rescheduled (including after a failure here) are redelivered when their lease expires.
    /// </summary>
    ValueTask DispatchAsync(IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken);
}
