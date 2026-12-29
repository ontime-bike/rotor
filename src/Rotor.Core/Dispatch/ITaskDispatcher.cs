namespace Rotor.Core.Dispatch;

public sealed record TaskDispatch(
    string TaskId,
    ReadOnlyMemory<byte> Payload,
    long ScheduleAtUnixMs,
    long Version,
    long LeaseExpiresAtUnixMs);

public interface ITaskDispatcher
{
    /// <summary>
    /// Sends tasks of one partition; each batch is ordered oldest first. Called concurrently for different partitions.
    /// Tasks that are not rescheduled (including after a failure here) are redelivered when their lease expires.
    /// </summary>
    ValueTask DispatchAsync(IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken);
}
