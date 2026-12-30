namespace Rotor.Core;

public sealed record TaskItem(
    QueueId Queue,
    string TaskId,
    ReadOnlyMemory<byte> Payload,
    long ScheduleAtUnixMs,
    long Version,
    TaskState State,
    long? LeaseExpiresAtUnixMs);

public enum TaskState : byte
{
    Scheduled = 0,
    InFlight = 1
}

public enum RescheduleResult
{
    Accepted,
    NotFound,
    VersionMismatch,
    NotInFlight
}

/// <summary><see cref="LeaseExpiresAtUnixMs"/> is set only when the result is accepted.</summary>
public readonly record struct LeaseRenewal(RescheduleResult Result, long? LeaseExpiresAtUnixMs = null);

public readonly record struct PartitionStats(int Scheduled, int InFlight);
