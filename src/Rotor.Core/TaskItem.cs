namespace Rotor.Core;

public sealed record TaskItem(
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

public readonly record struct PartitionStats(int Scheduled, int InFlight);
