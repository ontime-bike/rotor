namespace Rotor.Core.Storage;

public enum WalEntryType : byte
{
    Enqueue = 1,
    Dispatch = 2,
    Reschedule = 3,
    RequeueExpired = 4,
    Delete = 5
}

/// <summary>State of a task after a transition. A null payload leaves the payload unchanged.</summary>
public sealed record WalEntry(
    long Sequence,
    long Epoch,
    WalEntryType Type,
    QueueId Queue,
    string TaskId,
    long Version,
    long ScheduleAtUnixMs,
    long? LeaseExpiresAtUnixMs,
    ReadOnlyMemory<byte>? Payload);

public sealed record Snapshot(long LastAppliedSequence, long DeletedVersion, IReadOnlyList<TaskItem> Tasks);
