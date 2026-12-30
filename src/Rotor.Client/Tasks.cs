namespace Rotor.Client;

/// <summary>A task to create. It is due at once unless scheduled.</summary>
public sealed record NewRotorTask(string Id, ReadOnlyMemory<byte> Payload, DateTimeOffset? ScheduleAt = null);

/// <summary>One delivery of a task.</summary>
public sealed record RotorTask(string Id, ReadOnlyMemory<byte> Payload, DateTimeOffset ScheduledAt, long Version);

/// <summary>What a handler wants done with its task.</summary>
public sealed class TaskResult
{
    private TaskResult(DateTimeOffset? scheduleAt, ReadOnlyMemory<byte>? payload)
    {
        ScheduleAt = scheduleAt;
        Payload = payload;
    }

    /// <summary>Null when the task is complete.</summary>
    internal DateTimeOffset? ScheduleAt { get; }

    internal ReadOnlyMemory<byte>? Payload { get; }

    /// <summary>Removes the task.</summary>
    public static TaskResult Complete() => new(null, null);

    /// <summary>Runs the task again at the given time, keeping its payload unless a new one is given.</summary>
    public static TaskResult Reschedule(DateTimeOffset scheduleAt, ReadOnlyMemory<byte>? payload = null) =>
        new(scheduleAt, payload);

    public static TaskResult Reschedule(TimeSpan delay, ReadOnlyMemory<byte>? payload = null) =>
        new(DateTimeOffset.UtcNow + delay, payload);
}

public enum AcknowledgmentStatus
{
    Accepted,
    NotFound,
    VersionMismatch,
    NotInFlight,
    Invalid,

    /// <summary>The outcome is unknown.</summary>
    Error
}

/// <summary>
/// After a reconnect an acknowledgment is sent again, so one already applied is reported as
/// <see cref="AcknowledgmentStatus.NotFound"/> or <see cref="AcknowledgmentStatus.VersionMismatch"/>.
/// </summary>
public sealed record Acknowledgment(string TaskId, long Version, AcknowledgmentStatus Status);
