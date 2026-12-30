using Rotor.Core;
using Rotor.Core.Cluster;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Transport.Grpc;

/// <summary>The protocol's operations on the partitions of this node.</summary>
internal static class RotorOperations
{
    public static Task<bool> EnqueueAsync(RotorNode node, NewTask task, CancellationToken cancellationToken) =>
        node.EnqueueAsync(
            task.TaskId,
            task.Payload.Memory,
            DateTimeOffset.FromUnixTimeMilliseconds(task.ScheduleAtUnixMs),
            cancellationToken);

    /// <summary>Null if the task was not applied because this node does not own its partition.</summary>
    public static async Task<bool?> TryEnqueueAsync(RotorNode node, NewTask task, CancellationToken cancellationToken)
    {
        try
        {
            return await EnqueueAsync(node, task, cancellationToken);
        }
        catch (PartitionNotOwnedException)
        {
            return null;
        }
    }

    public static async Task<AckStatus> AcknowledgeAsync(RotorNode node, Ack ack)
    {
        if (ack.TaskId.Length == 0)
        {
            return AckStatus.Invalid;
        }

        switch (ack.OutcomeCase)
        {
            case Ack.OutcomeOneofCase.Reschedule when IsTimestamp(ack.Reschedule.ScheduleAtUnixMs):
                var result = await node.RescheduleAsync(
                    ack.TaskId,
                    ack.Version,
                    DateTimeOffset.FromUnixTimeMilliseconds(ack.Reschedule.ScheduleAtUnixMs),
                    ack.Reschedule.HasPayload ? ack.Reschedule.Payload.Memory : (ReadOnlyMemory<byte>?)null);
                return ToStatus(result);
            case Ack.OutcomeOneofCase.Complete:
                return await node.DeleteAsync(ack.TaskId, ack.Version) ? AckStatus.Accepted : AckStatus.VersionMismatch;
            default:
                return AckStatus.Invalid;
        }
    }

    public static async Task<HeartbeatResult> RenewAsync(RotorNode node, TaskRef task)
    {
        var renewal = await node.RenewLeaseAsync(task.TaskId, task.Version);
        return new HeartbeatResult
        {
            TaskId = task.TaskId,
            Version = task.Version,
            Status = ToStatus(renewal.Result),
            LeaseExpiresAtUnixMs = renewal.LeaseExpiresAtUnixMs ?? 0
        };
    }

    public static bool IsTimestamp(long unixMs) =>
        unixMs >= DateTimeOffset.MinValue.ToUnixTimeMilliseconds()
        && unixMs <= DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

    private static AckStatus ToStatus(RescheduleResult result) => result switch
    {
        RescheduleResult.Accepted => AckStatus.Accepted,
        RescheduleResult.NotFound => AckStatus.NotFound,
        RescheduleResult.VersionMismatch => AckStatus.VersionMismatch,
        _ => AckStatus.NotInFlight
    };
}
