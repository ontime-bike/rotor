using Rotor.Core.Engine;

namespace Rotor.Core.Tests;

/// <summary>Task operations on the one queue most tests need.</summary>
internal static class QueueDefaults
{
    public const string Queue = "q";

    public static int PartitionFor(this RotorNode node, string taskId) => node.PartitionFor(Queue, taskId);

    public static bool Owns(this RotorNode node, string taskId) => node.Owns(Queue, taskId);

    public static Task<bool> EnqueueAsync(
        this RotorNode node,
        string taskId,
        ReadOnlyMemory<byte> payload,
        DateTimeOffset scheduleAt,
        CancellationToken cancellationToken = default) =>
        node.EnqueueAsync(Queue, taskId, payload, scheduleAt, cancellationToken);

    public static Task<RescheduleResult> RescheduleAsync(
        this RotorNode node,
        string taskId,
        long expectedVersion,
        DateTimeOffset newScheduleAt,
        ReadOnlyMemory<byte>? newPayload = null,
        CancellationToken cancellationToken = default) =>
        node.RescheduleAsync(Queue, taskId, expectedVersion, newScheduleAt, newPayload, cancellationToken);

    public static Task<LeaseRenewal> RenewLeaseAsync(
        this RotorNode node, string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        node.RenewLeaseAsync(Queue, taskId, expectedVersion, cancellationToken);

    public static Task<bool> DeleteAsync(
        this RotorNode node, string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        node.DeleteAsync(Queue, taskId, expectedVersion, cancellationToken);

    public static Task<TaskItem?> GetAsync(
        this RotorNode node, string taskId, CancellationToken cancellationToken = default) =>
        node.GetAsync(Queue, taskId, cancellationToken);
}
