namespace Rotor.Core;

/// <summary>Time slots of scheduled tasks plus a min-heap of the occupied ones. Not thread safe.</summary>
public sealed class CarouselIndex
{
    private static readonly Comparer<(long ScheduleAt, string TaskId)> Order = Comparer<(long ScheduleAt, string TaskId)>.Create(
        static (x, y) => x.ScheduleAt != y.ScheduleAt
            ? x.ScheduleAt.CompareTo(y.ScheduleAt)
            : string.CompareOrdinal(x.TaskId, y.TaskId));

    private readonly long _granularityMs;
    private readonly Dictionary<long, SortedSet<(long ScheduleAt, string TaskId)>> _slots = [];
    private readonly PriorityQueue<long, long> _occupied = new();
    private readonly HashSet<long> _queued = [];

    public CarouselIndex(long slotGranularityMs)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(slotGranularityMs);
        _granularityMs = slotGranularityMs;
    }

    public int Count { get; private set; }

    public void Add(string taskId, long scheduleAtUnixMs)
    {
        var slotId = SlotOf(scheduleAtUnixMs);
        if (!_slots.TryGetValue(slotId, out var slot))
        {
            _slots[slotId] = slot = new SortedSet<(long, string)>(Order);
            if (_queued.Add(slotId))
            {
                _occupied.Enqueue(slotId, slotId);
            }
        }

        if (slot.Add((scheduleAtUnixMs, taskId)))
        {
            Count++;
        }
    }

    public bool Remove(string taskId, long scheduleAtUnixMs)
    {
        var slotId = SlotOf(scheduleAtUnixMs);
        if (!_slots.TryGetValue(slotId, out var slot) || !slot.Remove((scheduleAtUnixMs, taskId)))
        {
            return false;
        }

        Count--;
        if (slot.Count == 0)
        {
            _slots.Remove(slotId);
        }

        return true;
    }

    /// <summary>Removes and returns the oldest task with ScheduleAt &lt;= now.</summary>
    public bool TryTakeDue(long nowUnixMs, out string taskId)
    {
        if (TryPeek(out var next) && next.ScheduleAt <= nowUnixMs)
        {
            taskId = next.TaskId;
            return Remove(taskId, next.ScheduleAt);
        }

        taskId = string.Empty;
        return false;
    }

    public long? NextScheduleAt => TryPeek(out var next) ? next.ScheduleAt : null;

    private bool TryPeek(out (long ScheduleAt, string TaskId) next)
    {
        while (_occupied.TryPeek(out var slotId, out _))
        {
            if (_slots.TryGetValue(slotId, out var slot))
            {
                next = slot.Min;
                return true;
            }

            _occupied.Dequeue();
            _queued.Remove(slotId);
        }

        next = default;
        return false;
    }

    // Floored so that timestamps before the epoch keep their order.
    private long SlotOf(long unixMs) =>
        unixMs >= 0 ? unixMs / _granularityMs : ((unixMs + 1) / _granularityMs) - 1;
}
