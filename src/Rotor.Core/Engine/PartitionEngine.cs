using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Rotor.Core.Dispatch;
using Rotor.Core.Storage;

namespace Rotor.Core.Engine;

/// <summary>
/// Single-writer state machine of one partition: only the run loop touches the task map, indexes and WAL buffer.
/// </summary>
public sealed class PartitionEngine : IAsyncDisposable
{
    private const string PeriodicSnapshot = "periodic";
    private const string CloseSnapshot = "close";
    private const int MaxWaitMs = 1000;

    private readonly int _partitionId;
    private readonly long _epoch;
    private readonly RotorOptions _options;
    private readonly ITaskDispatcher _dispatcher;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly IPartitionStorage? _storage;

    private readonly Channel<Command> _commands;
    private readonly CancellationTokenSource _dispatchCancellation = new();

    private readonly QueueCatalog _catalog;
    private readonly Dictionary<(QueueId Queue, string TaskId), TaskItem> _tasks = [];
    // Written only by the run loop; concurrent so that metrics can enumerate it.
    private readonly ConcurrentDictionary<QueueId, QueueState> _queues = new();
    private readonly List<Task> _retired = [];
    private int _catalogVersion = -1;
    private readonly PriorityQueue<(QueueId Queue, string TaskId, long Version), long> _leases = new();
    private long _deletedVersion;

    private readonly MemoryStream _walBuffer = new();
    private int _bufferedEntries;
    private long _firstBufferedAt;
    private long _sequence;
    private int _opsSinceSnapshot;
    // While set, only the tasks are kept; they are indexed once their last state is known.
    private bool _recovering;
    private long _lastSnapshotAt;

    private readonly List<Command> _pendingCommands = [];
    private readonly List<(QueueState Queue, TaskDispatch Task)> _pendingDispatches = [];

    private Task _loop = Task.CompletedTask;
    private (SemaphoreSlim Gate, CancellationToken Budget)? _snapshotOnClose;
    private Exception? _fault;
    private volatile bool _dispatchPaused;
    private int _disposed;

    internal int PartitionId => _partitionId;

    internal IEnumerable<(string Queue, int Scheduled, int InFlight)> QueueGauges =>
        _queues.Select(q => (q.Key.Name, q.Value.ScheduledGauge, q.Value.InFlightGauge));

    /// <summary>True once a storage or internal failure has stopped the partition.</summary>
    public bool IsFaulted => _fault is not null;

    private PartitionEngine(
        int partitionId,
        long epoch,
        RotorOptions options,
        IPartitionStorage? storage,
        ITaskDispatcher dispatcher,
        QueueCatalog catalog,
        TimeProvider time,
        ILogger logger)
    {
        _catalog = catalog;
        _partitionId = partitionId;
        _epoch = epoch;
        _options = options;
        _storage = storage;
        _dispatcher = dispatcher;
        _time = time;
        _logger = logger;
        _commands = Channel.CreateBounded<Command>(
            new BoundedChannelOptions(options.ChannelCapacity) { SingleReader = true });
    }

    private long Now => _time.GetUtcNow().ToUnixTimeMilliseconds();

    private bool CommitWindow => _options.Durability.Mode == DurabilityMode.CommitWindow;

    /// <summary>Recovers the partition from storage and starts dispatching.</summary>
    public static async Task<PartitionEngine> StartAsync(
        int partitionId,
        long epoch,
        RotorOptions options,
        IRotorStorage storage,
        ITaskDispatcher dispatcher,
        QueueCatalog catalog,
        TimeProvider time,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        var partitionStorage = options.Durability.Mode == DurabilityMode.None
            ? null
            : await storage.OpenPartitionAsync(partitionId, epoch, cancellationToken);
        var engine = new PartitionEngine(partitionId, epoch, options, partitionStorage, dispatcher, catalog, time, logger);
        try
        {
            await engine.RecoverAsync(cancellationToken);

            // Listed after recovery, so that a queue it lacks has certainly been deleted.
            await catalog.RefreshAsync(cancellationToken);
        }
        catch
        {
            if (partitionStorage is not null)
            {
                await partitionStorage.DisposeAsync();
            }

            throw;
        }

        // A series that starts at zero lets its first snapshot show as an increase.
        foreach (var reason in (string[])[PeriodicSnapshot, CloseSnapshot])
        {
            RotorMetrics.CountSnapshot(reason, ok: true, count: 0);
            RotorMetrics.CountSnapshot(reason, ok: false, count: 0);
        }

        var intervalMs = options.SnapshotIntervalSeconds * 1000L;
        engine._lastSnapshotAt = engine.Now + FirstSnapshotDelayMs(partitionId, intervalMs) - intervalMs;
        engine._loop = Task.Run(engine.RunAsync, CancellationToken.None);
        RotorMetrics.Partitions.TryAdd(engine, 0);
        return engine;
    }

    /// <summary>Returns false if the task already exists.</summary>
    public async Task<bool> EnqueueAsync(
        QueueId queue,
        string taskId,
        ReadOnlyMemory<byte> payload,
        long scheduleAtUnixMs,
        CancellationToken cancellationToken = default)
    {
        var copy = payload.ToArray();
        return await SubmitAsync<bool?>(
            () =>
            {
                // A task added after its queue was purged would stay for good.
                if (!_catalog.Contains(queue))
                {
                    return null;
                }

                if (_tasks.ContainsKey((queue, taskId)))
                {
                    return false;
                }

                PurgeStaleTask(queue, taskId);
                var task = new TaskItem(
                    queue, taskId, copy, scheduleAtUnixMs, _deletedVersion + 1, TaskState.Scheduled, null);
                Commit(WalEntryType.Enqueue, task, copy);
                RotorMetrics.Enqueued.Add(1, RotorMetrics.QueueTag(queue.Name));
                return true;
            },
            cancellationToken) ?? throw new QueueNotFoundException(queue.Name);
    }

    public Task<RescheduleResult> RescheduleAsync(
        QueueId queue,
        string taskId,
        long expectedVersion,
        long newScheduleAtUnixMs,
        ReadOnlyMemory<byte>? newPayload = null,
        CancellationToken cancellationToken = default)
    {
        byte[]? copy = newPayload?.ToArray();
        return SubmitAsync(
            () =>
            {
                if (!_tasks.TryGetValue((queue, taskId), out var task))
                {
                    return Rejected(queue, RescheduleResult.NotFound);
                }

                if (task.Version != expectedVersion)
                {
                    return Rejected(queue, RescheduleResult.VersionMismatch);
                }

                if (task.State != TaskState.InFlight)
                {
                    return Rejected(queue, RescheduleResult.NotInFlight);
                }

                var next = new TaskItem(
                    queue,
                    taskId,
                    copy ?? task.Payload,
                    newScheduleAtUnixMs,
                    task.Version + 1,
                    TaskState.Scheduled,
                    null);
                Commit(WalEntryType.Reschedule, next, copy is null ? null : (ReadOnlyMemory<byte>?)copy);
                RotorMetrics.Rescheduled.Add(
                    1,
                    new KeyValuePair<string, object?>("in_past", newScheduleAtUnixMs < Now),
                    RotorMetrics.QueueTag(queue.Name));
                return RescheduleResult.Accepted;
            },
            cancellationToken);
    }

    /// <summary>Restarts the lease of an in-flight task, keeping its version.</summary>
    public Task<LeaseRenewal> RenewLeaseAsync(
        QueueId queue,
        string taskId,
        long expectedVersion,
        CancellationToken cancellationToken = default) =>
        SubmitAsync(
            () =>
            {
                if (!_tasks.TryGetValue((queue, taskId), out var task))
                {
                    return new LeaseRenewal(RescheduleResult.NotFound);
                }

                if (task.Version != expectedVersion)
                {
                    return new LeaseRenewal(RescheduleResult.VersionMismatch);
                }

                if (task.State != TaskState.InFlight)
                {
                    return new LeaseRenewal(RescheduleResult.NotInFlight);
                }

                var expiresAt = Math.Max(task.LeaseExpiresAtUnixMs!.Value, Now + _options.DefaultLeaseDurationMs);

                // Replays like a dispatch: same task and version, in flight until the new expiry.
                Commit(WalEntryType.Dispatch, task with { LeaseExpiresAtUnixMs = expiresAt }, null);
                return new LeaseRenewal(RescheduleResult.Accepted, expiresAt);
            },
            cancellationToken);

    private static RescheduleResult Rejected(QueueId queue, RescheduleResult result)
    {
        RotorMetrics.RescheduleRejected.Add(
            1, new KeyValuePair<string, object?>("reason", result.ToString()), RotorMetrics.QueueTag(queue.Name));
        return result;
    }

    /// <summary>Returns false if the task does not exist or is at another version.</summary>
    public Task<bool> DeleteAsync(QueueId queue, string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        SubmitAsync(
            () =>
            {
                if (!_tasks.TryGetValue((queue, taskId), out var task) || task.Version != expectedVersion)
                {
                    return false;
                }

                Commit(WalEntryType.Delete, task, null);
                return true;
            },
            cancellationToken);

    public Task<TaskItem?> GetAsync(QueueId queue, string taskId, CancellationToken cancellationToken = default) =>
        SubmitAsync(() => _tasks.GetValueOrDefault((queue, taskId)), cancellationToken);

    public Task<PartitionStats> GetStatsAsync(CancellationToken cancellationToken = default) =>
        SubmitAsync(
            () => new PartitionStats(
                _queues.Values.Sum(q => q.Carousel.Count), _queues.Values.Sum(q => q.InFlight)),
            cancellationToken);

    /// <summary>Leases no more tasks. Those in flight can still be acknowledged and renewed.</summary>
    public void PauseDispatch() => _dispatchPaused = true;

    /// <summary>
    /// Disposes a partition that is changing hands, leaving a snapshot so that the next owner has no WAL to replay.
    /// </summary>
    /// <param name="gate">Limits the snapshots encoded at the same time.</param>
    /// <param name="budget">Cancelled when there is no more time for snapshots.</param>
    public ValueTask CloseAsync(SemaphoreSlim gate, CancellationToken budget)
    {
        _snapshotOnClose = (gate, budget);
        return DisposeAsync();
    }

    /// <summary>Applies the queued commands, flushes the WAL and releases the storage.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _commands.Writer.TryComplete();
        RotorMetrics.Partitions.TryRemove(this, out _);
        try
        {
            await _loop;
        }
        finally
        {
            await _dispatchCancellation.CancelAsync();
            await Task.WhenAll(
                _retired.Concat(_queues.Values.Select(q => q.Pump ?? Task.CompletedTask)));
            if (_storage is not null)
            {
                await _storage.DisposeAsync();
            }

            _dispatchCancellation.Dispose();
        }

        if (_fault is not null)
        {
            throw new PartitionFaultedException(_partitionId, _fault);
        }
    }

    private async Task<T> SubmitAsync<T>(Func<T> apply, CancellationToken cancellationToken)
    {
        var command = new Command<T>(apply);
        try
        {
            await _commands.Writer.WriteAsync(command, cancellationToken);
        }
        catch (ChannelClosedException)
        {
            throw _fault is null
                ? new ObjectDisposedException(nameof(PartitionEngine))
                : new PartitionFaultedException(_partitionId, _fault);
        }

        return await command.Task.WaitAsync(cancellationToken);
    }

    private async Task RecoverAsync(CancellationToken cancellationToken)
    {
        if (_storage is null)
        {
            return;
        }

        _recovering = true;
        var started = Stopwatch.GetTimestamp();
        await using (var snapshot = await _storage.ReadSnapshotAsync(cancellationToken))
        {
            if (snapshot is not null)
            {
                (_sequence, _deletedVersion) = await SnapshotCodec.ReadAsync(
                    snapshot, task => Apply((task.Queue, task.TaskId), task), cancellationToken);
            }
        }

        RecordRecoveryPhase("snapshot", started);
        started = Stopwatch.GetTimestamp();
        var replayed = 0L;
        await foreach (var stream in _storage.ReadWalAsync(cancellationToken))
        {
            await using var segment = stream;
            await foreach (var entry in WalCodec.ReadAsync(segment, cancellationToken))
            {
                if (entry.Sequence <= _sequence)
                {
                    continue;
                }

                if (entry.Sequence != _sequence + 1)
                {
                    throw new InvalidDataException(
                        $"Partition {_partitionId} WAL has a gap between sequence {_sequence} and {entry.Sequence}.");
                }

                Replay(entry);
                _sequence = entry.Sequence;
                _opsSinceSnapshot++;
                replayed++;
            }
        }

        // Counted in the WAL phase, whose records would otherwise have kept the indexes up to date.
        _recovering = false;
        foreach (var task in _tasks.Values)
        {
            Index(_queues[task.Queue], task);
        }

        RecordRecoveryPhase("wal", started);
        RotorMetrics.RecoveryWalRecords.Record(replayed);
    }

    private static void RecordRecoveryPhase(string phase, long started) =>
        RotorMetrics.RecoveryPhaseDuration.Record(
            Stopwatch.GetElapsedTime(started).TotalMilliseconds, new KeyValuePair<string, object?>("phase", phase));

    private void Replay(WalEntry entry)
    {
        if (entry.Type == WalEntryType.Delete)
        {
            Apply((entry.Queue, entry.TaskId), null);
            return;
        }

        var payload = entry.Payload
            ?? (_tasks.TryGetValue((entry.Queue, entry.TaskId), out var current)
                ? current.Payload
                : throw new InvalidDataException($"WAL refers to unknown task '{entry.TaskId}'."));
        var state = entry.Type == WalEntryType.Dispatch ? TaskState.InFlight : TaskState.Scheduled;
        Apply(
            (entry.Queue, entry.TaskId),
            new TaskItem(entry.Queue, entry.TaskId, payload, entry.ScheduleAtUnixMs, entry.Version, state, entry.LeaseExpiresAtUnixMs));
    }

    /// <summary>Replaces a task (null removes it) and keeps the indexes in step.</summary>
    private void Apply((QueueId Queue, string TaskId) key, TaskItem? next)
    {
        if (!_queues.TryGetValue(key.Queue, out var queue))
        {
            queue = _queues[key.Queue] = new QueueState(key.Queue, _options.SlotGranularityMs);
        }

        if (_tasks.TryGetValue(key, out var previous) && !_recovering)
        {
            if (previous.State == TaskState.InFlight)
            {
                queue.InFlight--;
            }
            else
            {
                queue.Carousel.Remove(key.TaskId, previous.ScheduleAtUnixMs);
            }
        }

        if (next is null)
        {
            // A reused ID must not accept acknowledgments meant for the deleted task.
            _deletedVersion = Math.Max(_deletedVersion, previous?.Version ?? 0);
            _tasks.Remove(key);
            queue.TaskIds.Remove(key.TaskId);
            return;
        }

        _tasks[key] = next;
        queue.TaskIds.Add(key.TaskId);
        if (!_recovering)
        {
            Index(queue, next);
        }
    }

    private void Index(QueueState queue, TaskItem task)
    {
        if (task.State == TaskState.InFlight)
        {
            queue.InFlight++;
            _leases.Enqueue((task.Queue, task.TaskId, task.Version), task.LeaseExpiresAtUnixMs!.Value);
        }
        else
        {
            queue.Carousel.Add(task.TaskId, task.ScheduleAtUnixMs);
        }
    }

    /// <summary>Removes the tasks of deleted queues, a batch at a time. Returns true while some remain.</summary>
    private bool PurgeDeletedQueues()
    {
        var version = _catalog.Version;
        if (version == _catalogVersion)
        {
            return false;
        }

        var budget = _options.Durability.MaxBatchSize;
        foreach (var queue in _queues.Values)
        {
            if (_catalog.Contains(queue.Id))
            {
                continue;
            }

            foreach (var taskId in queue.TaskIds.Take(budget).ToList())
            {
                Commit(WalEntryType.Delete, _tasks[(queue.Id, taskId)], null);
                budget--;
            }

            if (queue.TaskIds.Count > 0)
            {
                return true;
            }

            Retire(queue);
        }

        _catalogVersion = version;
        return false;
    }

    /// <summary>
    /// Deletes a task of an earlier queue of this name that is yet to be purged, so that the new one's version
    /// starts above it.
    /// </summary>
    private void PurgeStaleTask(QueueId queue, string taskId)
    {
        foreach (var (id, stale) in _queues)
        {
            if (id.Name == queue.Name && id != queue && stale.TaskIds.Contains(taskId))
            {
                Commit(WalEntryType.Delete, _tasks[(id, taskId)], null);
            }
        }
    }

    private void Retire(QueueState queue)
    {
        _queues.TryRemove(queue.Id, out _);
        ReturnReservation(queue);
        queue.Cancellation?.Cancel();
        queue.Outbound.Writer.TryComplete();
        if (queue.Pump is { } pump)
        {
            _retired.RemoveAll(static task => task.IsCompleted);
            _retired.Add(pump);
        }
    }

    // A pending reservation is left to the disposal, which cancels it without stopping the deliveries under way.
    private bool ReturnGrantedReservations()
    {
        foreach (var (_, queue) in _queues)
        {
            if (queue.Reservation is { IsCompleted: true })
            {
                ReturnReservation(queue);
                queue.Reservation = null;
            }
        }

        return false;
    }

    private void ReturnReservation(QueueState queue) =>
        _ = queue.Reservation?.ContinueWith(
            reservation =>
            {
                if (reservation.IsCompletedSuccessfully)
                {
                    Unreserve(queue.Id, reservation.Result);
                }
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

    private void Commit(WalEntryType type, TaskItem task, ReadOnlyMemory<byte>? payload)
    {
        Apply((task.Queue, task.TaskId), type == WalEntryType.Delete ? null : task);
        if (_storage is null)
        {
            return;
        }

        if (_bufferedEntries++ == 0)
        {
            _firstBufferedAt = _time.GetTimestamp();
        }

        _opsSinceSnapshot++;
        WalCodec.Write(
            _walBuffer,
            new WalEntry(++_sequence, _epoch, type, task.Queue, task.TaskId, task.Version, task.ScheduleAtUnixMs, task.LeaseExpiresAtUnixMs, payload));
    }

    private async Task RunAsync()
    {
        var reader = _commands.Reader;
        Task<bool>? incoming = null;
        try
        {
            while (true)
            {
                var drained = 0;
                while (drained < _options.Durability.MaxBatchSize && reader.TryRead(out var command))
                {
                    _pendingCommands.Add(command);
                    command.Apply();
                    drained++;
                }

                var stopping = reader.Completion.IsCompleted;
                var moreDue = false;
                if (!stopping)
                {
                    var purging = PurgeDeletedQueues();
                    ExpireLeases();
                    moreDue = (_dispatchPaused ? ReturnGrantedReservations() : DispatchDue()) || purging;
                }

                // Outside CommitWindow nothing is released before the WAL is durable.
                if (!CommitWindow)
                {
                    await FlushAsync();
                }

                Release();
                foreach (var (_, queue) in _queues)
                {
                    queue.ScheduledGauge = queue.Carousel.Count;
                    queue.InFlightGauge = queue.InFlight;
                }

                if (CommitWindow && (stopping
                    || _bufferedEntries >= _options.Durability.MaxBatchSize
                    || (_bufferedEntries > 0 && FlushDueInMs() <= 0)))
                {
                    await FlushAsync();
                }

                if (stopping)
                {
                    await SnapshotOnCloseAsync();
                    break;
                }

                await SnapshotIfNeededAsync();

                if (moreDue || reader.TryPeek(out _))
                {
                    continue;
                }

                incoming ??= reader.WaitToReadAsync().AsTask();
                if (incoming.IsCompleted)
                {
                    incoming = null;
                    continue;
                }

                using var delayCancellation = new CancellationTokenSource();
                var delay = Task.Delay(TimeSpan.FromMilliseconds(NextWakeDelayMs()), _time, delayCancellation.Token);
                List<Task> wakers = [incoming, delay];
                foreach (var (_, queue) in _queues)
                {
                    if (queue.Reservation is { } reservation)
                    {
                        wakers.Add(reservation);
                    }
                }

                var woken = Task.WhenAny(wakers);
                if (await woken == incoming)
                {
                    incoming = null;
                }

                await delayCancellation.CancelAsync();
            }
        }
        catch (Exception exception)
        {
            _logger.LogCritical(exception, "Partition {PartitionId} faulted", _partitionId);
            _fault = exception;
            RotorMetrics.PartitionTransition("faulted");
            _commands.Writer.TryComplete();
            var failure = new PartitionFaultedException(_partitionId, exception);
            _pendingCommands.ForEach(command => command.Fail(failure));
            while (reader.TryRead(out var command))
            {
                command.Fail(failure);
            }
        }
        finally
        {
            // Only a fault leaves dispatches or reservations behind.
            foreach (var (queue, _) in _pendingDispatches)
            {
                Unreserve(queue.Id, 1);
            }

            foreach (var (_, queue) in _queues)
            {
                ReturnReservation(queue);
                queue.Outbound.Writer.TryComplete();
            }
        }
    }

    private void ExpireLeases()
    {
        var now = Now;
        var budget = _options.Durability.MaxBatchSize;
        while (budget > 0 && _leases.TryPeek(out var lease, out var expiresAt) && expiresAt <= now)
        {
            _leases.Dequeue();
            if (!_tasks.TryGetValue((lease.Queue, lease.TaskId), out var task)
                || task.State != TaskState.InFlight
                || task.Version != lease.Version
                || task.LeaseExpiresAtUnixMs > now)
            {
                continue;
            }

            var next = task with
            {
                ScheduleAtUnixMs = now,
                Version = task.Version + 1,
                State = TaskState.Scheduled,
                LeaseExpiresAtUnixMs = null
            };
            Commit(WalEntryType.RequeueExpired, next, null);
            RotorMetrics.LeaseExpired.Add(1, RotorMetrics.QueueTag(lease.Queue.Name));
            budget--;
        }
    }

    /// <summary>Returns true if due tasks remain that can be dispatched right away.</summary>
    private bool DispatchDue()
    {
        var more = false;
        foreach (var (id, queue) in _queues)
        {
            if (_catalog.Contains(id))
            {
                more |= DispatchDue(queue);
            }
        }

        return more;
    }

    private bool DispatchDue(QueueState queue)
    {
        var now = Now;
        if (queue.Reservation is null)
        {
            var wanted = Math.Min(_options.Durability.MaxBatchSize, _options.MaxInFlightPerPartition - queue.InFlight);
            if (wanted <= 0 || !(queue.Carousel.NextScheduleAt <= now))
            {
                return false;
            }

            queue.Cancellation ??= CancellationTokenSource.CreateLinkedTokenSource(_dispatchCancellation.Token);
            queue.Reservation = _dispatcher.ReserveAsync(queue.Id.Name, wanted, queue.Cancellation.Token).AsTask();
        }

        if (!queue.Reservation.IsCompleted)
        {
            return false;
        }

        var reserved = queue.Reservation.GetAwaiter().GetResult();
        queue.Reservation = null;
        var unused = reserved;
        while (unused > 0 && queue.InFlight < _options.MaxInFlightPerPartition
            && queue.Carousel.TryTakeDue(now, out var taskId))
        {
            var task = _tasks[(queue.Id, taskId)] with
            {
                State = TaskState.InFlight,
                LeaseExpiresAtUnixMs = now + _options.DefaultLeaseDurationMs
            };
            Commit(WalEntryType.Dispatch, task, null);
            RotorMetrics.Dispatched.Add(1, RotorMetrics.QueueTag(queue.Id.Name));
            RotorMetrics.DispatchLag.Record(now - task.ScheduleAtUnixMs, RotorMetrics.QueueTag(queue.Id.Name));
            _pendingDispatches.Add((queue, new TaskDispatch(
                taskId, task.Payload, task.ScheduleAtUnixMs, task.Version, task.LeaseExpiresAtUnixMs.Value)));
            unused--;
        }

        Unreserve(queue.Id, unused);
        return queue.InFlight < _options.MaxInFlightPerPartition && queue.Carousel.NextScheduleAt <= now;
    }

    private void Unreserve(QueueId queue, int count)
    {
        if (count > 0)
        {
            _dispatcher.Unreserve(queue.Name, count);
        }
    }

    private void Release()
    {
        foreach (var (queue, dispatch) in _pendingDispatches)
        {
            queue.Cancellation ??= CancellationTokenSource.CreateLinkedTokenSource(_dispatchCancellation.Token);
            var token = queue.Cancellation.Token;
            queue.Pump ??= Task.Run(() => PumpDispatchesAsync(queue, token), CancellationToken.None);
            queue.Outbound.Writer.TryWrite(dispatch);
        }

        _pendingDispatches.Clear();
        _pendingCommands.ForEach(static command => command.Complete());
        _pendingCommands.Clear();
    }

    private async ValueTask FlushAsync()
    {
        if (_bufferedEntries == 0)
        {
            return;
        }

        var started = Stopwatch.GetTimestamp();
        await _storage!.AppendWalAsync(_walBuffer.GetBuffer().AsMemory(0, (int)_walBuffer.Length), CancellationToken.None);
        RotorMetrics.WalFlushDuration.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        RotorMetrics.WalBatchSize.Record(_bufferedEntries);
        _walBuffer.SetLength(0);
        _bufferedEntries = 0;
    }

    // Partitions opened together would otherwise all snapshot together. Multiples of the golden ratio spread any
    // number of them over the second half of the interval, so that none waits longer than the interval.
    internal static long FirstSnapshotDelayMs(int partitionId, long intervalMs) =>
        intervalMs - (long)(intervalMs / 2 * (partitionId * 0.6180339887498949 % 1));

    private async ValueTask SnapshotIfNeededAsync()
    {
        if (_storage is null || _opsSinceSnapshot == 0)
        {
            return;
        }

        var now = Now;
        if (_opsSinceSnapshot < _options.SnapshotIntervalOps
            && now - _lastSnapshotAt < _options.SnapshotIntervalSeconds * 1000L)
        {
            return;
        }

        await FlushAsync();
        try
        {
            await WriteSnapshotAsync(PeriodicSnapshot, CancellationToken.None);
        }
        catch
        {
            RotorMetrics.CountSnapshot(PeriodicSnapshot, ok: false);
            throw;
        }

        _opsSinceSnapshot = 0;
        _lastSnapshotAt = now;
    }

    // Failures are counted by the caller, which also sees the ones that happen before or despite the write.
    private async Task WriteSnapshotAsync(string reason, CancellationToken cancellationToken)
    {
        var started = _time.GetTimestamp();
        var size = 0L;
        var uncompressed = 0L;
        var reasonTag = new KeyValuePair<string, object?>("reason", reason);
        var result = "error";
        try
        {
            // Also abandons a backend that does not observe the token; fencing covers what it still writes.
            await _storage!
                .WriteSnapshotAsync(
                    (destination, token) => SnapshotCodec.WriteAsync(
                        destination, _sequence, _deletedVersion, _tasks.Values, token,
                        bytes => size += bytes, bytes => uncompressed += bytes),
                    cancellationToken)
                .AsTask()
                .WaitAsync(cancellationToken);
            result = "ok";
            RotorMetrics.SnapshotSize.Record(size, reasonTag);
            RotorMetrics.SnapshotUncompressedSize.Record(uncompressed, reasonTag);
            RotorMetrics.CountSnapshot(reason, ok: true);
        }
        finally
        {
            RotorMetrics.SnapshotDuration.Record(
                _time.GetElapsedTime(started).TotalMilliseconds, reasonTag, new("result", result));
        }
    }

    // A failure only means that the next owner replays the WAL, which is already durable.
    private async ValueTask SnapshotOnCloseAsync()
    {
        if (_snapshotOnClose is not var (gate, budget) || _storage is null || _opsSinceSnapshot == 0)
        {
            return;
        }

        try
        {
            await gate.WaitAsync(budget);
            try
            {
                using var deadline = CancellationTokenSource.CreateLinkedTokenSource(budget);
                deadline.CancelAfter(TimeSpan.FromSeconds(_options.SnapshotOnCloseTimeoutSeconds));

                await WriteSnapshotAsync(CloseSnapshot, deadline.Token);
            }
            finally
            {
                gate.Release();
            }
        }
        catch (Exception exception)
        {
            RotorMetrics.CountSnapshot(CloseSnapshot, ok: false);
            _logger.LogWarning(exception, "Partition {PartitionId} closed without a snapshot", _partitionId);
        }
    }

    // Monotonic, so that wall clock corrections cannot stretch the commit window.
    private long FlushDueInMs() =>
        _options.Durability.FlushIntervalMs - (long)_time.GetElapsedTime(_firstBufferedAt).TotalMilliseconds;

    private long NextWakeDelayMs()
    {
        var now = Now;
        var wakeAt = now + MaxWaitMs;
        // While a reservation is pending, its completion wakes the loop instead.
        foreach (var (_, queue) in _queues)
        {
            if (!_dispatchPaused && queue.Reservation is null && queue.InFlight < _options.MaxInFlightPerPartition
                && queue.Carousel.NextScheduleAt is { } due)
            {
                wakeAt = Math.Min(wakeAt, due);
            }
        }

        if (_leases.TryPeek(out _, out var expiresAt))
        {
            wakeAt = Math.Min(wakeAt, expiresAt);
        }

        if (_bufferedEntries > 0)
        {
            wakeAt = Math.Min(wakeAt, now + FlushDueInMs());
        }

        return Math.Max(1, wakeAt - now);
    }

    private async Task PumpDispatchesAsync(QueueState queue, CancellationToken token)
    {
        var reader = queue.Outbound.Reader;
        try
        {
            while (await reader.WaitToReadAsync(token))
            {
                var batch = new List<TaskDispatch>();
                while (batch.Count < _options.Durability.MaxBatchSize && reader.TryRead(out var dispatch))
                {
                    // An expired attempt is redelivered by the lease sweep.
                    if (dispatch.LeaseExpiresAtUnixMs > Now)
                    {
                        batch.Add(dispatch);
                    }
                    else
                    {
                        Unreserve(queue.Id, 1);
                    }
                }

                if (batch.Count == 0)
                {
                    continue;
                }

                // The queue can span several passes, and a later one may hold older work.
                batch.Sort(static (x, y) => x.ScheduleAtUnixMs.CompareTo(y.ScheduleAtUnixMs));

                try
                {
                    await _dispatcher.DispatchAsync(queue.Id.Name, batch, token);
                }
                catch (Exception exception) when (exception is not OperationCanceledException || !token.IsCancellationRequested)
                {
                    _logger.LogError(
                        exception,
                        "Partition {PartitionId} failed to dispatch {Count} tasks; they return when their lease expires",
                        _partitionId,
                        batch.Count);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        finally
        {
            var unsent = 0;
            while (reader.TryRead(out _))
            {
                unsent++;
            }

            Unreserve(queue.Id, unsent);
        }
    }

    private sealed class QueueState(QueueId id, long slotGranularityMs)
    {
        public QueueId Id { get; } = id;

        public CarouselIndex Carousel { get; } = new(slotGranularityMs);

        public HashSet<string> TaskIds { get; } = new(StringComparer.Ordinal);

        public int InFlight { get; set; }

        public Task<int>? Reservation { get; set; }

        public CancellationTokenSource? Cancellation { get; set; }

        public Channel<TaskDispatch> Outbound { get; } = Channel.CreateUnbounded<TaskDispatch>(
            new UnboundedChannelOptions { SingleReader = true, SingleWriter = true });

        public Task? Pump { get; set; }

        public volatile int ScheduledGauge;

        public volatile int InFlightGauge;
    }

    private abstract class Command
    {
        public abstract void Apply();
        public abstract void Complete();
        public abstract void Fail(Exception exception);
    }

    private sealed class Command<T>(Func<T> apply) : Command
    {
        private readonly TaskCompletionSource<T> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private T _result = default!;

        public Task<T> Task => _completion.Task;

        public override void Apply() => _result = apply();

        public override void Complete() => _completion.TrySetResult(_result);

        public override void Fail(Exception exception) => _completion.TrySetException(exception);
    }
}
