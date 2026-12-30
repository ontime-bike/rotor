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
    private const int MaxWaitMs = 1000;

    private readonly int _partitionId;
    private readonly long _epoch;
    private readonly RotorOptions _options;
    private readonly ITaskDispatcher _dispatcher;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly IPartitionStorage? _storage;

    private readonly Channel<Command> _commands;
    private readonly Channel<TaskDispatch> _outbound = Channel.CreateUnbounded<TaskDispatch>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = true });
    private readonly CancellationTokenSource _dispatchCancellation = new();

    private readonly Dictionary<string, TaskItem> _tasks = new(StringComparer.Ordinal);
    private readonly CarouselIndex _carousel;
    private readonly PriorityQueue<(string TaskId, long Version), long> _leases = new();
    private int _inFlight;
    private long _deletedVersion;

    private readonly MemoryStream _walBuffer = new();
    private int _bufferedEntries;
    private long _firstBufferedAt;
    private long _sequence;
    private int _opsSinceSnapshot;
    private long _lastSnapshotAt;

    private readonly List<Command> _pendingCommands = [];
    private readonly List<TaskDispatch> _pendingDispatches = [];

    private Task<int>? _reservation;

    private Task _loop = Task.CompletedTask;
    private Task _pump = Task.CompletedTask;
    private Exception? _fault;
    private int _disposed;

    private volatile int _scheduledGauge;
    private volatile int _inFlightGauge;

    internal int PartitionId => _partitionId;

    internal int ScheduledCount => _scheduledGauge;

    internal int InFlightCount => _inFlightGauge;

    /// <summary>True once a storage or internal failure has stopped the partition.</summary>
    public bool IsFaulted => _fault is not null;

    private PartitionEngine(
        int partitionId,
        long epoch,
        RotorOptions options,
        IPartitionStorage? storage,
        ITaskDispatcher dispatcher,
        TimeProvider time,
        ILogger logger)
    {
        _partitionId = partitionId;
        _epoch = epoch;
        _options = options;
        _storage = storage;
        _dispatcher = dispatcher;
        _time = time;
        _logger = logger;
        _carousel = new CarouselIndex(options.SlotGranularityMs);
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
        TimeProvider time,
        ILogger logger,
        CancellationToken cancellationToken = default)
    {
        var partitionStorage = options.Durability.Mode == DurabilityMode.None
            ? null
            : await storage.OpenPartitionAsync(partitionId, epoch, cancellationToken);
        var engine = new PartitionEngine(partitionId, epoch, options, partitionStorage, dispatcher, time, logger);
        try
        {
            await engine.RecoverAsync(cancellationToken);
        }
        catch
        {
            if (partitionStorage is not null)
            {
                await partitionStorage.DisposeAsync();
            }

            throw;
        }

        engine._lastSnapshotAt = engine.Now;
        engine._pump = Task.Run(engine.PumpDispatchesAsync, CancellationToken.None);
        engine._loop = Task.Run(engine.RunAsync, CancellationToken.None);
        RotorMetrics.Partitions.TryAdd(engine, 0);
        return engine;
    }

    /// <summary>Returns false if the task already exists.</summary>
    public Task<bool> EnqueueAsync(
        string taskId,
        ReadOnlyMemory<byte> payload,
        long scheduleAtUnixMs,
        CancellationToken cancellationToken = default)
    {
        var copy = payload.ToArray();
        return SubmitAsync(
            () =>
            {
                if (_tasks.ContainsKey(taskId))
                {
                    return false;
                }

                var task = new TaskItem(taskId, copy, scheduleAtUnixMs, _deletedVersion + 1, TaskState.Scheduled, null);
                Commit(WalEntryType.Enqueue, task, copy);
                RotorMetrics.Enqueued.Add(1);
                return true;
            },
            cancellationToken);
    }

    public Task<RescheduleResult> RescheduleAsync(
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
                if (!_tasks.TryGetValue(taskId, out var task))
                {
                    return Rejected(RescheduleResult.NotFound);
                }

                if (task.Version != expectedVersion)
                {
                    return Rejected(RescheduleResult.VersionMismatch);
                }

                if (task.State != TaskState.InFlight)
                {
                    return Rejected(RescheduleResult.NotInFlight);
                }

                var next = new TaskItem(
                    taskId,
                    copy ?? task.Payload,
                    newScheduleAtUnixMs,
                    task.Version + 1,
                    TaskState.Scheduled,
                    null);
                Commit(WalEntryType.Reschedule, next, copy is null ? null : (ReadOnlyMemory<byte>?)copy);
                RotorMetrics.Rescheduled.Add(1, new KeyValuePair<string, object?>("in_past", newScheduleAtUnixMs < Now));
                return RescheduleResult.Accepted;
            },
            cancellationToken);
    }

    /// <summary>Restarts the lease of an in-flight task, keeping its version.</summary>
    public Task<LeaseRenewal> RenewLeaseAsync(
        string taskId,
        long expectedVersion,
        CancellationToken cancellationToken = default) =>
        SubmitAsync(
            () =>
            {
                if (!_tasks.TryGetValue(taskId, out var task))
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

    private static RescheduleResult Rejected(RescheduleResult result)
    {
        RotorMetrics.RescheduleRejected.Add(1, new KeyValuePair<string, object?>("reason", result.ToString()));
        return result;
    }

    /// <summary>Returns false if the task does not exist or is at another version.</summary>
    public Task<bool> DeleteAsync(string taskId, long expectedVersion, CancellationToken cancellationToken = default) =>
        SubmitAsync(
            () =>
            {
                if (!_tasks.TryGetValue(taskId, out var task) || task.Version != expectedVersion)
                {
                    return false;
                }

                Commit(WalEntryType.Delete, task, null);
                return true;
            },
            cancellationToken);

    public Task<TaskItem?> GetAsync(string taskId, CancellationToken cancellationToken = default) =>
        SubmitAsync(() => _tasks.GetValueOrDefault(taskId), cancellationToken);

    public Task<PartitionStats> GetStatsAsync(CancellationToken cancellationToken = default) =>
        SubmitAsync(() => new PartitionStats(_carousel.Count, _inFlight), cancellationToken);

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
            await _pump;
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

        if (await _storage.ReadSnapshotAsync(cancellationToken) is { } data)
        {
            var snapshot = SnapshotCodec.Decode(data);
            _sequence = snapshot.LastAppliedSequence;
            _deletedVersion = snapshot.DeletedVersion;
            foreach (var task in snapshot.Tasks)
            {
                Apply(task.TaskId, task);
            }
        }

        await foreach (var segment in _storage.ReadWalAsync(cancellationToken))
        {
            foreach (var entry in WalCodec.Read(segment))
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
            }
        }
    }

    private void Replay(WalEntry entry)
    {
        if (entry.Type == WalEntryType.Delete)
        {
            Apply(entry.TaskId, null);
            return;
        }

        var payload = entry.Payload
            ?? (_tasks.TryGetValue(entry.TaskId, out var current)
                ? current.Payload
                : throw new InvalidDataException($"WAL refers to unknown task '{entry.TaskId}'."));
        var state = entry.Type == WalEntryType.Dispatch ? TaskState.InFlight : TaskState.Scheduled;
        Apply(
            entry.TaskId,
            new TaskItem(entry.TaskId, payload, entry.ScheduleAtUnixMs, entry.Version, state, entry.LeaseExpiresAtUnixMs));
    }

    /// <summary>Replaces a task (null removes it) and keeps the indexes in step.</summary>
    private void Apply(string taskId, TaskItem? next)
    {
        if (_tasks.TryGetValue(taskId, out var previous))
        {
            if (previous.State == TaskState.InFlight)
            {
                _inFlight--;
            }
            else
            {
                _carousel.Remove(taskId, previous.ScheduleAtUnixMs);
            }
        }

        if (next is null)
        {
            // A reused ID must not accept acknowledgments meant for the deleted task.
            _deletedVersion = Math.Max(_deletedVersion, previous?.Version ?? 0);
            _tasks.Remove(taskId);
            return;
        }

        _tasks[taskId] = next;
        if (next.State == TaskState.InFlight)
        {
            _inFlight++;
            _leases.Enqueue((taskId, next.Version), next.LeaseExpiresAtUnixMs!.Value);
        }
        else
        {
            _carousel.Add(taskId, next.ScheduleAtUnixMs);
        }
    }

    private void Commit(WalEntryType type, TaskItem task, ReadOnlyMemory<byte>? payload)
    {
        Apply(task.TaskId, type == WalEntryType.Delete ? null : task);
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
            new WalEntry(++_sequence, _epoch, type, task.TaskId, task.Version, task.ScheduleAtUnixMs, task.LeaseExpiresAtUnixMs, payload));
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
                    ExpireLeases();
                    moreDue = DispatchDue();
                }

                // Outside CommitWindow nothing is released before the WAL is durable.
                if (!CommitWindow)
                {
                    await FlushAsync();
                }

                Release();
                _scheduledGauge = _carousel.Count;
                _inFlightGauge = _inFlight;

                if (CommitWindow && (stopping
                    || _bufferedEntries >= _options.Durability.MaxBatchSize
                    || (_bufferedEntries > 0 && FlushDueInMs() <= 0)))
                {
                    await FlushAsync();
                }

                if (stopping)
                {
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
                var woken = _reservation is null
                    ? Task.WhenAny(incoming, delay)
                    : Task.WhenAny(incoming, delay, _reservation);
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
            // Only a fault leaves dispatches or a reservation behind.
            Unreserve(_pendingDispatches.Count);
            _ = _reservation?.ContinueWith(
                reservation =>
                {
                    if (reservation.IsCompletedSuccessfully)
                    {
                        Unreserve(reservation.Result);
                    }
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            _outbound.Writer.TryComplete();
        }
    }

    private void ExpireLeases()
    {
        var now = Now;
        var budget = _options.Durability.MaxBatchSize;
        while (budget > 0 && _leases.TryPeek(out var lease, out var expiresAt) && expiresAt <= now)
        {
            _leases.Dequeue();
            if (!_tasks.TryGetValue(lease.TaskId, out var task)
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
            RotorMetrics.LeaseExpired.Add(1);
            budget--;
        }
    }

    /// <summary>Returns true if due tasks remain that can be dispatched right away.</summary>
    private bool DispatchDue()
    {
        var now = Now;
        if (_reservation is null)
        {
            var wanted = Math.Min(_options.Durability.MaxBatchSize, _options.MaxInFlightPerPartition - _inFlight);
            if (wanted <= 0 || !(_carousel.NextScheduleAt <= now))
            {
                return false;
            }

            _reservation = _dispatcher.ReserveAsync(wanted, _dispatchCancellation.Token).AsTask();
        }

        if (!_reservation.IsCompleted)
        {
            return false;
        }

        var reserved = _reservation.GetAwaiter().GetResult();
        _reservation = null;
        var unused = reserved;
        while (unused > 0 && _inFlight < _options.MaxInFlightPerPartition && _carousel.TryTakeDue(now, out var taskId))
        {
            var task = _tasks[taskId] with
            {
                State = TaskState.InFlight,
                LeaseExpiresAtUnixMs = now + _options.DefaultLeaseDurationMs
            };
            Commit(WalEntryType.Dispatch, task, null);
            RotorMetrics.Dispatched.Add(1);
            RotorMetrics.DispatchLag.Record(now - task.ScheduleAtUnixMs);
            _pendingDispatches.Add(new TaskDispatch(
                taskId, task.Payload, task.ScheduleAtUnixMs, task.Version, task.LeaseExpiresAtUnixMs.Value));
            unused--;
        }

        Unreserve(unused);
        return _inFlight < _options.MaxInFlightPerPartition && _carousel.NextScheduleAt <= now;
    }

    private void Unreserve(int count)
    {
        if (count > 0)
        {
            _dispatcher.Unreserve(count);
        }
    }

    private void Release()
    {
        foreach (var dispatch in _pendingDispatches)
        {
            _outbound.Writer.TryWrite(dispatch);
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
        await _storage.WriteSnapshotAsync(SnapshotCodec.Encode(_sequence, _deletedVersion, _tasks.Values), CancellationToken.None);
        _opsSinceSnapshot = 0;
        _lastSnapshotAt = now;
    }

    // Monotonic, so that wall clock corrections cannot stretch the commit window.
    private long FlushDueInMs() =>
        _options.Durability.FlushIntervalMs - (long)_time.GetElapsedTime(_firstBufferedAt).TotalMilliseconds;

    private long NextWakeDelayMs()
    {
        var now = Now;
        var wakeAt = now + MaxWaitMs;
        // While a reservation is pending, its completion wakes the loop instead.
        if (_reservation is null && _inFlight < _options.MaxInFlightPerPartition && _carousel.NextScheduleAt is { } due)
        {
            wakeAt = Math.Min(wakeAt, due);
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

    private async Task PumpDispatchesAsync()
    {
        var reader = _outbound.Reader;
        var token = _dispatchCancellation.Token;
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
                        Unreserve(1);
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
                    await _dispatcher.DispatchAsync(batch, token);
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

            Unreserve(unsent);
        }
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
