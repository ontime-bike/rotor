using Rotor.Core.Storage;

namespace Rotor.Core;

/// <summary>
/// The queues in storage, cached. Listings never overlap, so a queue missing from a listing that an earlier one
/// had has been deleted.
/// </summary>
public sealed class QueueCatalog(IRotorStorage storage, TimeProvider time)
{
    private readonly SemaphoreSlim _refreshing = new(1);
    private volatile Dictionary<string, long> _queues = new(StringComparer.Ordinal);
    private volatile int _version;
    private int _listingsStarted;
    private int _lastListing;

    /// <summary>Raised with the name of each queue found to be deleted.</summary>
    public event Action<string>? Removed;

    internal int RemovedHandlers => Removed?.GetInvocationList().Length ?? 0;

    /// <summary>Changes whenever a refresh finds a difference.</summary>
    internal int Version => _version;

    public IReadOnlyList<string> Names => _queues.Keys.Order(StringComparer.Ordinal).ToArray();

    public bool Contains(string name) => _queues.ContainsKey(name);

    internal bool Contains(QueueId queue) =>
        _queues.TryGetValue(queue.Name, out var generation) && generation == queue.Generation;

    public Task RefreshAsync(CancellationToken cancellationToken = default) =>
        RefreshAsync(int.MaxValue, cancellationToken);

    /// <summary>Does nothing if a listing started after the first <paramref name="seen"/> ones has succeeded.</summary>
    private async Task RefreshAsync(int seen, CancellationToken cancellationToken)
    {
        List<string> removed = [];
        await _refreshing.WaitAsync(cancellationToken);
        try
        {
            if (_lastListing > seen)
            {
                return;
            }

            var listing = Interlocked.Increment(ref _listingsStarted);
            var next = (await storage.ListQueuesAsync(cancellationToken))
                .ToDictionary(q => q.Name, q => q.Generation, StringComparer.Ordinal);
            var previous = _queues;
            removed.AddRange(previous
                .Where(q => !next.TryGetValue(q.Key, out var generation) || generation != q.Value)
                .Select(q => q.Key));
            if (removed.Count > 0 || next.Count != previous.Count)
            {
                _queues = next;
                _version++;
            }

            _lastListing = listing;
        }
        finally
        {
            _refreshing.Release();
        }

        removed.ForEach(name => Removed?.Invoke(name));
    }

    /// <summary>Looks in storage for a queue that is not cached, as another node may have just created it.</summary>
    public async ValueTask<QueueId> ResolveAsync(string name, CancellationToken cancellationToken = default)
    {
        var seen = Volatile.Read(ref _listingsStarted);
        if (!_queues.TryGetValue(name, out var generation))
        {
            await RefreshAsync(seen, cancellationToken);
            if (!_queues.TryGetValue(name, out generation))
            {
                throw new QueueNotFoundException(name);
            }
        }

        return new QueueId(name, generation);
    }

    /// <summary>Returns false if the queue already exists.</summary>
    public async Task<bool> CreateAsync(string name, CancellationToken cancellationToken = default)
    {
        if (!QueueId.IsValidName(name))
        {
            throw new ArgumentException(
                $"A queue name has 1 to {QueueId.MaxNameLength} ASCII letters, digits, '.', '_' or '-'.", nameof(name));
        }

        var created = await storage.CreateQueueAsync(
            new QueueId(name, time.GetUtcNow().UtcTicks), cancellationToken);
        await RefreshAsync(cancellationToken);
        return created;
    }

    /// <summary>Deletes the queue and, shortly after, its tasks. Returns false if it does not exist.</summary>
    public async Task<bool> DeleteAsync(string name, CancellationToken cancellationToken = default)
    {
        var deleted = QueueId.IsValidName(name) && await storage.DeleteQueueAsync(name, cancellationToken);
        await RefreshAsync(cancellationToken);
        return deleted;
    }
}
