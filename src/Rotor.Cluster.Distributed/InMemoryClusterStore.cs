namespace Rotor.Cluster.Distributed;

/// <summary>For nodes that share a process, as in tests.</summary>
public sealed class InMemoryClusterStore(TimeProvider time) : IClusterStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, (ClusterNode Node, DateTimeOffset ExpiresAt)> _nodes = [];
    private readonly Dictionary<int, Lease> _leases = [];

    public ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    public ValueTask<IReadOnlyList<ClusterNode>> HeartbeatAsync(
        ClusterNode self, TimeSpan ttl, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            var now = time.GetUtcNow();
            _nodes[self.Id] = (self, now + ttl);
            return ValueTask.FromResult<IReadOnlyList<ClusterNode>>(
                _nodes.Values.Where(n => n.ExpiresAt > now).Select(n => n.Node).ToArray());
        }
    }

    public ValueTask RemoveNodeAsync(string nodeId, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            _nodes.Remove(nodeId);
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyDictionary<int, ClusterNode>> GetOwnersAsync(CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            var now = time.GetUtcNow();
            return ValueTask.FromResult<IReadOnlyDictionary<int, ClusterNode>>(
                _leases.Where(l => l.Value.ExpiresAt > now).ToDictionary(l => l.Key, l => l.Value.Owner));
        }
    }

    public ValueTask<IPartitionLease?> TryAcquireAsync(
        int partitionId, ClusterNode owner, TimeSpan duration, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            var now = time.GetUtcNow();
            var previous = _leases.GetValueOrDefault(partitionId);
            if (previous?.ExpiresAt > now)
            {
                return ValueTask.FromResult<IPartitionLease?>(null);
            }

            var lease = new Lease(this, partitionId, owner, (previous?.Epoch ?? 0) + 1, duration, now + duration);
            _leases[partitionId] = lease;
            return ValueTask.FromResult<IPartitionLease?>(lease);
        }
    }

    private sealed class Lease(
        InMemoryClusterStore store,
        int partitionId,
        ClusterNode owner,
        long epoch,
        TimeSpan duration,
        DateTimeOffset expiresAt) : IPartitionLease
    {
        public ClusterNode Owner { get; } = owner;

        public long Epoch { get; } = epoch;

        public DateTimeOffset ExpiresAt { get; private set; } = expiresAt;

        public ValueTask<bool> RenewAsync(CancellationToken cancellationToken)
        {
            lock (store._gate)
            {
                // As with blob leases, an expired lease can be renewed until someone else takes the partition.
                if (store._leases.GetValueOrDefault(partitionId) != this || ExpiresAt == DateTimeOffset.MinValue)
                {
                    return ValueTask.FromResult(false);
                }

                ExpiresAt = store.Time.GetUtcNow() + duration;
                return ValueTask.FromResult(true);
            }
        }

        public ValueTask ReleaseAsync(CancellationToken cancellationToken)
        {
            lock (store._gate)
            {
                ExpiresAt = DateTimeOffset.MinValue;
            }

            return ValueTask.CompletedTask;
        }
    }

    private TimeProvider Time => time;
}
