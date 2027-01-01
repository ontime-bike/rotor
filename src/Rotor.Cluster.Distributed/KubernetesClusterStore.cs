using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using k8s;
using k8s.Autorest;
using k8s.Models;

namespace Rotor.Cluster.Distributed;

/// <summary>
/// One Kubernetes Lease per partition and one per node, changed only on the resourceVersion that was read. As in
/// Kubernetes leader election, a Lease has expired once this process has seen it unchanged for its duration, so clock
/// differences between nodes do not matter; a node that has just started waits that long before taking one over.
/// </summary>
public sealed class KubernetesClusterStore(IKubernetes client, string @namespace, string prefix, TimeProvider time)
    : IClusterStore
{
    private const string ClusterLabel = "rotor.io/cluster";
    private const string KindLabel = "rotor.io/kind";
    private const string AddressAnnotation = "rotor.io/address";
    private const string EpochAnnotation = "rotor.io/epoch";
    private const string PartitionAnnotation = "rotor.io/partition";
    private const string PartitionKind = "partition";
    private const string NodeKind = "node";

    private readonly ConcurrentDictionary<string, (string Version, long Since)> _seen = new();

    public async ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken) =>
        // Fails at startup, not in the background, if the API is unreachable or access is missing.
        await ListAsync(NodeKind, cancellationToken);

    public async ValueTask<IReadOnlyList<ClusterNode>> HeartbeatAsync(
        ClusterNode self, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await WriteNodeAsync(self, ttl, cancellationToken);

        var nodes = new List<ClusterNode>();
        foreach (var lease in await ListAsync(NodeKind, cancellationToken))
        {
            var age = Age(lease);
            if (age <= Duration(lease))
            {
                nodes.Add(new ClusterNode(lease.Spec.HolderIdentity, Annotation(lease, AddressAnnotation)));
            }
            else if (age > TimeSpan.FromMinutes(10))
            {
                await DeleteAsync(lease.Metadata.Name, cancellationToken);
            }
        }

        return nodes;
    }

    public async ValueTask RemoveNodeAsync(string nodeId, CancellationToken cancellationToken) =>
        await DeleteAsync(NodeName(nodeId), cancellationToken);

    public async ValueTask<IReadOnlyDictionary<int, ClusterNode>> GetOwnersAsync(CancellationToken cancellationToken)
    {
        var owners = new Dictionary<int, ClusterNode>();
        foreach (var lease in await ListAsync(PartitionKind, cancellationToken))
        {
            if (IsHeld(lease))
            {
                owners[int.Parse(Annotation(lease, PartitionAnnotation), CultureInfo.InvariantCulture)] =
                    new ClusterNode(lease.Spec.HolderIdentity, Annotation(lease, AddressAnnotation));
            }
        }

        return owners;
    }

    public async ValueTask<IPartitionLease?> TryAcquireAsync(
        int partitionId, ClusterNode owner, TimeSpan duration, CancellationToken cancellationToken)
    {
        var partition = partitionId.ToString(CultureInfo.InvariantCulture);
        var name = $"{prefix}-partition-{partition}";
        var current = await TryReadAsync(name, cancellationToken);
        if (current is not null && IsHeld(current))
        {
            return null;
        }

        // A first epoch taken from the clock stays above those of Leases that were deleted, or of another cluster
        // store used before on the same storage.
        var epoch = current is null
            ? time.GetUtcNow().ToUnixTimeSeconds()
            : long.Parse(Annotation(current, EpochAnnotation), CultureInfo.InvariantCulture) + 1;
        var lease = NewLease(name, PartitionKind, owner, duration);
        lease.Metadata.Annotations[EpochAnnotation] = epoch.ToString(CultureInfo.InvariantCulture);
        lease.Metadata.Annotations[PartitionAnnotation] = partition;
        lease.Metadata.ResourceVersion = current?.Metadata.ResourceVersion;
        try
        {
            var written = current is null
                ? await client.CoordinationV1.CreateNamespacedLeaseAsync(
                    lease, @namespace, cancellationToken: cancellationToken)
                : await client.CoordinationV1.ReplaceNamespacedLeaseAsync(
                    lease, name, @namespace, cancellationToken: cancellationToken);
            return new Lease(this, written, epoch);
        }
        catch (HttpOperationException exception) when (
            exception.Response.StatusCode is HttpStatusCode.Conflict or HttpStatusCode.NotFound)
        {
            return null;
        }
    }

    private async Task WriteNodeAsync(ClusterNode self, TimeSpan ttl, CancellationToken cancellationToken)
    {
        var name = NodeName(self.Id);
        var lease = NewLease(name, NodeKind, self, ttl);
        try
        {
            // Unconditional, as this node is the only writer, though its heartbeat and rebalance may overlap.
            await client.CoordinationV1.PatchNamespacedLeaseAsync(
                new V1Patch(lease, V1Patch.PatchType.MergePatch), name, @namespace,
                cancellationToken: cancellationToken);
        }
        catch (HttpOperationException exception) when (exception.Response.StatusCode == HttpStatusCode.NotFound)
        {
            try
            {
                await client.CoordinationV1.CreateNamespacedLeaseAsync(
                    lease, @namespace, cancellationToken: cancellationToken);
            }
            catch (HttpOperationException created) when (created.Response.StatusCode == HttpStatusCode.Conflict)
            {
            }
        }
    }

    private V1Lease NewLease(string name, string kind, ClusterNode holder, TimeSpan duration) => new()
    {
        ApiVersion = "coordination.k8s.io/v1",
        Kind = "Lease",
        Metadata = new V1ObjectMeta
        {
            Name = name,
            Labels = new Dictionary<string, string> { [ClusterLabel] = prefix, [KindLabel] = kind },
            Annotations = new Dictionary<string, string> { [AddressAnnotation] = holder.Address }
        },
        Spec = new V1LeaseSpec
        {
            HolderIdentity = holder.Id,
            LeaseDurationSeconds = (int)Math.Ceiling(duration.TotalSeconds),
            // Only informative, but it also makes every write change the resourceVersion.
            RenewTime = time.GetUtcNow().UtcDateTime
        }
    };

    // Node ids need not be valid object names.
    private string NodeName(string nodeId) =>
        $"{prefix}-node-{Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(nodeId)))[..32]}";

    private bool IsHeld(V1Lease lease) =>
        !string.IsNullOrEmpty(lease.Spec.HolderIdentity) && Age(lease) <= Duration(lease);

    /// <summary>How long this process has seen the Lease as it is.</summary>
    private TimeSpan Age(V1Lease lease)
    {
        var now = time.GetTimestamp();
        var version = lease.Metadata.ResourceVersion;
        var seen = _seen.AddOrUpdate(
            lease.Metadata.Name,
            (version, now),
            (_, known) => known.Version == version ? known : (version, now));
        return time.GetElapsedTime(seen.Since, now);
    }

    private static TimeSpan Duration(V1Lease lease) => TimeSpan.FromSeconds(lease.Spec.LeaseDurationSeconds ?? 0);

    private static string Annotation(V1Lease lease, string name) =>
        lease.Metadata.Annotations is { } annotations && annotations.TryGetValue(name, out var value)
            ? value
            : throw new InvalidOperationException($"Lease '{lease.Metadata.Name}' has no {name} annotation.");

    private async Task<IList<V1Lease>> ListAsync(string kind, CancellationToken cancellationToken) =>
        (await client.CoordinationV1.ListNamespacedLeaseAsync(
            @namespace,
            labelSelector: $"{ClusterLabel}={prefix},{KindLabel}={kind}",
            cancellationToken: cancellationToken)).Items;

    private async Task<V1Lease?> TryReadAsync(string name, CancellationToken cancellationToken)
    {
        try
        {
            return await client.CoordinationV1.ReadNamespacedLeaseAsync(
                name, @namespace, cancellationToken: cancellationToken);
        }
        catch (HttpOperationException exception) when (exception.Response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
    }

    private async Task DeleteAsync(string name, CancellationToken cancellationToken)
    {
        try
        {
            await client.CoordinationV1.DeleteNamespacedLeaseAsync(
                name, @namespace, cancellationToken: cancellationToken);
        }
        catch (HttpOperationException exception) when (exception.Response.StatusCode == HttpStatusCode.NotFound)
        {
        }

        _seen.TryRemove(name, out _);
    }

    private sealed class Lease(KubernetesClusterStore store, V1Lease written, long epoch) : IPartitionLease
    {
        private readonly string _holder = written.Spec.HolderIdentity;
        private V1Lease _current = written;

        public long Epoch => epoch;

        public async ValueTask<bool> RenewAsync(CancellationToken cancellationToken) =>
            await RewriteAsync(_holder, cancellationToken);

        public async ValueTask ReleaseAsync(CancellationToken cancellationToken) =>
            await RewriteAsync(null, cancellationToken);

        private async Task<bool> RewriteAsync(string? holder, CancellationToken cancellationToken)
        {
            var current = _current;
            for (var attempt = 0; attempt < 3; attempt++)
            {
                var next = new V1Lease
                {
                    ApiVersion = current.ApiVersion,
                    Kind = current.Kind,
                    Metadata = current.Metadata,
                    Spec = new V1LeaseSpec
                    {
                        HolderIdentity = holder,
                        LeaseDurationSeconds = current.Spec.LeaseDurationSeconds,
                        RenewTime = store.Now()
                    }
                };
                try
                {
                    var replaced = await store.ReplaceAsync(next, cancellationToken);

                    // Not kept after a release, so that a late renewal cannot take the lease back.
                    if (holder is not null)
                    {
                        _current = replaced;
                    }

                    return true;
                }
                catch (HttpOperationException exception) when (exception.Response.StatusCode == HttpStatusCode.NotFound)
                {
                    return false;
                }
                catch (HttpOperationException exception) when (exception.Response.StatusCode == HttpStatusCode.Conflict)
                {
                    // A renewal that overlapped or was cancelled leaves the version behind while the lease is still
                    // this one.
                    if (await store.TryReadAsync(current.Metadata.Name, cancellationToken) is not { } latest
                        || latest.Spec.HolderIdentity != _holder
                        || Annotation(latest, EpochAnnotation) != epoch.ToString(CultureInfo.InvariantCulture))
                    {
                        return false;
                    }

                    current = latest;
                }
            }

            return false;
        }
    }

    private DateTime Now() => time.GetUtcNow().UtcDateTime;

    private Task<V1Lease> ReplaceAsync(V1Lease lease, CancellationToken cancellationToken) =>
        client.CoordinationV1.ReplaceNamespacedLeaseAsync(
            lease, lease.Metadata.Name, @namespace, cancellationToken: cancellationToken);
}
