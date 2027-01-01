using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using Amazon.S3;
using Amazon.S3.Model;

namespace Rotor.Cluster.Distributed;

/// <summary>
/// One object per partition holding its owner and epoch, changed only on condition that nobody else changed it, and one
/// object per node. Either expires when it has not been rewritten for its time to live, as measured by the store's
/// clock. Needs a store that enforces If-None-Match and If-Match on writes.
/// </summary>
public sealed class S3ClusterStore(IAmazonS3 client, string bucket) : IClusterStore
{
    private const string PartitionPrefix = "cluster/partitions/";
    private const string NodePrefix = "cluster/nodes/";

    // The store may keep whole seconds only.
    private static readonly TimeSpan Precision = TimeSpan.FromSeconds(1);

    private readonly ConcurrentDictionary<string, (string Tag, NodeState State)> _nodes = new();
    private Anchor? _clock;

    public async ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken)
    {
        try
        {
            await client.HeadBucketAsync(new HeadBucketRequest { BucketName = bucket }, cancellationToken);
        }
        catch (AmazonS3Exception exception) when (exception.StatusCode == HttpStatusCode.NotFound)
        {
            try
            {
                await client.PutBucketAsync(new PutBucketRequest { BucketName = bucket }, cancellationToken);
            }
            catch (AmazonS3Exception created) when (created.ErrorCode == "BucketAlreadyOwnedByYou")
            {
            }
        }

        await VerifyConditionalWritesAsync(cancellationToken);
    }

    public async ValueTask<IReadOnlyList<ClusterNode>> HeartbeatAsync(
        ClusterNode self, TimeSpan ttl, CancellationToken cancellationToken)
    {
        await client.PutObjectAsync(
            new PutObjectRequest
            {
                BucketName = bucket,
                Key = NodePrefix + self.Id,
                ContentBody = JsonSerializer.Serialize(new NodeState(self.Address, ttl.TotalSeconds))
            },
            cancellationToken);
        // Taken after the write: counting its latency as time since the store's stamp would expire leases early.
        var written = Stopwatch.GetTimestamp();

        var listed = await ListAsync(NodePrefix, cancellationToken);
        if (listed.FirstOrDefault(item => item.Key == NodePrefix + self.Id) is { } own)
        {
            _clock = new Anchor(Modified(own.LastModified), written);
        }

        var now = await NowAsync(cancellationToken);
        foreach (var gone in _nodes.Keys.Except(listed.Select(item => item.Key)))
        {
            _nodes.TryRemove(gone, out _);
        }

        var nodes = new List<ClusterNode>();
        foreach (var item in listed)
        {
            if (!_nodes.TryGetValue(item.Key, out var known) || known.Tag != item.ETag)
            {
                if (await TryGetAsync<NodeState>(item.Key, cancellationToken) is not { } found)
                {
                    continue;
                }

                _nodes[item.Key] = known = (found.Tag, found.Value);
            }

            var age = now - Modified(item.LastModified);
            if (age <= TimeSpan.FromSeconds(known.State.TtlSeconds) + Precision)
            {
                nodes.Add(new ClusterNode(item.Key[NodePrefix.Length..], known.State.Address));
            }
            else if (age > TimeSpan.FromMinutes(10))
            {
                await client.DeleteObjectAsync(bucket, item.Key, cancellationToken);
            }
        }

        return nodes;
    }

    public async ValueTask RemoveNodeAsync(string nodeId, CancellationToken cancellationToken) =>
        await client.DeleteObjectAsync(bucket, NodePrefix + nodeId, cancellationToken);

    public async ValueTask<IReadOnlyDictionary<int, ClusterNode>> GetOwnersAsync(CancellationToken cancellationToken)
    {
        var listed = await ListAsync(PartitionPrefix, cancellationToken);
        var now = await NowAsync(cancellationToken);
        var leases = await Task.WhenAll(listed.Select(
            async item => (item.Key, Found: await TryGetAsync<LeaseState>(item.Key, cancellationToken))));

        var owners = new Dictionary<int, ClusterNode>();
        foreach (var (key, found) in leases)
        {
            if (found is { } lease && lease.Value.Owner is { } owner && !IsExpired(lease.Value, lease.Modified, now))
            {
                owners[int.Parse(key.AsSpan(PartitionPrefix.Length), CultureInfo.InvariantCulture)] = owner;
            }
        }

        return owners;
    }

    public async ValueTask<IPartitionLease?> TryAcquireAsync(
        int partitionId, ClusterNode owner, TimeSpan duration, CancellationToken cancellationToken)
    {
        var key = PartitionPrefix + partitionId.ToString(CultureInfo.InvariantCulture);
        var found = await TryGetAsync<LeaseState>(key, cancellationToken);
        if (found is { } current && current.Value.Owner is not null
            && !IsExpired(current.Value, current.Modified, await NowAsync(cancellationToken)))
        {
            return null;
        }

        var state = new LeaseState((found?.Value.Epoch ?? 0) + 1, owner, duration.TotalSeconds, Guid.NewGuid());
        var tag = await TryPutAsync(key, state, found?.Tag, cancellationToken);
        return tag is null ? null : new Lease(this, key, state, tag);
    }

    private static bool IsExpired(LeaseState lease, DateTime modified, DateTime now) =>
        now - modified > TimeSpan.FromSeconds(lease.TtlSeconds) + Precision;

    private static DateTime Modified(DateTime? value) =>
        value?.ToUniversalTime() ?? throw new InvalidOperationException("The store did not report when an object changed.");

    // The store's time, so clock differences between nodes do not matter.
    private async ValueTask<DateTime> NowAsync(CancellationToken cancellationToken)
    {
        if (_clock is not { } clock)
        {
            const string key = "cluster/clock";
            await client.PutObjectAsync(
                new PutObjectRequest { BucketName = bucket, Key = key, ContentBody = "" }, cancellationToken);
            var metadata = await client.GetObjectMetadataAsync(bucket, key, cancellationToken);
            _clock = clock = new Anchor(Modified(metadata.LastModified), Stopwatch.GetTimestamp());
        }

        return clock.Time + Stopwatch.GetElapsedTime(clock.Timestamp);
    }

    // Some S3-compatible stores accept the conditions and ignore them, which would let two nodes hold one lease.
    private async Task VerifyConditionalWritesAsync(CancellationToken cancellationToken)
    {
        const string key = "cluster/conditional-write-probe";
        await IsRefusedAsync(null);
        if (!await IsRefusedAsync(null) || !await IsRefusedAsync("\"00000000000000000000000000000000\""))
        {
            throw new InvalidOperationException(
                $"The store behind bucket '{bucket}' does not enforce conditional writes, which leases rely on.");
        }

        async Task<bool> IsRefusedAsync(string? ifMatch)
        {
            try
            {
                await PutAsync(key, Guid.NewGuid().ToString("N"), ifMatch, cancellationToken);
                return false;
            }
            catch (AmazonS3Exception exception)
                when (exception.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict)
            {
                return true;
            }
        }
    }

    private async Task<string> PutAsync(string key, string body, string? ifMatch, CancellationToken cancellationToken)
    {
        var request = new PutObjectRequest { BucketName = bucket, Key = key, ContentBody = body };
        if (ifMatch is null)
        {
            request.IfNoneMatch = "*";
        }
        else
        {
            request.IfMatch = ifMatch;
        }

        return (await client.PutObjectAsync(request, cancellationToken)).ETag;
    }

    /// <returns>The new ETag, or null if the object changed in the meantime.</returns>
    private async Task<string?> TryPutAsync(
        string key, LeaseState state, string? ifMatch, CancellationToken cancellationToken)
    {
        var body = JsonSerializer.Serialize(state);
        try
        {
            return await PutAsync(key, body, ifMatch, cancellationToken);
        }
        catch (AmazonS3Exception exception) when (
            exception.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict
            || exception.ErrorCode == "NoSuchKey")
        {
            // A request retried after it had succeeded is refused too.
            return await TryGetAsync<LeaseState>(key, cancellationToken) is { } current
                && current.Value.Nonce == state.Nonce
                    ? current.Tag
                    : null;
        }
    }

    private async Task<(T Value, string Tag, DateTime Modified)?> TryGetAsync<T>(
        string key, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await client.GetObjectAsync(bucket, key, cancellationToken);
            var value = await JsonSerializer.DeserializeAsync<T>(response.ResponseStream, cancellationToken: cancellationToken);
            return (value!, response.ETag, Modified(response.LastModified));
        }
        catch (AmazonS3Exception exception) when (exception.ErrorCode == "NoSuchKey")
        {
            return null;
        }
    }

    private async Task<List<S3Object>> ListAsync(string prefix, CancellationToken cancellationToken)
    {
        var request = new ListObjectsV2Request { BucketName = bucket, Prefix = prefix };
        var objects = new List<S3Object>();
        ListObjectsV2Response response;
        do
        {
            response = await client.ListObjectsV2Async(request, cancellationToken);
            objects.AddRange(response.S3Objects ?? []);
            request.ContinuationToken = response.NextContinuationToken;
        }
        while (response.IsTruncated == true);

        return objects;
    }

    private sealed record Anchor(DateTime Time, long Timestamp);

    private sealed record NodeState(string Address, double TtlSeconds);

    // The nonce makes every write different, and with it the ETag.
    private sealed record LeaseState(long Epoch, ClusterNode? Owner, double TtlSeconds, Guid Nonce);

    private sealed class Lease(S3ClusterStore store, string key, LeaseState state, string tag) : IPartitionLease
    {
        private string _tag = tag;

        public long Epoch => state.Epoch;

        public async ValueTask<bool> RenewAsync(CancellationToken cancellationToken) =>
            await RewriteAsync(state.Owner, cancellationToken);

        public async ValueTask ReleaseAsync(CancellationToken cancellationToken) =>
            await RewriteAsync(null, cancellationToken);

        private async Task<bool> RewriteAsync(ClusterNode? owner, CancellationToken cancellationToken)
        {
            for (var attempt = 0; attempt < 3; attempt++)
            {
                var next = state with { Owner = owner, Nonce = Guid.NewGuid() };
                if (await store.TryPutAsync(key, next, _tag, cancellationToken) is { } written)
                {
                    // Kept after a release, so that a late renewal cannot take the lease back.
                    _tag = owner is null ? _tag : written;
                    return true;
                }

                // A renewal that overlapped or was cancelled leaves the ETag behind while the lease is still this one.
                if (await store.TryGetAsync<LeaseState>(key, cancellationToken) is not { } current
                    || current.Value.Epoch != state.Epoch
                    || current.Value.Owner != state.Owner)
                {
                    return false;
                }

                _tag = current.Tag;
            }

            return false;
        }
    }
}
