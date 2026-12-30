using System.Globalization;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;

namespace Rotor.Cluster.Distributed;

/// <summary>
/// One blob per partition, owned through its blob lease and carrying the epoch, and one blob per node, alive while it
/// keeps being rewritten. Lease durations must be between 15 and 60 seconds.
/// </summary>
public sealed class AzureBlobClusterStore(BlobContainerClient container) : IClusterStore
{
    private const string PartitionPrefix = "cluster/partitions/";
    private const string NodePrefix = "cluster/nodes/";

    public AzureBlobClusterStore(string connectionString, string containerName)
        : this(new BlobContainerClient(connectionString, containerName))
    {
    }

    public async ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken)
    {
        await container.CreateIfNotExistsAsync(cancellationToken: cancellationToken);
        for (var i = 0; i < partitionCount; i++)
        {
            try
            {
                await PartitionBlob(i).UploadAsync(
                    BinaryData.FromString(""),
                    new BlobUploadOptions { Conditions = new BlobRequestConditions { IfNoneMatch = ETag.All } },
                    cancellationToken);
            }
            catch (RequestFailedException exception) when (exception.Status is 409 or 412)
            {
            }
        }
    }

    public async ValueTask<IReadOnlyList<ClusterNode>> HeartbeatAsync(
        ClusterNode self, TimeSpan ttl, CancellationToken cancellationToken)
    {
        var written = await container.GetBlobClient(NodePrefix + self.Id).UploadAsync(
            BinaryData.FromString(""),
            new BlobUploadOptions
            {
                Metadata = new Dictionary<string, string>
                {
                    ["address"] = self.Address,
                    ["ttlseconds"] = ((int)ttl.TotalSeconds).ToString(CultureInfo.InvariantCulture)
                }
            },
            cancellationToken);

        // Both times are the service's, so clock differences between nodes do not matter.
        var now = written.Value.LastModified;
        var nodes = new List<ClusterNode>();
        await foreach (var blob in ListAsync(NodePrefix, cancellationToken))
        {
            var age = now - blob.Properties.LastModified!.Value;
            if (age.TotalSeconds <= int.Parse(blob.Metadata["ttlseconds"], CultureInfo.InvariantCulture))
            {
                nodes.Add(new ClusterNode(blob.Name[NodePrefix.Length..], blob.Metadata["address"]));
            }
            else if (age > TimeSpan.FromMinutes(10))
            {
                await container.DeleteBlobIfExistsAsync(blob.Name, cancellationToken: cancellationToken);
            }
        }

        return nodes;
    }

    public async ValueTask RemoveNodeAsync(string nodeId, CancellationToken cancellationToken) =>
        await container.DeleteBlobIfExistsAsync(NodePrefix + nodeId, cancellationToken: cancellationToken);

    public async ValueTask<IReadOnlyDictionary<int, ClusterNode>> GetOwnersAsync(CancellationToken cancellationToken)
    {
        var owners = new Dictionary<int, ClusterNode>();
        await foreach (var blob in ListAsync(PartitionPrefix, cancellationToken))
        {
            if (blob.Properties.LeaseState == LeaseState.Leased && blob.Metadata.TryGetValue("address", out var address))
            {
                owners[int.Parse(blob.Name[PartitionPrefix.Length..], CultureInfo.InvariantCulture)] =
                    new ClusterNode(blob.Metadata["owner"], address);
            }
        }

        return owners;
    }

    public async ValueTask<IPartitionLease?> TryAcquireAsync(
        int partitionId, ClusterNode owner, TimeSpan duration, CancellationToken cancellationToken)
    {
        var blob = PartitionBlob(partitionId);
        var lease = blob.GetBlobLeaseClient();
        try
        {
            await lease.AcquireAsync(duration, cancellationToken: cancellationToken);
        }
        catch (RequestFailedException exception) when (exception.Status == 409)
        {
            return null;
        }

        var conditions = new BlobRequestConditions { LeaseId = lease.LeaseId };
        var properties = await blob.GetPropertiesAsync(conditions, cancellationToken);
        var epoch = 1 + (properties.Value.Metadata.TryGetValue("epoch", out var previous)
            ? long.Parse(previous, CultureInfo.InvariantCulture)
            : 0);
        await blob.SetMetadataAsync(
            new Dictionary<string, string>
            {
                ["epoch"] = epoch.ToString(CultureInfo.InvariantCulture),
                ["owner"] = owner.Id,
                ["address"] = owner.Address
            },
            conditions,
            cancellationToken);
        return new Lease(lease, epoch);
    }

    private BlobClient PartitionBlob(int partitionId) =>
        container.GetBlobClient(PartitionPrefix + partitionId.ToString(CultureInfo.InvariantCulture));

    private AsyncPageable<BlobItem> ListAsync(string prefix, CancellationToken cancellationToken) =>
        container.GetBlobsAsync(BlobTraits.Metadata, BlobStates.None, prefix, cancellationToken);

    private sealed class Lease(BlobLeaseClient client, long epoch) : IPartitionLease
    {
        public long Epoch => epoch;

        public async ValueTask<bool> RenewAsync(CancellationToken cancellationToken)
        {
            try
            {
                await client.RenewAsync(cancellationToken: cancellationToken);
                return true;
            }
            catch (RequestFailedException exception) when (exception.Status is 404 or 409 or 412)
            {
                return false;
            }
        }

        public async ValueTask ReleaseAsync(CancellationToken cancellationToken)
        {
            try
            {
                await client.ReleaseAsync(cancellationToken: cancellationToken);
            }
            catch (RequestFailedException exception) when (exception.Status is 404 or 409 or 412)
            {
            }
        }
    }
}
