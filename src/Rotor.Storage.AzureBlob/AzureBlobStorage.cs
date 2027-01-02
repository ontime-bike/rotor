using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Rotor.Core;
using Rotor.Core.Storage;

namespace Rotor.Storage.AzureBlob;

/// <summary>
/// Layout: partition-count, queues/{hex of name} and partitions/{id}/{manifest, snapshot-*, wal-*}. The manifest names the owning epoch,
/// the current snapshot and the WAL segments. It is only replaced, and segments are only appended to, on condition
/// that nobody else changed them since this writer last did. A new owner changes both, which fences off the old one.
/// </summary>
public sealed class AzureBlobStorage(BlobContainerClient container) : IRotorStorage
{
    public AzureBlobStorage(string connectionString, string containerName)
        : this(new BlobContainerClient(connectionString, containerName))
    {
    }

    // The service's limit on the blocks of one blob.
    internal int MaxSegmentBlocks { get; init; } = 50_000;

    // Bounds what a failed download has to repeat. A larger batch gets a segment to itself.
    internal long MaxSegmentBytes { get; init; } = 64 * 1024 * 1024;

    public async ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken)
    {
        await container.CreateIfNotExistsAsync(cancellationToken: cancellationToken);
        var blob = container.GetBlobClient("partition-count");
        try
        {
            await blob.UploadAsync(
                BinaryData.FromString(partitionCount.ToString(CultureInfo.InvariantCulture)),
                new BlobUploadOptions { Conditions = new BlobRequestConditions { IfNoneMatch = ETag.All } },
                cancellationToken);
            return;
        }
        catch (RequestFailedException exception) when (exception.Status is 409 or 412)
        {
        }

        var content = await blob.DownloadContentAsync(cancellationToken);
        var stored = int.Parse(content.Value.Content.ToString(), CultureInfo.InvariantCulture);
        if (stored != partitionCount)
        {
            throw new InvalidOperationException(
                $"Container '{container.Name}' was created with {stored} partitions and cannot be opened with {partitionCount}.");
        }
    }

    private const string QueuePrefix = "queues/";

    public async ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken)
    {
        List<QueueId> queues = [];
        try
        {
            await foreach (var blob in container.GetBlobsAsync(
                new GetBlobsOptions { Prefix = QueuePrefix, Traits = BlobTraits.Metadata }, cancellationToken))
            {
                queues.Add(new QueueId(
                    Encoding.UTF8.GetString(Convert.FromHexString(blob.Name.AsSpan(QueuePrefix.Length))),
                    long.Parse(blob.Metadata["generation"], CultureInfo.InvariantCulture)));
            }
        }
        catch (RequestFailedException exception) when (exception.ErrorCode == BlobErrorCode.ContainerNotFound)
        {
        }

        return queues;
    }

    public async ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken)
    {
        await container.CreateIfNotExistsAsync(cancellationToken: cancellationToken);
        try
        {
            await QueueBlob(queue.Name).UploadAsync(
                BinaryData.FromString(""),
                new BlobUploadOptions
                {
                    Metadata = new Dictionary<string, string>
                    {
                        ["generation"] = queue.Generation.ToString(CultureInfo.InvariantCulture)
                    },
                    Conditions = new BlobRequestConditions { IfNoneMatch = ETag.All }
                },
                cancellationToken);
            return true;
        }
        catch (RequestFailedException exception) when (exception.Status is 409 or 412)
        {
            return false;
        }
    }

    public async ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken)
    {
        try
        {
            await QueueBlob(name).DeleteAsync(cancellationToken: cancellationToken);
            return true;
        }
        catch (RequestFailedException exception) when (exception.Status == 404)
        {
            return false;
        }
    }

    private BlobClient QueueBlob(string name) =>
        container.GetBlobClient(QueuePrefix + Convert.ToHexString(Encoding.UTF8.GetBytes(name)));

    public async ValueTask<IPartitionStorage> OpenPartitionAsync(
        int partitionId, long epoch, CancellationToken cancellationToken)
    {
        var partition = new Partition(container, partitionId, epoch, MaxSegmentBlocks, MaxSegmentBytes);
        await partition.TakeOverAsync(cancellationToken);
        return partition;
    }

    private sealed record Manifest(long Epoch, string? Snapshot, List<string> Segments);

    private sealed class Partition(
        BlobContainerClient container, int partitionId, long epoch, int maxBlocks, long maxBytes) : IPartitionStorage
    {
        // The service's limit on one append block.
        private const int MaxBlockBytes = 4 * 1024 * 1024;

        private const int SnapshotBlockBytes = 8 * 1024 * 1024;

        private readonly string _prefix = string.Create(CultureInfo.InvariantCulture, $"partitions/{partitionId}/");
        private Manifest _manifest = new(epoch, null, []);
        private ETag _manifestTag;
        private AppendBlobClient? _segment;
        private ETag _segmentTag;
        private int _blocks;
        private long _bytes;

        private BlobClient ManifestBlob => container.GetBlobClient(_prefix + "manifest");

        public async Task TakeOverAsync(CancellationToken cancellationToken)
        {
            for (var attempt = 1; ; attempt++)
            {
                Manifest current;
                BlobRequestConditions condition;
                try
                {
                    var content = (await ManifestBlob.DownloadContentAsync(cancellationToken)).Value;
                    current = content.Content.ToObjectFromJson<Manifest>()!;
                    condition = new BlobRequestConditions { IfMatch = content.Details.ETag };
                }
                catch (RequestFailedException exception) when (exception.Status == 404)
                {
                    current = new Manifest(epoch, null, []);
                    condition = new BlobRequestConditions { IfNoneMatch = ETag.All };
                }

                if (current.Epoch > epoch)
                {
                    throw new StaleEpochException(partitionId, epoch);
                }

                try
                {
                    await WriteManifestAsync(current with { Epoch = epoch }, condition, cancellationToken);
                    break;
                }
                catch (StaleEpochException) when (attempt < 10)
                {
                    // The previous owner changed it in between.
                }
            }

            // Changes each segment's ETag, so appends still coming from the previous owner fail.
            foreach (var name in _manifest.Segments)
            {
                await container.GetAppendBlobClient(name).SetMetadataAsync(
                    new Dictionary<string, string> { ["sealedby"] = $"{epoch}_{Guid.NewGuid():N}" },
                    cancellationToken: cancellationToken);
            }
        }

        public async ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            _manifest.Snapshot is { } name ? await OpenAsync(name, cancellationToken) : null;

        public async IAsyncEnumerable<Stream> ReadWalAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            foreach (var name in _manifest.Segments.ToArray())
            {
                yield return await OpenAsync(name, cancellationToken);
            }
        }

        public async ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken)
        {
            // Decided for the whole batch, so that no record is split between two segments.
            var blocks = (batch.Length + MaxBlockBytes - 1) / MaxBlockBytes;
            if (_segment is null || _blocks + blocks > maxBlocks || _bytes + batch.Length > maxBytes)
            {
                await StartSegmentAsync(cancellationToken);
            }

            // A crash between blocks leaves a torn tail, which recovery drops.
            for (var offset = 0; offset < batch.Length; offset += MaxBlockBytes)
            {
                var block = batch.Slice(offset, Math.Min(MaxBlockBytes, batch.Length - offset));
                try
                {
                    using var stream = new MemoryStream(block.ToArray(), writable: false);
                    var appended = await _segment!.AppendBlockAsync(
                        stream,
                        new AppendBlobAppendBlockOptions
                        {
                            Conditions = new AppendBlobRequestConditions { IfMatch = _segmentTag }
                        },
                        cancellationToken);
                    _segmentTag = appended.Value.ETag;
                    _blocks++;
                    _bytes += block.Length;
                }
                catch (RequestFailedException exception) when (exception.Status == 412)
                {
                    throw new StaleEpochException(partitionId, epoch, exception);
                }
            }
        }

        public async ValueTask WriteSnapshotAsync(
            Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
        {
            var name = NewBlobName("snapshot");
            await UploadSnapshotAsync(container.GetBlockBlobClient(name), write, cancellationToken);
            var discarded = _manifest.Segments.Append(_manifest.Snapshot).OfType<string>().ToList();

            // The single step that publishes the snapshot and discards the WAL.
            await WriteManifestAsync(
                new Manifest(epoch, name, []), new BlobRequestConditions { IfMatch = _manifestTag }, cancellationToken);
            _segment = null;
            foreach (var old in discarded)
            {
                await container.DeleteBlobIfExistsAsync(old, cancellationToken: cancellationToken);
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        // The service discards by itself the blocks of an upload that is never committed.
        private static async Task UploadSnapshotAsync(
            BlockBlobClient blob, Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
        {
            var blocks = new List<string>();
            using var chunks = new ChunkedWriteStream(SnapshotBlockBytes, StageAsync);
            await write(chunks, cancellationToken);
            if (blocks.Count == 0)
            {
                using var whole = AsStream(chunks.Remainder);
                await blob.UploadAsync(whole, cancellationToken: cancellationToken);
                return;
            }

            await StageAsync(chunks.Remainder, cancellationToken);
            await blob.CommitBlockListAsync(blocks, cancellationToken: cancellationToken);

            async ValueTask StageAsync(ReadOnlyMemory<byte> chunk, CancellationToken token)
            {
                // The ids of one blob must all have the same length.
                var id = Convert.ToBase64String(Encoding.ASCII.GetBytes(blocks.Count.ToString("D8", CultureInfo.InvariantCulture)));
                using var stream = AsStream(chunk);
                await blob.StageBlockAsync(id, stream, cancellationToken: token);
                blocks.Add(id);
            }
        }

        private static MemoryStream AsStream(ReadOnlyMemory<byte> bytes) =>
            MemoryMarshal.TryGetArray(bytes, out var array)
                ? new MemoryStream(array.Array!, array.Offset, array.Count, writable: false)
                : new MemoryStream(bytes.ToArray(), writable: false);

        private string NewBlobName(string kind) =>
            string.Create(CultureInfo.InvariantCulture, $"{_prefix}{kind}-{epoch:D20}-{Guid.NewGuid():N}");

        private async Task StartSegmentAsync(CancellationToken cancellationToken)
        {
            var name = NewBlobName("wal");
            var segment = container.GetAppendBlobClient(name);
            var created = await segment.CreateAsync(new AppendBlobCreateOptions(), cancellationToken);

            // Listed before it holds anything, so a new owner finds everything that was ever durable.
            await WriteManifestAsync(
                _manifest with { Segments = [.. _manifest.Segments, name] },
                new BlobRequestConditions { IfMatch = _manifestTag },
                cancellationToken);
            _segment = segment;
            _segmentTag = created.Value.ETag;
            _blocks = 0;
            _bytes = 0;
        }

        private async Task WriteManifestAsync(
            Manifest next, BlobRequestConditions condition, CancellationToken cancellationToken)
        {
            try
            {
                var written = await ManifestBlob.UploadAsync(
                    BinaryData.FromString(JsonSerializer.Serialize(next)),
                    new BlobUploadOptions { Conditions = condition },
                    cancellationToken);
                _manifest = next;
                _manifestTag = written.Value.ETag;
            }
            catch (RequestFailedException exception) when (exception.Status is 409 or 412)
            {
                throw new StaleEpochException(partitionId, epoch, exception);
            }
        }

        private async Task<Stream> OpenAsync(string name, CancellationToken cancellationToken) =>
            (await container.GetBlobClient(name).DownloadStreamingAsync(cancellationToken: cancellationToken))
                .Value.Content;
    }
}
