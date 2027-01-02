using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Amazon.S3;
using Amazon.S3.Model;
using Rotor.Core;
using Rotor.Core.Storage;

namespace Rotor.Storage.S3;

/// <summary>
/// Layout: partition-count, queues/{hex of name} and partitions/{id}/{manifest, snapshot-*, wal/{log}/{sequence}}.
/// Objects cannot be appended to, so each flush writes one object at the next position of the writer's own log, on
/// condition that the position is free. The manifest names the owning epoch, the current snapshot and the logs. A new
/// owner takes the manifest and then fills the next position of every older log with an empty object, which fences off
/// its writer. Those seals are never deleted. Needs a store that enforces If-None-Match and If-Match on writes.
/// </summary>
public sealed class S3Storage(IAmazonS3 client, string bucket) : IRotorStorage
{
    private const string QueuePrefix = "queues/";
    private const int Concurrency = 16;

    // Above the 5 MiB that every part but the last must reach.
    private const int PartBytes = 8 * 1024 * 1024;

    private readonly ConcurrentDictionary<string, (string Tag, QueueId Queue)> _queues = new();

    public async ValueTask InitializeAsync(int partitionCount, CancellationToken cancellationToken)
    {
        await EnsureBucketAsync(cancellationToken);
        await VerifyConditionalWritesAsync(cancellationToken);
        var count = Encoding.UTF8.GetBytes(partitionCount.ToString(CultureInfo.InvariantCulture));
        if (await TryPutAsync("partition-count", count, null, cancellationToken) is not null)
        {
            return;
        }

        var stored = await TryGetAsync("partition-count", cancellationToken)
            ?? throw new InvalidOperationException($"Could not create the partition count in bucket '{bucket}'.");
        throw new InvalidOperationException(
            $"Bucket '{bucket}' was created with {Encoding.UTF8.GetString(stored.Body)} partitions and cannot be opened with {partitionCount}.");
    }

    public async ValueTask<IReadOnlyList<QueueId>> ListQueuesAsync(CancellationToken cancellationToken)
    {
        List<S3Object> objects;
        try
        {
            objects = await ListAsync(QueuePrefix, null, cancellationToken);
        }
        catch (AmazonS3Exception exception) when (exception.ErrorCode == "NoSuchBucket")
        {
            return [];
        }

        foreach (var gone in _queues.Keys.Except(objects.Select(item => item.Key)))
        {
            _queues.TryRemove(gone, out _);
        }

        var queues = new List<QueueId>(objects.Count);
        foreach (var item in objects)
        {
            // A listing carries no content, so each definition is read once and remembered until it changes.
            if (!_queues.TryGetValue(item.Key, out var known) || known.Tag != item.ETag)
            {
                if (await TryGetAsync(item.Key, cancellationToken) is not { } found)
                {
                    continue;
                }

                var name = Encoding.UTF8.GetString(Convert.FromHexString(item.Key.AsSpan(QueuePrefix.Length)));
                var generation = long.Parse(Encoding.UTF8.GetString(found.Body), CultureInfo.InvariantCulture);
                _queues[item.Key] = known = (found.Tag, new QueueId(name, generation));
            }

            queues.Add(known.Queue);
        }

        return queues;
    }

    public async ValueTask<bool> CreateQueueAsync(QueueId queue, CancellationToken cancellationToken)
    {
        await EnsureBucketAsync(cancellationToken);
        var generation = Encoding.UTF8.GetBytes(queue.Generation.ToString(CultureInfo.InvariantCulture));
        return await TryPutAsync(QueueKey(queue.Name), generation, null, cancellationToken) is not null;
    }

    public async ValueTask<bool> DeleteQueueAsync(string name, CancellationToken cancellationToken)
    {
        // Deleting succeeds whether or not the object exists.
        try
        {
            await client.GetObjectMetadataAsync(bucket, QueueKey(name), cancellationToken);
        }
        catch (AmazonS3Exception exception) when (exception.StatusCode == HttpStatusCode.NotFound)
        {
            return false;
        }

        await client.DeleteObjectAsync(bucket, QueueKey(name), cancellationToken);
        return true;
    }

    public async ValueTask<IPartitionStorage> OpenPartitionAsync(
        int partitionId, long epoch, CancellationToken cancellationToken)
    {
        var partition = new Partition(this, partitionId, epoch);
        await partition.TakeOverAsync(cancellationToken);
        return partition;
    }

    private static string QueueKey(string name) => QueuePrefix + Convert.ToHexString(Encoding.UTF8.GetBytes(name));

    private async Task EnsureBucketAsync(CancellationToken cancellationToken)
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
    }

    // Some S3-compatible stores accept the conditions and ignore them, which would silently disable fencing.
    private async Task VerifyConditionalWritesAsync(CancellationToken cancellationToken)
    {
        const string key = "conditional-write-probe";
        await IsRefusedAsync(null);
        if (!await IsRefusedAsync(null) || !await IsRefusedAsync("\"00000000000000000000000000000000\""))
        {
            throw new InvalidOperationException(
                $"The store behind bucket '{bucket}' does not enforce conditional writes, which fencing relies on.");
        }

        async Task<bool> IsRefusedAsync(string? ifMatch)
        {
            try
            {
                await PutAsync(key, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString("N")), ifMatch, cancellationToken);
                return false;
            }
            catch (AmazonS3Exception exception)
                when (exception.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict)
            {
                return true;
            }
        }
    }

    // In parts once it outgrows one, so that no more than a part is held. The key must be new.
    private async Task UploadAsync(
        string key, Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
    {
        string? uploadId = null;
        var parts = new List<PartETag>();
        try
        {
            using var chunks = new ChunkedWriteStream(PartBytes, UploadPartAsync);
            await write(chunks, cancellationToken);
            if (uploadId is null)
            {
                await PutAsync(key, chunks.Remainder, null, cancellationToken);
                return;
            }

            await UploadPartAsync(chunks.Remainder, cancellationToken);
            await client.CompleteMultipartUploadAsync(
                new CompleteMultipartUploadRequest { BucketName = bucket, Key = key, UploadId = uploadId, PartETags = parts },
                cancellationToken);
        }
        catch when (uploadId is not null)
        {
            await AbortAsync(key, uploadId);
            throw;
        }

        async ValueTask UploadPartAsync(ReadOnlyMemory<byte> chunk, CancellationToken token)
        {
            uploadId ??= (await client.InitiateMultipartUploadAsync(bucket, key, token)).UploadId;
            using var stream = AsStream(chunk);
            var number = parts.Count + 1;
            var part = await client.UploadPartAsync(
                new UploadPartRequest
                {
                    BucketName = bucket, Key = key, UploadId = uploadId, PartNumber = number, InputStream = stream
                },
                token);
            parts.Add(new PartETag(part));
        }
    }

    // The parts of an upload that is neither completed nor aborted are kept, and billed, indefinitely.
    private async Task AbortAsync(string key, string uploadId)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            await client.AbortMultipartUploadAsync(bucket, key, uploadId, deadline.Token);
        }
        catch (Exception exception) when (exception is AmazonS3Exception or HttpRequestException or OperationCanceledException)
        {
            // The failure that led here is the one to report.
        }
    }

    private static MemoryStream AsStream(ReadOnlyMemory<byte> bytes) =>
        MemoryMarshal.TryGetArray(bytes, out var array)
            ? new MemoryStream(array.Array!, array.Offset, array.Count, writable: false)
            : new MemoryStream(bytes.ToArray(), writable: false);

    // Writes only if the object still has the ETag, or does not exist when none is given.
    private async Task<string> PutAsync(
        string key, ReadOnlyMemory<byte> body, string? ifMatch, CancellationToken cancellationToken)
    {
        using var stream = AsStream(body);
        var request = new PutObjectRequest { BucketName = bucket, Key = key, InputStream = stream };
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

    /// <returns>The new ETag, or null if the condition did not hold.</returns>
    private async Task<string?> TryPutAsync(
        string key, ReadOnlyMemory<byte> body, string? ifMatch, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await PutAsync(key, body, ifMatch, cancellationToken);
            }
            catch (AmazonS3Exception exception) when (exception.StatusCode == HttpStatusCode.Conflict && attempt < 5)
            {
                // S3 asks for a retry when conditional writes to one key overlap.
                await Task.Delay(50 * attempt, cancellationToken);
            }
            catch (AmazonS3Exception exception) when (
                exception.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict
                || exception.ErrorCode == "NoSuchKey")
            {
                // A request retried after it had succeeded is refused too.
                return await TryGetAsync(key, cancellationToken) is { } current && current.Body.AsSpan().SequenceEqual(body.Span)
                    ? current.Tag
                    : null;
            }
        }
    }

    private async Task<(byte[] Body, string Tag)?> TryGetAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await client.GetObjectAsync(bucket, key, cancellationToken);
            var body = new byte[response.ContentLength];
            await response.ResponseStream.ReadExactlyAsync(body, cancellationToken);
            return (body, response.ETag);
        }
        catch (AmazonS3Exception exception) when (exception.ErrorCode == "NoSuchKey")
        {
            return null;
        }
    }

    private async Task<Stream> OpenAsync(string key, CancellationToken cancellationToken) =>
        (await client.GetObjectAsync(bucket, key, cancellationToken)).ResponseStream;

    private Task DeleteAsync(string key, CancellationToken cancellationToken) =>
        client.DeleteObjectAsync(bucket, key, cancellationToken);

    private async Task<byte[]> DownloadAsync(string key, CancellationToken cancellationToken) =>
        (await TryGetAsync(key, cancellationToken) ?? throw new IOException($"Object '{key}' is missing.")).Body;

    private async Task<List<S3Object>> ListAsync(string prefix, string? startAfter, CancellationToken cancellationToken)
    {
        var request = new ListObjectsV2Request { BucketName = bucket, Prefix = prefix, StartAfter = startAfter };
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

    private sealed record Log(string Prefix, long Start, long? End);

    private sealed record Manifest(long Epoch, string? Snapshot, List<Log> Logs);

    private sealed class Partition(S3Storage storage, int partitionId, long epoch) : IPartitionStorage
    {
        private readonly string _prefix = string.Create(CultureInfo.InvariantCulture, $"partitions/{partitionId}/");
        private readonly string _id = string.Create(CultureInfo.InvariantCulture, $"{epoch:D20}-{Guid.NewGuid():N}");
        private Manifest _manifest = new(epoch, null, []);
        private string? _manifestTag;
        private long _next = 1;

        private string LogPrefix => $"{_prefix}wal/{_id}/";

        public async Task TakeOverAsync(CancellationToken cancellationToken)
        {
            for (var attempt = 1; ; attempt++)
            {
                var found = await storage.TryGetAsync(_prefix + "manifest", cancellationToken);
                var current = found is { } value
                    ? JsonSerializer.Deserialize<Manifest>(value.Body)!
                    : new Manifest(epoch, null, []);
                if (current.Epoch > epoch)
                {
                    throw new StaleEpochException(partitionId, epoch);
                }

                _manifestTag = found?.Tag;
                try
                {
                    // Listed before it holds anything, so a new owner finds everything that was ever durable.
                    await WriteManifestAsync(
                        current with { Epoch = epoch, Logs = [.. current.Logs, new Log(LogPrefix, 1, null)] },
                        cancellationToken);
                    break;
                }
                catch (StaleEpochException) when (attempt < 10)
                {
                    // The previous owner changed it in between.
                }
            }

            var logs = new List<Log>();
            foreach (var log in _manifest.Logs)
            {
                var sealedLog = log.Prefix == LogPrefix || log.End is not null
                    ? log
                    : log with { End = await SealAsync(log, cancellationToken) };
                if (sealedLog.End != sealedLog.Start)
                {
                    logs.Add(sealedLog);
                }
            }

            if (!logs.SequenceEqual(_manifest.Logs))
            {
                await WriteManifestAsync(_manifest with { Logs = logs }, cancellationToken);
            }
        }

        public async ValueTask<Stream?> ReadSnapshotAsync(CancellationToken cancellationToken) =>
            _manifest.Snapshot is { } key
                ? await storage.OpenAsync(key, cancellationToken)
                : null;

        public async IAsyncEnumerable<Stream> ReadWalAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            // Fetched ahead, because recovery reads one object per flush.
            var pending = new Queue<Task<byte[]>>();
            foreach (var log in _manifest.Logs.ToArray())
            {
                foreach (var key in await SegmentsAsync(log, cancellationToken))
                {
                    pending.Enqueue(storage.DownloadAsync(key, cancellationToken));
                    if (pending.Count == Concurrency)
                    {
                        yield return new MemoryStream(await pending.Dequeue(), writable: false);
                    }
                }
            }

            while (pending.Count > 0)
            {
                yield return new MemoryStream(await pending.Dequeue(), writable: false);
            }
        }

        public async ValueTask AppendWalAsync(ReadOnlyMemory<byte> batch, CancellationToken cancellationToken)
        {
            // An empty object is a seal.
            if (batch.IsEmpty)
            {
                return;
            }

            if (await storage.TryPutAsync(Key(LogPrefix, _next), batch, null, cancellationToken) is null)
            {
                throw new StaleEpochException(partitionId, epoch);
            }

            _next++;
        }

        public async ValueTask WriteSnapshotAsync(
            Func<Stream, CancellationToken, ValueTask> write, CancellationToken cancellationToken)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"{_prefix}snapshot-{epoch:D20}-{Guid.NewGuid():N}");
            await storage.UploadAsync(key, write, cancellationToken);
            var discarded = _manifest;

            // The single step that publishes the snapshot and discards the WAL.
            await WriteManifestAsync(
                new Manifest(epoch, key, [new Log(LogPrefix, _next, null)]), cancellationToken);

            var old = new List<string>();
            foreach (var log in discarded.Logs)
            {
                old.AddRange(await SegmentsAsync(log.Prefix == LogPrefix ? log with { End = _next } : log, cancellationToken));
            }

            if (discarded.Snapshot is { } previous)
            {
                old.Add(previous);
            }

            // One by one, because not every S3-compatible store has the bulk delete.
            await Parallel.ForEachAsync(
                old,
                new ParallelOptions { MaxDegreeOfParallelism = Concurrency, CancellationToken = cancellationToken },
                async (item, token) => await storage.DeleteAsync(item, token));
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private static string Key(string log, long sequence) =>
            log + sequence.ToString("D20", CultureInfo.InvariantCulture);

        private static long Sequence(S3Object item) =>
            long.Parse(item.Key.AsSpan(item.Key.LastIndexOf('/') + 1), CultureInfo.InvariantCulture);

        private async Task<IEnumerable<string>> SegmentsAsync(Log log, CancellationToken cancellationToken) =>
            (await storage.ListAsync(log.Prefix, Key(log.Prefix, log.Start - 1), cancellationToken))
                .Where(item => item.Size > 0 && (log.End is null || Sequence(item) < log.End))
                .Select(item => item.Key);

        /// <returns>The position of the seal.</returns>
        private async Task<long> SealAsync(Log log, CancellationToken cancellationToken)
        {
            var written = await storage.ListAsync(log.Prefix, Key(log.Prefix, log.Start - 1), cancellationToken);
            if (written.Count > 0 && written[^1].Size == 0)
            {
                return Sequence(written[^1]);
            }

            var position = written.Count > 0 ? Sequence(written[^1]) + 1 : log.Start;

            // The writer may take a position first; what it wrote there is then part of the log.
            while (await storage.TryPutAsync(Key(log.Prefix, position), ReadOnlyMemory<byte>.Empty, null, cancellationToken) is null)
            {
                position++;
            }

            return position;
        }

        private async Task WriteManifestAsync(Manifest next, CancellationToken cancellationToken)
        {
            _manifestTag = await storage.TryPutAsync(
                    _prefix + "manifest", JsonSerializer.SerializeToUtf8Bytes(next), _manifestTag, cancellationToken)
                ?? throw new StaleEpochException(partitionId, epoch);
            _manifest = next;
        }
    }
}
