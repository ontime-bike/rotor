using Rotor.Core;
using Rotor.Core.Storage;
using Rotor.Storage.AzureBlob;
using Rotor.Storage.FileSystem;
using Rotor.Storage.S3;

namespace Rotor.Integration.Tests;

internal static class SnapshotWrites
{
    public static ValueTask WriteSnapshotAsync(
        this IPartitionStorage partition, ReadOnlyMemory<byte> snapshot, CancellationToken cancellationToken) =>
        partition.WriteSnapshotAsync((stream, token) => stream.WriteAsync(snapshot, token), cancellationToken);
}

public sealed class SnapshotStreamingTests
{
    // One of a single upload, and one of several blocks or parts.
    private static readonly int[] TaskCounts = [3, 5000];

    [Fact]
    public async Task FileSystemStreamsSnapshots()
    {
        var directory = Directory.CreateTempSubdirectory("rotor-snapshot-");
        try
        {
            await VerifyAsync(new FileSystemStorage(directory.FullName));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public Task SharedMemoryStreamsSnapshots() => VerifyAsync(new SharedStorage());

    [AzuriteFact]
    public Task AzureStreamsSnapshots() =>
        VerifyAsync(new AzureBlobStorage(Azurite.ConnectionString, $"test-{Guid.NewGuid():N}"));

    [MinioFact]
    public Task S3StreamsSnapshots() => VerifyAsync(new S3Storage(Minio.Client(), $"test-{Guid.NewGuid():N}"));

    [MinioFact]
    public async Task AFailedS3SnapshotLeavesNoUploadBehind()
    {
        var bucket = $"test-{Guid.NewGuid():N}";
        var storage = new S3Storage(Minio.Client(), bucket);
        await storage.InitializeAsync(4, default);
        await using var partition = await storage.OpenPartitionAsync(0, 1, default);

        await Assert.ThrowsAsync<IOException>(async () => await partition.WriteSnapshotAsync(FailPartWayAsync, default));

        var uploads = await Minio.Client().ListMultipartUploadsAsync(bucket);
        Assert.Empty(uploads.MultipartUploads ?? []);
    }

    private static async Task VerifyAsync(IRotorStorage storage)
    {
        await storage.InitializeAsync(4, default);
        var epoch = 0;
        foreach (var count in TaskCounts)
        {
            var tasks = Enumerable.Range(0, count)
                .Select(i => new TaskItem(new QueueId("orders", 1), $"task-{i}", Payload(i), i, 1, TaskState.Scheduled, null))
                .ToList();
            await using (var writer = await storage.OpenPartitionAsync(0, ++epoch, default))
            {
                await writer.WriteSnapshotAsync(
                    (stream, token) => SnapshotCodec.WriteAsync(stream, 42, 3, tasks, token), default);
                await writer.AppendWalAsync(new byte[] { 1 }, default);

                // Neither replaces the snapshot nor discards the WAL.
                await Assert.ThrowsAsync<IOException>(
                    async () => await writer.WriteSnapshotAsync(FailPartWayAsync, default));
            }

            await using var reader = await storage.OpenPartitionAsync(0, ++epoch, default);
            var read = new List<TaskItem>();
            await using (var snapshot = (await reader.ReadSnapshotAsync(default))!)
            {
                Assert.Equal((42, 3), await SnapshotCodec.ReadAsync(snapshot, read.Add));
            }

            Assert.Equal(tasks.Select(t => t.TaskId), read.Select(t => t.TaskId));
            Assert.All(read.Zip(tasks), pair => Assert.True(pair.First.Payload.Span.SequenceEqual(pair.Second.Payload.Span)));
            var segments = 0;
            await foreach (var segment in reader.ReadWalAsync(default))
            {
                await segment.DisposeAsync();
                segments++;
            }

            Assert.Equal(1, segments);
        }
    }

    private static byte[] Payload(int seed)
    {
        var payload = new byte[4096];
        new Random(seed).NextBytes(payload);
        return payload;
    }

    private static async ValueTask FailPartWayAsync(Stream stream, CancellationToken cancellationToken)
    {
        await stream.WriteAsync(new byte[17 * 1024 * 1024], cancellationToken);
        throw new IOException("The snapshot failed.");
    }
}
