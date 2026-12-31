using Grpc.Core;
using Rotor.Client;

var address = Setting("ROTOR_ADDRESS", "http://localhost:8080");
var name = Setting("CLIENT_NAME", "csharp");
var queue = Setting("QUEUE", name);
var taskCount = Number("TASKS", 10_000);
var payloadBytes = Number("PAYLOAD_BYTES", 256);
var prefetch = Number("PREFETCH", 2_000);
var processingMs = Number("PROCESSING_MS", 5);
var minDelayMs = Number("RESCHEDULE_MIN_MS", 1_000);
var maxDelayMs = Math.Max(minDelayMs, Number("RESCHEDULE_MAX_MS", 9_000));
var pastRatio = double.Parse(Setting("PAST_RATIO", "0.02"), System.Globalization.CultureInfo.InvariantCulture);
var initialSpreadMs = Number("INITIAL_SPREAD_MS", maxDelayMs);
var seedConcurrency = Math.Max(1, Number("SEED_CONCURRENCY", 8));

using var stop = new CancellationTokenSource();
using var sigterm = System.Runtime.InteropServices.PosixSignalRegistration.Create(
    System.Runtime.InteropServices.PosixSignal.SIGTERM,
    context =>
    {
        context.Cancel = true;
        stop.Cancel();
    });
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    stop.Cancel();
};

using var client = new RotorClient(new RotorClientOptions
{
    Address = address,
    Token = Setting("ROTOR_TOKEN", "")
});

long received = 0, accepted = 0, rejected = 0, seeded = 0;
int claimed = 0;

var reporting = ReportAsync();
try
{
    await RetryAsync(() => client.CreateQueueAsync(queue, stop.Token));
    // Consuming while seeding keeps the tasks that fall due during a long seed from piling up.
    var consuming = client.ConsumeAsync(
        queue,
        ProcessAsync,
        new ConsumeOptions
        {
            Consumer = name,
            MaxInFlight = prefetch,
            OnAcknowledged = ack => Interlocked.Increment(
                ref ack.Status == AcknowledgmentStatus.Accepted ? ref accepted : ref rejected)
        },
        stop.Token);
    await Task.WhenAll(Enumerable.Range(0, seedConcurrency).Select(_ => SeedAsync()));
    Console.WriteLine($"Seeded {taskCount} tasks in queue {queue}.");
    await consuming;
}
catch (Exception exception) when (stop.IsCancellationRequested
    && exception is OperationCanceledException or RpcException { StatusCode: StatusCode.Cancelled })
{
}

await reporting;

async Task SeedAsync()
{
    const int batchSize = 500;
    var payload = new byte[payloadBytes];
    int first;
    while ((first = Interlocked.Add(ref claimed, batchSize) - batchSize) < taskCount)
    {
        var tasks = Enumerable.Range(first, Math.Min(batchSize, taskCount - first)).Select(i => new NewRotorTask(
            $"{name}-{i}",
            payload,
            DateTimeOffset.UtcNow.AddMilliseconds(Random.Shared.Next(0, initialSpreadMs + 1)))).ToList();
        // Repeating it is harmless: existing tasks are left untouched.
        await RetryAsync(() => client.EnqueueAsync(queue, tasks, stop.Token));
        Interlocked.Add(ref seeded, tasks.Count);
    }
}

async Task RetryAsync(Func<Task> call)
{
    while (true)
    {
        try
        {
            await call();
            return;
        }
        catch (RpcException exception) when (!stop.IsCancellationRequested)
        {
            Console.WriteLine($"Seeding failed, retrying: {exception.Status.Detail}");
            await Task.Delay(1000, stop.Token);
            if (exception.StatusCode == StatusCode.NotFound)
            {
                await RetryAsync(() => client.CreateQueueAsync(queue, stop.Token));
            }
        }
    }
}

async Task<TaskResult> ProcessAsync(RotorTask task, CancellationToken cancellationToken)
{
    Interlocked.Increment(ref received);
    if (processingMs > 0)
    {
        await Task.Delay(processingMs, cancellationToken);
    }

    if (Random.Shared.NextDouble() < pastRatio)
    {
        return TaskResult.Reschedule(TimeSpan.FromMilliseconds(-Random.Shared.Next(1, 1000)));
    }

    // With a fixed period the next run keeps the task's phase, skipping the runs that were missed.
    if (minDelayMs == maxDelayMs && minDelayMs > 0)
    {
        var late = Math.Max(0, (long)(DateTimeOffset.UtcNow - task.ScheduledAt).TotalMilliseconds);
        return TaskResult.Reschedule(task.ScheduledAt.AddMilliseconds((late / minDelayMs + 1) * minDelayMs));
    }

    var delayMs = Random.Shared.Next(minDelayMs, maxDelayMs + 1);
    return TaskResult.Reschedule(TimeSpan.FromMilliseconds(delayMs));
}

async Task ReportAsync()
{
    using var timer = new PeriodicTimer(TimeSpan.FromSeconds(5));
    long lastReceived = 0;
    try
    {
        while (await timer.WaitForNextTickAsync(stop.Token))
        {
            var total = Interlocked.Read(ref received);
            Console.WriteLine(
                $"received={total} rate={(total - lastReceived) / 5}/s accepted={Interlocked.Read(ref accepted)} rejected={Interlocked.Read(ref rejected)}");
            lastReceived = total;
            var created = Interlocked.Read(ref seeded);
            if (created < taskCount)
            {
                Console.WriteLine($"seeding {created}/{taskCount}");
            }
        }
    }
    catch (OperationCanceledException)
    {
    }
}

static string Setting(string key, string fallback) =>
    Environment.GetEnvironmentVariable(key) is { Length: > 0 } value ? value : fallback;

static int Number(string key, int fallback) => int.Parse(Setting(key, fallback.ToString()));
