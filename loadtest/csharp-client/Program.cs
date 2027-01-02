using Grpc.Core;
using Rotor.Cli;
using Rotor.Client;

var address = Setting("ROTOR_ADDRESS", "http://localhost:8080");
var name = Setting("CLIENT_NAME", "csharp");
var queue = Setting("QUEUE", name);
// "queue:period,..." consumes existing tasks at a fixed period instead of seeding QUEUE.
var subscribed = Setting("SUBSCRIPTIONS", "");
var taskCount = Number("TASKS", 10_000);
var payloadBytes = Number("PAYLOAD_BYTES", 256);
var prefetch = Number("PREFETCH", 2_000);
var processingMs = Number("PROCESSING_MS", 5);
var minDelayMs = Number("RESCHEDULE_MIN_MS", 1_000);
var maxDelayMs = Math.Max(minDelayMs, Number("RESCHEDULE_MAX_MS", 9_000));
var pastRatio = double.Parse(Setting("PAST_RATIO", "0.02"), System.Globalization.CultureInfo.InvariantCulture);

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

Subscription[] subscriptions = subscribed.Length == 0
    ? [new(queue, minDelayMs, maxDelayMs)]
    : subscribed.Split(',', StringSplitOptions.TrimEntries).Select(Subscription.Parse).ToArray();

long received = 0, accepted = 0, rejected = 0;

var reporting = ReportAsync();
try
{
    if (subscribed.Length == 0 && taskCount > 0)
    {
        await SeedAsync();
    }

    var consumers = subscriptions.Select(ConsumeAsync).ToList();
    var first = await Task.WhenAny(consumers);
    // Unless stopping, a consumer only ends if it failed.
    await (stop.IsCancellationRequested ? Task.WhenAll(consumers) : first);
}
catch (Exception exception) when (stop.IsCancellationRequested
    && exception is OperationCanceledException or RpcException { StatusCode: StatusCode.Cancelled })
{
}

await reporting;

async Task SeedAsync()
{
    var tasks = Enumerable.Range(0, taskCount).Select(i => new NewRotorTask(
        $"{name}-{i}",
        SamplePayload.Create($"{name}-{i}", payloadBytes),
        DateTimeOffset.UtcNow.AddMilliseconds(Random.Shared.Next(0, maxDelayMs + 1)))).ToList();
    while (true)
    {
        try
        {
            // Repeating it is harmless: existing tasks are left untouched.
            await client.CreateQueueAsync(queue, stop.Token);
            await client.EnqueueAsync(queue, tasks, stop.Token);
            break;
        }
        catch (RpcException exception) when (!stop.IsCancellationRequested)
        {
            Console.WriteLine($"Seeding failed, retrying: {exception.Status.Detail}");
            await Task.Delay(1000, stop.Token);
        }
    }

    Console.WriteLine($"Seeded {taskCount} tasks in queue {queue}.");
}

async Task ConsumeAsync(Subscription subscription)
{
    // The queue may not have been created yet by whoever adds its tasks.
    while (true)
    {
        try
        {
            await client.CreateQueueAsync(subscription.Queue, stop.Token);
            break;
        }
        catch (RpcException exception) when (!stop.IsCancellationRequested)
        {
            Console.WriteLine($"Connection failed, retrying: {exception.Status.Detail}");
            await Task.Delay(1000, stop.Token);
        }
    }

    await client.ConsumeAsync(
        subscription.Queue,
        (task, cancellationToken) => ProcessAsync(subscription, task, cancellationToken),
        new ConsumeOptions
        {
            Consumer = name,
            MaxInFlight = prefetch,
            OnAcknowledged = ack => Interlocked.Increment(
                ref ack.Status == AcknowledgmentStatus.Accepted ? ref accepted : ref rejected)
        },
        stop.Token);
}

async Task<TaskResult> ProcessAsync(Subscription subscription, RotorTask task, CancellationToken cancellationToken)
{
    Interlocked.Increment(ref received);
    if (processingMs > 0)
    {
        await Task.Delay(processingMs, cancellationToken);
    }

    var payload = SamplePayload.Next(task.Id, task.Payload.Span, payloadBytes);
    if (Random.Shared.NextDouble() < pastRatio)
    {
        return TaskResult.Reschedule(TimeSpan.FromMilliseconds(-Random.Shared.Next(1, 1000)), payload);
    }

    var (_, min, max) = subscription;
    // With a fixed period the next run keeps the task's phase, skipping the runs that were missed.
    if (min == max && min > 0)
    {
        var late = Math.Max(0, (long)(DateTimeOffset.UtcNow - task.ScheduledAt).TotalMilliseconds);
        return TaskResult.Reschedule(task.ScheduledAt.AddMilliseconds((late / min + 1) * min), payload);
    }

    return TaskResult.Reschedule(TimeSpan.FromMilliseconds(Random.Shared.Next(min, max + 1)), payload);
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
        }
    }
    catch (OperationCanceledException)
    {
    }
}

static string Setting(string key, string fallback) =>
    Environment.GetEnvironmentVariable(key) is { Length: > 0 } value ? value : fallback;

static int Number(string key, int fallback) => int.Parse(Setting(key, fallback.ToString()));

internal sealed record Subscription(string Queue, int MinDelayMs, int MaxDelayMs)
{
    public static Subscription Parse(string text)
    {
        if (text.Split(':') is not [{ Length: > 0 } queue, var period])
        {
            throw new FormatException($"'{text}' is not queue:period.");
        }

        var digits = period.TakeWhile(char.IsAsciiDigit).Count();
        var unit = period[digits..] switch
        {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            _ => throw new FormatException($"'{period}' is not a period such as 30s, 5m or 1h.")
        };
        var milliseconds = checked(int.Parse(period[..digits]) * unit);
        return new Subscription(queue, milliseconds, milliseconds);
    }
}
