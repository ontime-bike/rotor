using System.Threading.Channels;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Rotor.Transport.Grpc.V1;

var address = Setting("ROTOR_ADDRESS", "http://localhost:8080");
var name = Setting("CLIENT_NAME", "csharp");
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

using var channel = GrpcChannel.ForAddress(address);
var client = new Rotor.Transport.Grpc.V1.Rotor.RotorClient(channel);
var headers = new Metadata();
if (Setting("ROTOR_TOKEN", "") is { Length: > 0 } token)
{
    headers.Add("authorization", $"Bearer {token}");
}

long received = 0, accepted = 0, rejected = 0;

var reporting = ReportAsync();
var seeded = false;
while (!stop.IsCancellationRequested)
{
    try
    {
        if (!seeded)
        {
            await SeedAsync();
            seeded = true;
        }

        await ConsumeAsync();
    }
    catch (Exception exception) when (exception is RpcException or IOException or OperationCanceledException)
    {
        if (!stop.IsCancellationRequested)
        {
            Console.WriteLine($"Connection lost, retrying: {exception.Message}");
            await Task.Delay(1000);
        }
    }
}

await reporting;

async Task SeedAsync()
{
    var payload = ByteString.CopyFrom(new byte[payloadBytes]);
    var request = new EnqueueRequest();
    var bytes = 0;
    for (var i = 0; i < taskCount; i++)
    {
        var task = new NewTask
        {
            TaskId = $"{name}-{i}",
            Payload = payload,
            ScheduleAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + Random.Shared.Next(0, maxDelayMs + 1)
        };
        var size = 1 + CodedOutputStream.ComputeMessageSize(task);
        if (request.Tasks.Count == 500 || (bytes > 0 && bytes + size > 2 * 1024 * 1024))
        {
            await client.EnqueueAsync(request, headers, cancellationToken: stop.Token);
            request = new EnqueueRequest();
            bytes = 0;
        }

        request.Tasks.Add(task);
        bytes += size;
    }

    if (request.Tasks.Count > 0)
    {
        await client.EnqueueAsync(request, headers, cancellationToken: stop.Token);
    }

    Console.WriteLine($"Seeded {taskCount} tasks.");
}

async Task ConsumeAsync()
{
    using var session = CancellationTokenSource.CreateLinkedTokenSource(stop.Token);
    using var call = client.Consume(headers, cancellationToken: session.Token);
    await call.RequestStream.WriteAsync(new ConsumeRequest
    {
        Subscribe = new Subscribe { Consumer = name, MaxInFlight = prefetch }
    });

    var acks = Channel.CreateUnbounded<Ack>();
    var sending = SendAsync(call.RequestStream, acks.Reader, session.Token);
    try
    {
        await foreach (var response in call.ResponseStream.ReadAllAsync(session.Token))
        {
            foreach (var result in response.Results)
            {
                Interlocked.Increment(ref result.Status == AckStatus.Accepted ? ref accepted : ref rejected);
            }

            foreach (var task in response.Tasks)
            {
                Interlocked.Increment(ref received);
                _ = ProcessAsync(task, acks.Writer, session.Token);
            }
        }
    }
    finally
    {
        await session.CancelAsync();
        await sending;
    }
}

async Task ProcessAsync(TaskDelivery task, ChannelWriter<Ack> acks, CancellationToken cancellationToken)
{
    if (processingMs > 0)
    {
        await Task.Delay(processingMs, cancellationToken);
    }

    var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    var scheduleAt = Random.Shared.NextDouble() < pastRatio
        ? now - Random.Shared.Next(1, 1000)
        : now + Random.Shared.Next(minDelayMs, maxDelayMs + 1);
    acks.TryWrite(new Ack
    {
        TaskId = task.TaskId,
        Version = task.Version,
        Reschedule = new Reschedule { ScheduleAtUnixMs = scheduleAt }
    });
}

static async Task SendAsync(
    IClientStreamWriter<ConsumeRequest> requests, ChannelReader<Ack> acks, CancellationToken cancellationToken)
{
    try
    {
        while (await acks.WaitToReadAsync(cancellationToken))
        {
            var batch = new AckBatch();
            while (batch.Acks.Count < 500 && acks.TryRead(out var ack))
            {
                batch.Acks.Add(ack);
            }

            await requests.WriteAsync(new ConsumeRequest { Acks = batch }, cancellationToken);
        }
    }
    catch (Exception exception) when (exception is RpcException or IOException or OperationCanceledException
        or InvalidOperationException)
    {
        // The reading side observes the failure and reconnects.
    }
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
