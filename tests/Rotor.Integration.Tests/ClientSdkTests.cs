using System.Collections.Concurrent;
using System.Text;
using Rotor.Client;

namespace Rotor.Integration.Tests;

public sealed class ClientSdkTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task TasksAreEnqueuedInBatchesAndDeleted()
    {
        await using var host = await TestHost.StartAsync();
        using var client = Connect(host);
        var later = DateTimeOffset.UtcNow.AddHours(1);
        var large = new byte[1024 * 1024];

        var created = await client.EnqueueAsync(
            QueueDefaults.Queue,
            Enumerable.Range(0, 1200).Select(i => new NewRotorTask($"task-{i}", "x"u8.ToArray(), later))
                .Concat(Enumerable.Range(0, 5).Select(i => new NewRotorTask($"large-{i}", large, later))));

        Assert.Equal(1205, created.Count);
        Assert.All(created, Assert.True);
        Assert.False(await client.EnqueueAsync(QueueDefaults.Queue, "task-0", "y"u8.ToArray(), later));
        Assert.False(await client.DeleteAsync(QueueDefaults.Queue, "task-0", 2));
        Assert.True(await client.DeleteAsync(QueueDefaults.Queue, "task-0", 1));
        Assert.Null(await host.Node.GetAsync("task-0"));
    }

    [Fact]
    public async Task ATaskIsRescheduledThenCompleted()
    {
        await using var host = await TestHost.StartAsync();
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "first"u8.ToArray());
        var seen = new ConcurrentQueue<(string Payload, long Version)>();
        var acknowledged = new ConcurrentQueue<Acknowledgment>();
        using var stop = new CancellationTokenSource(Patience);

        await client.ConsumeAsync(
            QueueDefaults.Queue,
            (task, _) =>
            {
                seen.Enqueue((Encoding.UTF8.GetString(task.Payload.Span), task.Version));
                if (seen.Count == 1)
                {
                    return Task.FromResult(TaskResult.Reschedule(TimeSpan.Zero, "second"u8.ToArray()));
                }

                stop.Cancel();
                return Task.FromResult(TaskResult.Complete());
            },
            new ConsumeOptions { OnAcknowledged = acknowledged.Enqueue },
            stop.Token);

        Assert.Equal(["first", "second"], seen.Select(s => s.Payload));
        Assert.Equal(2, acknowledged.Count);
        Assert.All(acknowledged, a => Assert.Equal(AcknowledgmentStatus.Accepted, a.Status));
        Assert.Null(await host.Node.GetAsync("a"));
    }

    [Fact]
    public async Task HeartbeatsKeepALongTaskPastItsLease()
    {
        await using var host = await TestHost.StartAsync("--Rotor:DefaultLeaseDurationMs=2000");
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "slow"u8.ToArray());
        var deliveries = 0;
        var acknowledged = new ConcurrentQueue<Acknowledgment>();
        using var stop = new CancellationTokenSource(Patience);

        await client.ConsumeAsync(
            QueueDefaults.Queue,
            async (_, token) =>
            {
                Interlocked.Increment(ref deliveries);
                await Task.Delay(TimeSpan.FromSeconds(5), token);
                stop.Cancel();
                return TaskResult.Complete();
            },
            new ConsumeOptions { OnAcknowledged = acknowledged.Enqueue },
            stop.Token);

        Assert.Equal(1, deliveries);
        Assert.Equal(AcknowledgmentStatus.Accepted, Assert.Single(acknowledged).Status);
    }

    [Fact]
    public async Task ALeaseShorterThanHalfASecondIsRenewedInTime()
    {
        await using var host = await TestHost.StartAsync("--Rotor:DefaultLeaseDurationMs=450");
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "short"u8.ToArray());
        var deliveries = 0;
        var acknowledged = new ConcurrentQueue<Acknowledgment>();
        using var stop = new CancellationTokenSource(Patience);

        await client.ConsumeAsync(
            QueueDefaults.Queue,
            async (_, token) =>
            {
                Interlocked.Increment(ref deliveries);
                await Task.Delay(TimeSpan.FromSeconds(2), token);
                stop.Cancel();
                return TaskResult.Complete();
            },
            new ConsumeOptions { OnAcknowledged = acknowledged.Enqueue },
            stop.Token);

        Assert.Equal(1, deliveries);
        Assert.Equal(AcknowledgmentStatus.Accepted, Assert.Single(acknowledged).Status);
    }

    [Fact]
    public async Task LosingTheLeaseCancelsTheHandler()
    {
        await using var host = await TestHost.StartAsync();
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "doomed"u8.ToArray());
        var acknowledged = new ConcurrentQueue<Acknowledgment>();
        var cancelled = false;
        using var stop = new CancellationTokenSource(Patience);

        await client.ConsumeAsync(
            QueueDefaults.Queue,
            async (task, token) =>
            {
                await client.DeleteAsync(QueueDefaults.Queue, task.Id, task.Version);
                try
                {
                    await Task.Delay(Patience, token);
                }
                catch (OperationCanceledException)
                {
                    cancelled = true;
                    stop.Cancel();
                    throw;
                }

                return TaskResult.Complete();
            },
            new ConsumeOptions
            {
                HeartbeatInterval = TimeSpan.FromMilliseconds(100),
                OnAcknowledged = acknowledged.Enqueue
            },
            stop.Token);

        Assert.True(cancelled);
        Assert.Empty(acknowledged);
    }

    [Fact]
    public async Task ALeaseThatRunsOutWhileDisconnectedCancelsTheHandler()
    {
        var host = await TestHost.StartAsync("--Rotor:DefaultLeaseDurationMs=1000");
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "cut off"u8.ToArray());
        var started = new TaskCompletionSource();
        var cancelled = new TaskCompletionSource();
        using var stop = new CancellationTokenSource();
        var consuming = client.ConsumeAsync(
            QueueDefaults.Queue,
            async (_, token) =>
            {
                started.SetResult();
                using var registration = token.Register(cancelled.SetResult);
                await cancelled.Task;
                return TaskResult.Complete();
            },
            new ConsumeOptions { DrainTimeout = TimeSpan.FromSeconds(1) },
            stop.Token);
        await started.Task.WaitAsync(Patience);

        await host.DisposeAsync();
        await cancelled.Task.WaitAsync(Patience);

        await stop.CancelAsync();
        await consuming.WaitAsync(Patience);
    }

    [Fact]
    public async Task AFailedTaskIsDeliveredAgain()
    {
        await using var host = await TestHost.StartAsync("--Rotor:DefaultLeaseDurationMs=1000");
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "flaky"u8.ToArray());
        var versions = new ConcurrentQueue<long>();
        using var stop = new CancellationTokenSource(Patience);

        await client.ConsumeAsync(
            QueueDefaults.Queue,
            (task, _) =>
            {
                versions.Enqueue(task.Version);
                if (versions.Count == 1)
                {
                    throw new InvalidOperationException("boom");
                }

                stop.Cancel();
                return Task.FromResult(TaskResult.Complete());
            },
            cancellationToken: stop.Token);

        Assert.Equal(2, versions.Distinct().Count());
    }

    [Fact]
    public async Task NoMoreThanMaxInFlightTasksAreHandledAtOnce()
    {
        await using var host = await TestHost.StartAsync();
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, Enumerable.Range(0, 20).Select(i => new NewRotorTask($"task-{i}", "x"u8.ToArray())));
        int running = 0, most = 0, done = 0;
        using var stop = new CancellationTokenSource(Patience);

        await client.ConsumeAsync(
            QueueDefaults.Queue,
            async (_, token) =>
            {
                var now = Interlocked.Increment(ref running);
                InterlockedMax(ref most, now);
                await Task.Delay(30, token);
                Interlocked.Decrement(ref running);
                if (Interlocked.Increment(ref done) == 20)
                {
                    stop.Cancel();
                }

                return TaskResult.Complete();
            },
            new ConsumeOptions { MaxInFlight = 3 },
            stop.Token);

        Assert.Equal(20, done);
        Assert.Equal(3, most);
    }

    [Fact]
    public async Task StoppingWaitsForRunningHandlersAndTheirAcknowledgments()
    {
        await using var host = await TestHost.StartAsync();
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "x"u8.ToArray());
        var started = new TaskCompletionSource();
        var finish = new TaskCompletionSource();
        using var stop = new CancellationTokenSource();
        var consuming = client.ConsumeAsync(
            QueueDefaults.Queue,
            async (_, _) =>
            {
                started.SetResult();
                await finish.Task;
                return TaskResult.Complete();
            },
            cancellationToken: stop.Token);
        await started.Task.WaitAsync(Patience);

        await stop.CancelAsync();
        await Task.Delay(200);
        Assert.False(consuming.IsCompleted);
        finish.SetResult();
        await consuming.WaitAsync(Patience);

        Assert.Null(await host.Node.GetAsync("a"));
    }

    [Fact]
    public async Task AStoppingConsumerIsSentNoMoreTasks()
    {
        await using var host = await TestHost.StartAsync();
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, [new NewRotorTask("a", "x"u8.ToArray()), new NewRotorTask("b", "x"u8.ToArray())]);
        var started = new TaskCompletionSource<string>();
        var finish = new TaskCompletionSource();
        using var stop = new CancellationTokenSource();
        var consuming = client.ConsumeAsync(
            QueueDefaults.Queue,
            async (task, _) =>
            {
                started.SetResult(task.Id);
                await finish.Task;
                return TaskResult.Complete();
            },
            new ConsumeOptions { MaxInFlight = 1 },
            stop.Token);
        var first = await started.Task.WaitAsync(Patience);

        await stop.CancelAsync();
        finish.SetResult();
        await consuming.WaitAsync(Patience);

        var other = await host.Node.GetAsync(first == "a" ? "b" : "a");
        Assert.Null(other!.LeaseExpiresAtUnixMs);
    }

    [Fact]
    public async Task StoppingGivesUpOnAHandlerAfterTheDrainTimeout()
    {
        await using var host = await TestHost.StartAsync();
        using var client = Connect(host);
        await client.EnqueueAsync(QueueDefaults.Queue, "a", "x"u8.ToArray());
        var cancelled = new TaskCompletionSource();
        using var stop = new CancellationTokenSource();

        await client.ConsumeAsync(
            QueueDefaults.Queue,
            async (_, token) =>
            {
                await stop.CancelAsync();
                using var registration = token.Register(cancelled.SetResult);
                await cancelled.Task;
                return TaskResult.Complete();
            },
            new ConsumeOptions { DrainTimeout = TimeSpan.FromMilliseconds(200) },
            stop.Token).WaitAsync(Patience);

        await cancelled.Task.WaitAsync(Patience);
        Assert.NotNull(await host.Node.GetAsync("a"));
    }

    [Fact]
    public async Task TheConsumerReconnectsAfterARestartAndSendsWhatItOwes()
    {
        var directory = Directory.CreateTempSubdirectory("rotor-sdk-");
        var port = TestHost.FreePort();
        string[] settings =
        [
            "--Rotor:Storage:Provider=FileSystem",
            $"--Rotor:Storage:ConnectionString={directory.FullName}"
        ];
        try
        {
            var host = await TestHost.StartAsync(null, port, settings);
            using var client = Connect(host);
            await client.EnqueueAsync(QueueDefaults.Queue, "before", "x"u8.ToArray());
            var started = new TaskCompletionSource();
            var finish = new TaskCompletionSource();
            var handled = new ConcurrentQueue<string>();
            var acknowledged = new ConcurrentQueue<Acknowledgment>();
            using var stop = new CancellationTokenSource(Patience);
            var consuming = client.ConsumeAsync(
                QueueDefaults.Queue,
                async (task, _) =>
                {
                    handled.Enqueue(task.Id);
                    if (task.Id == "before")
                    {
                        started.SetResult();
                        await finish.Task;
                    }
                    else
                    {
                        await stop.CancelAsync();
                    }

                    return TaskResult.Complete();
                },
                new ConsumeOptions
                {
                    MaxReconnectDelay = TimeSpan.FromMilliseconds(500),
                    OnAcknowledged = acknowledged.Enqueue
                },
                stop.Token);
            await started.Task.WaitAsync(Patience);

            await host.DisposeAsync();
            finish.SetResult();
            await using var restarted = await TestHost.StartAsync(null, port, settings);
            using var producer = Connect(restarted);
            await producer.EnqueueAsync(QueueDefaults.Queue, "after", "x"u8.ToArray());
            await consuming.WaitAsync(Patience);

            Assert.Equal(["before", "after"], handled);
            Assert.Equal(2, acknowledged.Count(a => a.Status == AcknowledgmentStatus.Accepted));
            Assert.Null(await restarted.Node.GetAsync("before"));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static RotorClient Connect(TestHost host) => new(new RotorClientOptions { Address = host.Address });

    private static void InterlockedMax(ref int target, int value)
    {
        int current;
        while (value > (current = Volatile.Read(ref target))
            && Interlocked.CompareExchange(ref target, value, current) != current)
        {
        }
    }
}
