using System.Diagnostics;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Net;
using Grpc.Core;
using Grpc.Health.V1;
using Rotor.Core;
using Rotor.Transport.Grpc.V1;

namespace Rotor.Integration.Tests;

public sealed class GrpcTransportTests
{
    private static DateTimeOffset Past => DateTimeOffset.UtcNow.AddSeconds(-1);

    [Fact]
    public async Task TaskIsDeliveredRescheduledAndCompleted()
    {
        await using var host = await TestHost.StartAsync();
        using var consumer = await TestConsumer.SubscribeAsync(host);
        await host.EnqueueAsync("a", "first");

        var first = await consumer.NextTaskAsync();
        Assert.Equal("first", first.Payload.ToStringUtf8());
        Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Reschedule(first, Past, "second")));

        var second = await consumer.NextTaskAsync();
        Assert.Equal("second", second.Payload.ToStringUtf8());
        Assert.True(second.Version > first.Version);
        Assert.Equal(AckStatus.VersionMismatch, await consumer.AckAsync(TestConsumer.Reschedule(first, Past)));
        Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Complete(second)));
        Assert.Equal(AckStatus.NotFound, await consumer.AckAsync(TestConsumer.Reschedule(second, Past)));
        Assert.Equal(AckStatus.Invalid, await consumer.AckAsync(new Ack { TaskId = "a" }));
    }

    [Fact]
    public async Task ConsumerNeverHoldsMoreThanMaxInFlight()
    {
        await using var host = await TestHost.StartAsync();
        using var consumer = await TestConsumer.SubscribeAsync(host, maxInFlight: 1);
        await host.EnqueueAsync("a", "a");
        await host.EnqueueAsync("b", "b");

        var first = await consumer.NextTaskAsync();
        Assert.True(await consumer.IsIdleAsync(TimeSpan.FromMilliseconds(300)));
        await consumer.SendAsync(TestConsumer.Complete(first));

        Assert.NotEqual(first.TaskId, (await consumer.NextTaskAsync()).TaskId);
    }

    [Fact]
    public async Task TaskOfDisconnectedConsumerIsRedelivered()
    {
        await using var host = await TestHost.StartAsync("--Rotor:DefaultLeaseDurationMs=500");
        await host.EnqueueAsync("a", "a");
        TaskDelivery first;
        using (var lost = await TestConsumer.SubscribeAsync(host))
        {
            first = await lost.NextTaskAsync();
        }

        using var consumer = await TestConsumer.SubscribeAsync(host);
        var second = await consumer.NextTaskAsync();

        Assert.Equal(first.TaskId, second.TaskId);
        Assert.True(second.Version > first.Version);
    }

    [Fact]
    public async Task ExpiredLeaseFreesTheConsumersCapacity()
    {
        await using var host = await TestHost.StartAsync("--Rotor:DefaultLeaseDurationMs=500");
        using var consumer = await TestConsumer.SubscribeAsync(host, maxInFlight: 1);
        await host.EnqueueAsync("a", "a");

        var first = await consumer.NextTaskAsync();
        var second = await consumer.NextTaskAsync();

        Assert.True(second.Version > first.Version);
    }

    [Fact]
    public async Task HalfClosedStreamReceivesPendingResults()
    {
        await using var host = await TestHost.StartAsync();
        using var consumer = await TestConsumer.SubscribeAsync(host);
        await host.EnqueueAsync("a", "a");

        await consumer.SendAsync(TestConsumer.Complete(await consumer.NextTaskAsync()));
        var results = await consumer.CompleteAsync();

        Assert.Equal(AckStatus.Accepted, Assert.Single(results).Status);
    }

    [Fact]
    public async Task StreamMustStartWithAValidSubscription()
    {
        await using var host = await TestHost.StartAsync();
        using var consumer = await TestConsumer.SubscribeAsync(host, maxInFlight: 0);

        var exception = await Assert.ThrowsAsync<RpcException>(() => consumer.NextTaskAsync());

        Assert.Equal(StatusCode.InvalidArgument, exception.StatusCode);
    }

    [Fact]
    public async Task TasksSurviveARestart()
    {
        var directory = Directory.CreateTempSubdirectory("rotor-host-");
        string[] settings =
        [
            "--Rotor:Storage:Provider=FileSystem",
            $"--Rotor:Storage:ConnectionString={directory.FullName}"
        ];
        try
        {
            await using (var host = await TestHost.StartAsync(settings))
            {
                await host.EnqueueAsync("a", "durable");
            }

            await using var restarted = await TestHost.StartAsync(settings);
            using var consumer = await TestConsumer.SubscribeAsync(restarted);
            Assert.Equal("durable", (await consumer.NextTaskAsync()).Payload.ToStringUtf8());
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task ShutdownClosesOpenConsumerStreams()
    {
        var host = await TestHost.StartAsync();
        using var consumer = await TestConsumer.SubscribeAsync(host);
        await host.EnqueueAsync("a", "a");
        await consumer.NextTaskAsync();

        var next = consumer.NextTaskAsync();
        // Read the status before the connection closes, which can reach the client first.
        host.BeginShutdown();
        var exception = await Assert.ThrowsAsync<RpcException>(() => next);
        await host.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(StatusCode.Unavailable, exception.StatusCode);
    }

    [Fact]
    public async Task ShutdownAcceptsAcksAndDispatchesNothingNewUntilNothingIsInFlight()
    {
        var host = await TestHost.StartAsync("--Rotor:DrainTimeoutSeconds=15");
        using var consumer = await TestConsumer.SubscribeAsync(host);
        await host.EnqueueAsync("a", "payload");
        var task = await consumer.NextTaskAsync();

        host.BeginShutdown();
        await host.EnqueueAsync("b", "payload");
        Assert.True(await consumer.IsIdleAsync(TimeSpan.FromSeconds(1)));

        var started = Stopwatch.StartNew();
        Assert.Equal(AckStatus.Accepted, await consumer.AckAsync(TestConsumer.Complete(task)));
        var exception = await Assert.ThrowsAsync<RpcException>(() => consumer.NextTaskAsync());
        Assert.Equal(StatusCode.Unavailable, exception.StatusCode);
        Assert.True(started.Elapsed < TimeSpan.FromSeconds(10), $"The drain took {started.Elapsed}.");
        await host.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task ShutdownDoesNotWaitForATaskInFlightPastTheDrainTimeout()
    {
        var host = await TestHost.StartAsync("--Rotor:DrainTimeoutSeconds=2");
        using var consumer = await TestConsumer.SubscribeAsync(host);
        await host.EnqueueAsync("a", "payload");
        await consumer.NextTaskAsync();

        var started = Stopwatch.StartNew();
        var next = consumer.NextTaskAsync();
        host.BeginShutdown();
        var exception = await Assert.ThrowsAsync<RpcException>(() => next);

        Assert.Equal(StatusCode.Unavailable, exception.StatusCode);
        Assert.InRange(started.Elapsed, TimeSpan.FromSeconds(1.9), TimeSpan.FromSeconds(10));
        await host.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task HealthEndpointsReportReady()
    {
        await using var host = await TestHost.StartAsync();

        Assert.Equal(HttpStatusCode.OK, (await host.Http.GetAsync("/health/live")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await host.Http.GetAsync("/health/ready")).StatusCode);
        var response = await new Health.HealthClient(host.Channel).CheckAsync(new HealthCheckRequest());
        Assert.Equal(HealthCheckResponse.Types.ServingStatus.Serving, response.Status);
    }

    [Fact]
    public async Task MetricsAreRecorded()
    {
        var recorded = new ConcurrentDictionary<string, bool>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == RotorMetrics.MeterName)
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((i, _, _, _) => recorded[i.Name] = true);
        listener.SetMeasurementEventCallback<int>((i, _, _, _) => recorded[i.Name] = true);
        listener.SetMeasurementEventCallback<double>((i, _, _, _) => recorded[i.Name] = true);
        listener.Start();

        var directory = Directory.CreateTempSubdirectory("rotor-host-");
        try
        {
            await using var host = await TestHost.StartAsync(
                "--Rotor:Storage:Provider=FileSystem",
                $"--Rotor:Storage:ConnectionString={directory.FullName}",
                "--Rotor:DefaultLeaseDurationMs=500");
            using var consumer = await TestConsumer.SubscribeAsync(host);
            await host.EnqueueAsync("a", "a");
            await consumer.NextTaskAsync();
            var redelivered = await consumer.NextTaskAsync();
            await consumer.AckAsync(TestConsumer.Reschedule(redelivered, DateTimeOffset.UtcNow.AddHours(1)));
            listener.RecordObservableInstruments();
        }
        finally
        {
            directory.Delete(recursive: true);
        }

        string[] expected =
        [
            "rotor.tasks.enqueued", "rotor.tasks.dispatched", "rotor.tasks.rescheduled", "rotor.tasks.lease_expired",
            "rotor.dispatch.lag_ms", "rotor.wal.flush_duration_ms", "rotor.wal.batch_size",
            "rotor.partition.scheduled", "rotor.partition.in_flight",
            "rotor.transport.tasks_sent", "rotor.transport.consumers"
        ];
        Assert.Equal([], expected.Where(name => !recorded.ContainsKey(name)).ToArray());
    }

    [Theory]
    [InlineData("--Rotor:Storage:Provider=AzureBlob")]
    [InlineData("--Rotor:Cluster:Mode=Distributed")]
    [InlineData("--Rotor:Transport:Provider=RabbitMq")]
    public async Task UnsupportedProvidersAreRejected(string setting)
    {
        await Assert.ThrowsAsync<InvalidOperationException>(() => TestHost.StartAsync(setting));
    }
}
