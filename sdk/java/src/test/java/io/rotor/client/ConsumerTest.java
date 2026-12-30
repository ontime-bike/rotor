package io.rotor.client;

import static io.rotor.v1.ConsumeRequest.MessageCase.ACKS;
import static io.rotor.v1.ConsumeRequest.MessageCase.DRAIN;
import static io.rotor.v1.ConsumeRequest.MessageCase.HEARTBEAT;
import static io.rotor.v1.ConsumeRequest.MessageCase.SUBSCRIBE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.rotor.v1.AckResult;
import io.rotor.v1.AckStatus;
import io.rotor.v1.ConsumeResponse;
import io.rotor.v1.HeartbeatResult;
import io.rotor.v1.TaskDelivery;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class ConsumerTest {
    private FakeServer server;
    private RotorClient client;

    @BeforeEach
    void start() throws Exception {
        server = new FakeServer();
        client = new RotorClient(RotorClientOptions.builder(server.address()).build());
    }

    @AfterEach
    void stop() {
        server.close();
        client.close();
    }

    /** Runs until cancelled, then completes the future. */
    private static TaskHandler untilCancelled(CompletableFuture<Boolean> cancelled) {
        return (task, context) -> {
            try {
                Thread.sleep(20_000);
                cancelled.complete(false);
            } catch (InterruptedException e) {
                cancelled.complete(context.isCancelled());
            }
            return TaskResult.complete();
        };
    }

    private static ConsumeOptions fast() {
        return ConsumeOptions.builder().drainTimeout(Duration.ofMillis(500)).build();
    }

    @Test
    void renewsShortLeasesBeforeTheyExpire() throws Exception {
        client.consume("q", untilCancelled(new CompletableFuture<>()), fast());
        FakeServer.Stream stream = server.nextStream();
        assertEquals(SUBSCRIBE, stream.next().getMessageCase());

        long delivered = System.nanoTime();
        stream.deliver("a", 600);

        assertEquals("a", stream.next(HEARTBEAT).getHeartbeat().getTasks(0).getTaskId());
        assertTrue(System.nanoTime() - delivered < TimeUnit.MILLISECONDS.toNanos(600));
    }

    @Test
    void cancelsTheHandlerWhenTheLeaseRunsOutWhileDisconnected() throws Exception {
        CompletableFuture<Boolean> cancelled = new CompletableFuture<>();
        client.consume("q", untilCancelled(cancelled), fast());
        FakeServer.Stream stream = server.nextStream();
        stream.next();
        stream.deliver("a", 500);
        stream.next(HEARTBEAT);
        server.close();

        assertTrue(cancelled.get(10, TimeUnit.SECONDS));
    }

    @Test
    void cancelsTheHandlerWhenAHeartbeatIsRefused() throws Exception {
        CompletableFuture<Boolean> cancelled = new CompletableFuture<>();
        client.consume("q", untilCancelled(cancelled), fast());
        FakeServer.Stream stream = server.nextStream();
        stream.next();
        stream.deliver("a", 3_000);
        stream.next(HEARTBEAT);
        stream.respond(ConsumeResponse.newBuilder()
                .addHeartbeats(HeartbeatResult.newBuilder()
                        .setTaskId("a")
                        .setVersion(1)
                        .setStatus(AckStatus.ACK_STATUS_NOT_FOUND))
                .build());

        assertTrue(cancelled.get(2, TimeUnit.SECONDS));
    }

    @Test
    void resendsUnansweredAcksAfterReconnecting() throws Exception {
        CompletableFuture<Acknowledgment> acknowledged = new CompletableFuture<>();
        client.consume(
                "q",
                (task, context) -> TaskResult.complete(),
                ConsumeOptions.builder().onAcknowledged(acknowledged::complete).build());
        FakeServer.Stream first = server.nextStream();
        first.next();
        first.deliver("a", 30_000);
        assertEquals("a", first.next(ACKS).getAcks().getAcks(0).getTaskId());
        first.fail(Status.UNAVAILABLE);

        FakeServer.Stream second = server.nextStream();
        assertEquals(SUBSCRIBE, second.next().getMessageCase());
        assertEquals("a", second.next(ACKS).getAcks().getAcks(0).getTaskId());
        second.respond(ConsumeResponse.newBuilder()
                .addResults(AckResult.newBuilder()
                        .setTaskId("a")
                        .setVersion(1)
                        .setStatus(AckStatus.ACK_STATUS_ACCEPTED))
                .build());

        assertEquals(AcknowledgmentStatus.ACCEPTED, acknowledged.get(10, TimeUnit.SECONDS).status());
    }

    @Test
    void drainsAheadOfTheAcksAndWaitsForRunningHandlers() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        RotorConsumer consumer = client.consume("q", (task, context) -> {
            started.countDown();
            finish.await();
            return TaskResult.complete();
        });
        FakeServer.Stream stream = server.nextStream();
        stream.next();
        stream.deliver("a", 30_000);
        started.await();

        consumer.stop();
        assertEquals(DRAIN, stream.next().getMessageCase());
        finish.countDown();
        assertEquals("a", stream.next(ACKS).getAcks().getAcks(0).getTaskId());
        stream.respond(ConsumeResponse.newBuilder()
                .addResults(AckResult.newBuilder()
                        .setTaskId("a")
                        .setVersion(1)
                        .setStatus(AckStatus.ACK_STATUS_ACCEPTED))
                .build());

        consumer.completion().get(10, TimeUnit.SECONDS);
    }

    @Test
    void stopsWaitingForAHandlerAfterTheDrainTimeout() throws Exception {
        CompletableFuture<Boolean> cancelled = new CompletableFuture<>();
        RotorConsumer consumer = client.consume("q", untilCancelled(cancelled), fast());
        FakeServer.Stream stream = server.nextStream();
        stream.next();
        stream.deliver("a", 600);
        stream.next(HEARTBEAT);

        consumer.close();

        assertTrue(cancelled.get(10, TimeUnit.SECONDS));
    }

    @Test
    void doesNotAcknowledgeATaskWhoseLeaseRanOut() throws Exception {
        CompletableFuture<Void> expired = new CompletableFuture<>();
        client.consume("q", (task, context) -> {
            if (task.id().equals("a")) {
                try {
                    Thread.sleep(20_000);
                } catch (InterruptedException e) {
                    expired.complete(null);
                }
            }
            return TaskResult.complete();
        }, fast());
        FakeServer.Stream stream = server.nextStream();
        stream.next();
        stream.deliver("a", 300);
        expired.get(10, TimeUnit.SECONDS);
        // Long enough for the result of "a" to be handled first.
        Thread.sleep(200);
        stream.deliver("b", 30_000);

        assertEquals("b", stream.next(ACKS).getAcks().getAcks(0).getTaskId());
    }

    @Test
    void renewsEveryTaskWhenMoreThanABatchIsDue() throws Exception {
        CountDownLatch finish = new CountDownLatch(1);
        client.consume("q", (task, context) -> {
            finish.await();
            return TaskResult.complete();
        }, ConsumeOptions.builder()
                .maxInFlight(1_200)
                // Every task is due again by the next tick.
                .heartbeatInterval(Duration.ofMillis(1))
                .drainTimeout(Duration.ofMillis(500))
                .build());
        FakeServer.Stream stream = server.nextStream();
        stream.next();
        ConsumeResponse.Builder tasks = ConsumeResponse.newBuilder();
        for (int i = 0; i < 1_200; i++) {
            tasks.addTasks(TaskDelivery.newBuilder().setTaskId("t" + i).setVersion(1).setLeaseRemainingMs(30_000));
        }
        stream.respond(tasks.build());

        Set<String> renewed = new HashSet<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (renewed.size() < 1_200 && System.nanoTime() < deadline) {
            var heartbeat = stream.next(HEARTBEAT).getHeartbeat();
            assertTrue(heartbeat.getTasksCount() <= 500);
            heartbeat.getTasksList().forEach(task -> renewed.add(task.getTaskId()));
        }
        assertEquals(1_200, renewed.size());
        finish.countDown();
    }

    @Test
    void closeLeavesNoConsumerRunning() throws Exception {
        for (int i = 0; i < 200; i++) {
            RotorClient closing = new RotorClient(RotorClientOptions.builder(server.address()).build());
            List<RotorConsumer> consumers = new ArrayList<>();
            CountDownLatch consuming = new CountDownLatch(1);
            Thread thread = new Thread(() -> {
                try {
                    while (consumers.size() < 1_000) {
                        consumers.add(closing.consume("q", (task, context) -> TaskResult.complete()));
                        consuming.countDown();
                    }
                } catch (IllegalStateException e) {
                    // The client is closed.
                }
            });
            thread.start();
            consuming.await();
            closing.close();
            thread.join();

            for (RotorConsumer consumer : consumers) {
                consumer.completion().get(5, TimeUnit.SECONDS);
            }
            assertThrows(
                    IllegalStateException.class,
                    () -> closing.consume("q", (task, context) -> TaskResult.complete()));
        }
    }

    @Test
    void givesUpWhenTheServerRefuses() throws Exception {
        RotorConsumer consumer = client.consume("q", (task, context) -> TaskResult.complete());
        server.nextStream().fail(Status.UNAUTHENTICATED);

        ExecutionException exception = assertThrows(
                ExecutionException.class, () -> consumer.completion().get(10, TimeUnit.SECONDS));

        assertEquals(
                Status.Code.UNAUTHENTICATED,
                ((StatusRuntimeException) exception.getCause()).getStatus().getCode());
    }
}
