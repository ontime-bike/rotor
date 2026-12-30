package io.rotor.client;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

@Timeout(90)
@EnabledIfEnvironmentVariable(named = "ROTOR_SERVER_DLL", matches = ".+")
class EndToEndTest {
    @TempDir
    Path directory;

    private static RotorClient client(RotorServer server) {
        return new RotorClient(RotorClientOptions.builder(server.address()).build());
    }

    private static <T> T next(BlockingQueue<T> queue) throws InterruptedException {
        T next = queue.poll(20, TimeUnit.SECONDS);
        if (next == null) {
            throw new AssertionError("Nothing arrived.");
        }
        return next;
    }

    private static Status.Code code(Throwable exception) {
        return Status.fromThrowable(exception).getCode();
    }

    @Test
    void managesQueuesAndTasks() throws Exception {
        try (RotorServer server = new RotorServer(directory, false);
                RotorClient client = client(server)) {
            assertTrue(client.createQueue("orders"));
            assertFalse(client.createQueue("orders"));
            assertEquals(List.of("orders"), client.listQueues());

            Instant later = Instant.now().plus(Duration.ofHours(1));
            assertTrue(client.enqueue("orders", "a", new byte[1], later));
            List<NewRotorTask> tasks = new ArrayList<>();
            for (int i = 0; i < 1_200; i++) {
                tasks.add(new NewRotorTask(i == 0 ? "a" : "t" + i, new byte[1], later));
            }
            List<Boolean> created = client.enqueue("orders", tasks);
            assertEquals(1_200, created.size());
            assertEquals(1_199, created.stream().filter(Boolean::booleanValue).count());
            assertFalse(client.delete("orders", "a", 2));
            assertTrue(client.delete("orders", "a", 1));

            assertEquals(
                    Status.Code.NOT_FOUND,
                    code(assertThrows(StatusRuntimeException.class, () -> client.enqueue("nope", "a", new byte[1]))));
            assertTrue(client.deleteQueue("orders"));
            assertFalse(client.deleteQueue("orders"));
        }
    }

    @Test
    void reschedulesThenCompletesAndStopsWhenTheQueueIsDeleted() throws Exception {
        try (RotorServer server = new RotorServer(directory, false);
                RotorClient client = client(server)) {
            client.createQueue("q");
            client.enqueue("q", "a", "first".getBytes(UTF_8));
            BlockingQueue<RotorTask> handled = new LinkedBlockingQueue<>();
            BlockingQueue<Acknowledgment> acknowledged = new LinkedBlockingQueue<>();

            RotorConsumer consumer = client.consume("q", (task, context) -> {
                handled.add(task);
                return task.version() == 1
                        ? TaskResult.reschedule(Instant.now(), "second".getBytes(UTF_8))
                        : TaskResult.complete();
            }, ConsumeOptions.builder().onAcknowledged(acknowledged::add).build());

            assertEquals("first", new String(next(handled).payload(), UTF_8));
            RotorTask again = next(handled);
            assertEquals("second", new String(again.payload(), UTF_8));
            assertEquals(2, again.version());
            assertEquals(AcknowledgmentStatus.ACCEPTED, next(acknowledged).status());
            assertEquals(AcknowledgmentStatus.ACCEPTED, next(acknowledged).status());
            assertTrue(client.enqueue("q", "a", new byte[0], Instant.now().plus(Duration.ofHours(1))));

            client.deleteQueue("q");
            ExecutionException exception = assertThrows(
                    ExecutionException.class, () -> consumer.completion().get(20, TimeUnit.SECONDS));
            assertEquals(Status.Code.NOT_FOUND, code(exception.getCause()));
        }
    }

    @Test
    void heartbeatsKeepALongTaskAndDrainingAcknowledgesIt() throws Exception {
        try (RotorServer server = new RotorServer(directory, false, "--Rotor:DefaultLeaseDurationMs=1500");
                RotorClient client = client(server)) {
            client.createQueue("q");
            client.enqueue("q", "a", new byte[0]);
            BlockingQueue<RotorTask> started = new LinkedBlockingQueue<>();
            BlockingQueue<Acknowledgment> acknowledged = new LinkedBlockingQueue<>();

            RotorConsumer consumer = client.consume("q", (task, context) -> {
                started.add(task);
                Thread.sleep(4_000);
                return TaskResult.complete();
            }, ConsumeOptions.builder().onAcknowledged(acknowledged::add).build());
            next(started);
            consumer.close();

            Acknowledgment acknowledgment = next(acknowledged);
            assertEquals(AcknowledgmentStatus.ACCEPTED, acknowledgment.status());
            assertEquals(1, acknowledgment.version());
            assertTrue(started.isEmpty());
        }
    }

    @Test
    void reconnectsAfterAServerRestart() throws Exception {
        try (RotorServer server = new RotorServer(directory, false);
                RotorClient client = client(server)) {
            client.createQueue("q");
            BlockingQueue<String> handled = new LinkedBlockingQueue<>();
            client.consume("q", (task, context) -> {
                handled.add(task.id());
                return TaskResult.complete();
            }, ConsumeOptions.builder().maxReconnectDelay(Duration.ofMillis(500)).build());
            client.enqueue("q", "before", new byte[0]);
            assertEquals("before", next(handled));

            server.stop();
            // Long enough for gRPC's own connection backoff to outgrow the consumer's.
            Thread.sleep(5_000);
            server.start();
            // Calls fail until the connection is back, which should be soon.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (true) {
                try {
                    client.enqueue("q", "after", new byte[0]);
                    break;
                } catch (StatusRuntimeException e) {
                    if (e.getStatus().getCode() != Status.Code.UNAVAILABLE || System.nanoTime() > deadline) {
                        throw e;
                    }
                    Thread.sleep(100);
                }
            }

            String id = next(handled);
            while (id.equals("before")) {
                id = next(handled);
            }
            assertEquals("after", id);
        }
    }

    @Test
    void authenticatesWithATokenOverMutualTls() throws Exception {
        Certificates certificates = Certificates.create(directory);
        try (RotorServer server = new RotorServer(
                directory,
                true,
                "--Kestrel:Endpoints:Grpc:Certificate:Path=" + certificates.certificate(),
                "--Kestrel:Endpoints:Grpc:Certificate:KeyPath=" + certificates.key(),
                "--Rotor:Security:Client:ClientCaPath=" + certificates.ca(),
                "--Rotor:Security:Client:Token=secret-for-tests")) {
            RotorClientOptions.Builder options = RotorClientOptions.builder(server.address())
                    .caPath(certificates.ca())
                    .certificatePath(certificates.certificate())
                    .keyPath(certificates.key());
            try (RotorClient client = new RotorClient(options.token("secret-for-tests").build())) {
                client.createQueue("q");
                client.enqueue("q", "a", new byte[0]);
                BlockingQueue<String> handled = new LinkedBlockingQueue<>();
                client.consume("q", (task, context) -> {
                    handled.add(task.id());
                    return TaskResult.complete();
                });
                assertEquals("a", next(handled));
            }
            try (RotorClient client = new RotorClient(options.token("wrong").build())) {
                assertEquals(
                        Status.Code.UNAUTHENTICATED,
                        code(assertThrows(StatusRuntimeException.class, client::listQueues)));
                ExecutionException exception = assertThrows(
                        ExecutionException.class,
                        () -> client.consume("q", (task, context) -> TaskResult.complete())
                                .completion()
                                .get(20, TimeUnit.SECONDS));
                assertEquals(Status.Code.UNAUTHENTICATED, code(exception.getCause()));
            }
            RotorClientOptions withoutCertificate = RotorClientOptions.builder(server.address())
                    .caPath(certificates.ca())
                    .token("secret-for-tests")
                    .build();
            try (RotorClient client = new RotorClient(withoutCertificate)) {
                assertEquals(
                        Status.Code.UNAVAILABLE,
                        code(assertThrows(StatusRuntimeException.class, client::listQueues)));
            }
        }
    }
}
