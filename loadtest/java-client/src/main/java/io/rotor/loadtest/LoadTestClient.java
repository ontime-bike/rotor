package io.rotor.loadtest;

import io.grpc.StatusRuntimeException;
import io.rotor.client.AcknowledgmentStatus;
import io.rotor.client.ConsumeOptions;
import io.rotor.client.NewRotorTask;
import io.rotor.client.RotorClient;
import io.rotor.client.RotorClientOptions;
import io.rotor.client.RotorConsumer;
import io.rotor.client.RotorTask;
import io.rotor.client.TaskResult;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public final class LoadTestClient {
    private final String name = setting("CLIENT_NAME", "java");
    private final String queue = setting("QUEUE", name);
    private final int taskCount = number("TASKS", 10_000);
    private final int payloadBytes = number("PAYLOAD_BYTES", 256);
    private final int prefetch = number("PREFETCH", 2_000);
    private final int processingMs = number("PROCESSING_MS", 5);
    private final int minDelayMs = number("RESCHEDULE_MIN_MS", 1_000);
    private final int maxDelayMs = Math.max(minDelayMs, number("RESCHEDULE_MAX_MS", 9_000));
    private final double pastRatio = Double.parseDouble(setting("PAST_RATIO", "0.02"));

    private final AtomicLong received = new AtomicLong();
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private volatile boolean stopping;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public static void main(String[] args) throws InterruptedException {
        new LoadTestClient().run(setting("ROTOR_ADDRESS", "http://localhost:8080"));
    }

    private void run(String address) throws InterruptedException {
        RotorClient client = new RotorClient(
                RotorClientOptions.builder(address).token(setting("ROTOR_TOKEN", "")).build());
        ConsumeOptions options = ConsumeOptions.builder()
                .consumer(name)
                .maxInFlight(prefetch)
                .onAcknowledged(ack ->
                        (ack.status() == AcknowledgmentStatus.ACCEPTED ? accepted : rejected).incrementAndGet())
                .build();
        // On SIGTERM, lets the running tasks finish and be acknowledged.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopping = true;
            client.close();
        }));
        reportEveryFiveSeconds();

        boolean seeded = false;
        while (!stopping) {
            try {
                // Repeating it is harmless, and brings back a queue that was deleted.
                client.createQueue(queue);
                if (!seeded) {
                    seed(client);
                    seeded = true;
                }
                RotorConsumer consumer = client.consume(queue, (task, context) -> process(task), options);
                consumer.completion().join();
            } catch (StatusRuntimeException | CompletionException exception) {
                System.out.println("Connection lost, retrying: " + exception.getMessage());
            } catch (IllegalStateException exception) {
                if (!stopping) {
                    throw exception;
                }
            }
            Thread.sleep(1000);
        }
    }

    private void seed(RotorClient client) {
        byte[] payload = new byte[payloadBytes];
        List<NewRotorTask> tasks = new ArrayList<>(taskCount);
        for (int i = 0; i < taskCount; i++) {
            Instant scheduleAt = Instant.now().plusMillis(ThreadLocalRandom.current().nextInt(maxDelayMs + 1));
            tasks.add(new NewRotorTask(name + "-" + i, payload, scheduleAt));
        }
        client.enqueue(queue, tasks);
        System.out.println("Seeded " + taskCount + " tasks in queue " + queue + ".");
    }

    private TaskResult process(RotorTask task) throws InterruptedException {
        received.incrementAndGet();
        Thread.sleep(processingMs);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        Instant now = Instant.now();
        return TaskResult.reschedule(random.nextDouble() < pastRatio
                ? now.minusMillis(random.nextInt(1, 1000))
                : now.plusMillis(random.nextInt(minDelayMs, maxDelayMs + 1)));
    }

    private void reportEveryFiveSeconds() {
        AtomicLong last = new AtomicLong();
        scheduler.scheduleAtFixedRate(() -> {
            long total = received.get();
            System.out.printf("received=%d rate=%d/s accepted=%d rejected=%d%n",
                    total, (total - last.getAndSet(total)) / 5, accepted.get(), rejected.get());
        }, 5, 5, TimeUnit.SECONDS);
    }

    private static String setting(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isEmpty() ? fallback : value;
    }

    private static int number(String key, int fallback) {
        return Integer.parseInt(setting(key, Integer.toString(fallback)));
    }
}
