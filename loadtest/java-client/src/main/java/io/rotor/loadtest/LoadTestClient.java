package io.rotor.loadtest;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.rotor.client.AcknowledgmentStatus;
import io.rotor.client.ConsumeOptions;
import io.rotor.client.NewRotorTask;
import io.rotor.client.RotorClient;
import io.rotor.client.RotorClientOptions;
import io.rotor.client.RotorConsumer;
import io.rotor.client.RotorTask;
import io.rotor.client.TaskResult;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public final class LoadTestClient {
    private static final int SEED_BATCH = 500;

    private final String name = setting("CLIENT_NAME", "java");
    private final String queue = setting("QUEUE", name);
    private final int taskCount = number("TASKS", 10_000);
    private final int payloadBytes = number("PAYLOAD_BYTES", 256);
    private final int prefetch = number("PREFETCH", 2_000);
    private final int processingMs = number("PROCESSING_MS", 5);
    private final int minDelayMs = number("RESCHEDULE_MIN_MS", 1_000);
    private final int maxDelayMs = Math.max(minDelayMs, number("RESCHEDULE_MAX_MS", 9_000));
    private final double pastRatio = Double.parseDouble(setting("PAST_RATIO", "0.02"));
    private final int initialSpreadMs = number("INITIAL_SPREAD_MS", maxDelayMs);
    private final int seedConcurrency = Math.max(1, number("SEED_CONCURRENCY", 8));

    private final AtomicLong received = new AtomicLong();
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong seeded = new AtomicLong();
    private final AtomicInteger claimed = new AtomicInteger();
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

        boolean done = false;
        while (!stopping) {
            try {
                // Repeating it is harmless, and brings back a queue that was deleted.
                client.createQueue(queue);
                // Consuming while seeding keeps the tasks that fall due during a long seed from piling up.
                try (RotorConsumer consumer = client.consume(queue, (task, context) -> process(task), options)) {
                    if (!done) {
                        seed(client);
                        done = true;
                    }
                    consumer.completion().join();
                }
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

    private void seed(RotorClient client) throws InterruptedException {
        claimed.set(0);
        seeded.set(0);
        ExecutorService seeders = Executors.newFixedThreadPool(seedConcurrency);
        try {
            List<Callable<Void>> work = Collections.nCopies(seedConcurrency, () -> {
                seedBatches(client);
                return null;
            });
            for (Future<Void> result : seeders.invokeAll(work)) {
                result.get();
            }
        } catch (ExecutionException exception) {
            if (exception.getCause() instanceof RuntimeException cause) {
                throw cause;
            }
            throw new IllegalStateException(exception.getCause());
        } finally {
            seeders.shutdownNow();
        }
        if (stopping) {
            return;
        }
        System.out.println("Seeded " + taskCount + " tasks in queue " + queue + ".");
    }

    private void seedBatches(RotorClient client) throws InterruptedException {
        byte[] payload = new byte[payloadBytes];
        int first;
        while (!stopping && (first = claimed.getAndAdd(SEED_BATCH)) < taskCount) {
            List<NewRotorTask> tasks = new ArrayList<>(SEED_BATCH);
            for (int i = first; i < Math.min(first + SEED_BATCH, taskCount); i++) {
                Instant scheduleAt =
                        Instant.now().plusMillis(ThreadLocalRandom.current().nextInt(initialSpreadMs + 1));
                tasks.add(new NewRotorTask(name + "-" + i, payload, scheduleAt));
            }
            // Repeating it is harmless: existing tasks are left untouched.
            while (!stopping) {
                try {
                    client.enqueue(queue, tasks);
                    seeded.addAndGet(tasks.size());
                    break;
                } catch (StatusRuntimeException exception) {
                    System.out.println("Seeding failed, retrying: " + exception.getMessage());
                    Thread.sleep(1000);
                    if (exception.getStatus().getCode() == Status.Code.NOT_FOUND) {
                        client.createQueue(queue);
                    }
                }
            }
        }
    }

    private TaskResult process(RotorTask task) throws InterruptedException {
        received.incrementAndGet();
        Thread.sleep(processingMs);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        Instant now = Instant.now();
        if (random.nextDouble() < pastRatio) {
            return TaskResult.reschedule(now.minusMillis(random.nextInt(1, 1000)));
        }
        // With a fixed period the next run keeps the task's phase, skipping the runs that were missed.
        if (minDelayMs == maxDelayMs && minDelayMs > 0) {
            long late = Math.max(0, Duration.between(task.scheduledAt(), now).toMillis());
            return TaskResult.reschedule(task.scheduledAt().plusMillis((late / minDelayMs + 1) * minDelayMs));
        }
        return TaskResult.reschedule(now.plusMillis(random.nextInt(minDelayMs, maxDelayMs + 1)));
    }

    private void reportEveryFiveSeconds() {
        AtomicLong last = new AtomicLong();
        scheduler.scheduleAtFixedRate(() -> {
            long total = received.get();
            System.out.printf("received=%d rate=%d/s accepted=%d rejected=%d%n",
                    total, (total - last.getAndSet(total)) / 5, accepted.get(), rejected.get());
            long created = seeded.get();
            if (created < taskCount) {
                System.out.printf("seeding %d/%d%n", created, taskCount);
            }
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
