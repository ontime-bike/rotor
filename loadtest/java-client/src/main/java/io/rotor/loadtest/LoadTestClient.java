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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public final class LoadTestClient {
    private static final String[] WORDS = {
        "order", "invoice", "retry", "customer", "shipment", "pending", "priority", "warehouse", "payment", "review",
        "express", "account", "region", "north", "south", "gift"
    };
    private static final Pattern PROGRESS = Pattern.compile("\"iteration\":(\\d+),\"updatedAt\":\\d+");

    private final String name = setting("CLIENT_NAME", "java");
    private final String queue = setting("QUEUE", name);
    private final int taskCount = number("TASKS", 10_000);
    private final int payloadBytes = number("PAYLOAD_BYTES", 256);
    private final int prefetch = number("PREFETCH", 2_000);
    private final int processingMs = number("PROCESSING_MS", 5);
    private final int minDelayMs = number("RESCHEDULE_MIN_MS", 1_000);
    private final int maxDelayMs = Math.max(minDelayMs, number("RESCHEDULE_MAX_MS", 9_000));
    private final double pastRatio = Double.parseDouble(setting("PAST_RATIO", "0.02"));

    // "queue:period,..." consumes existing tasks at a fixed period instead of seeding QUEUE.
    private final String subscribed = setting("SUBSCRIPTIONS", "");
    private final List<Subscription> subscriptions = subscribed.isEmpty()
            ? List.of(new Subscription(queue, minDelayMs, maxDelayMs))
            : Stream.of(subscribed.split(",")).map(text -> Subscription.parse(text.trim())).toList();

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

        boolean seeded = !subscribed.isEmpty() || taskCount == 0;
        while (!stopping) {
            List<RotorConsumer> consumers = new ArrayList<>();
            try {
                // Repeating it is harmless, and brings back a queue that was deleted.
                for (Subscription subscription : subscriptions) {
                    client.createQueue(subscription.queue());
                }
                if (!seeded) {
                    seed(client);
                    seeded = true;
                }
                for (Subscription subscription : subscriptions) {
                    consumers.add(client.consume(
                            subscription.queue(), (task, context) -> process(subscription, task), options));
                }
                CompletableFuture.anyOf(consumers.stream()
                                .map(consumer -> consumer.completion().toCompletableFuture())
                                .toArray(CompletableFuture[]::new))
                        .join();
            } catch (StatusRuntimeException | CompletionException exception) {
                System.out.println("Connection lost, retrying: " + exception.getMessage());
            } catch (IllegalStateException exception) {
                if (!stopping) {
                    throw exception;
                }
            } finally {
                consumers.forEach(RotorConsumer::close);
            }
            Thread.sleep(1000);
        }
    }

    private void seed(RotorClient client) {
        List<NewRotorTask> tasks = new ArrayList<>(taskCount);
        for (int i = 0; i < taskCount; i++) {
            Instant scheduleAt = Instant.now().plusMillis(ThreadLocalRandom.current().nextInt(maxDelayMs + 1));
            tasks.add(new NewRotorTask(name + "-" + i, createPayload(name + "-" + i), scheduleAt));
        }
        client.enqueue(queue, tasks);
        System.out.println("Seeded " + taskCount + " tasks in queue " + queue + ".");
    }

    private TaskResult process(Subscription subscription, RotorTask task) throws InterruptedException {
        received.incrementAndGet();
        Thread.sleep(processingMs);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        Instant now = Instant.now();
        byte[] payload = nextPayload(task, now);
        if (random.nextDouble() < pastRatio) {
            return TaskResult.reschedule(now.minusMillis(random.nextInt(1, 1000)), payload);
        }
        int min = subscription.minDelayMs();
        int max = subscription.maxDelayMs();
        // With a fixed period the next run keeps the task's phase, skipping the runs that were missed.
        if (min == max && min > 0) {
            long late = Math.max(0, Duration.between(task.scheduledAt(), now).toMillis());
            return TaskResult.reschedule(task.scheduledAt().plusMillis((late / min + 1) * min), payload);
        }
        return TaskResult.reschedule(now.plusMillis(random.nextInt(min, max + 1)), payload);
    }

    // The same JSON object as SamplePayload.cs writes, padded with notes to PAYLOAD_BYTES.
    private byte[] createPayload(String taskId) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        String start = String.format(Locale.ROOT,
                "{\"task\":\"%s\",\"customer\":%d,\"amount\":%.2f,\"iteration\":0,\"updatedAt\":%d,\"notes\":\"",
                taskId, random.nextInt(100_000), random.nextInt(100, 100_000) / 100.0, System.currentTimeMillis());
        int length = Math.max(0, payloadBytes - start.getBytes(StandardCharsets.UTF_8).length - 2);
        StringBuilder notes = new StringBuilder();
        while (notes.length() < length) {
            notes.append(WORDS[random.nextInt(WORDS.length)]).append(' ');
        }
        notes.setLength(length);
        return (start + notes + "\"}").getBytes(StandardCharsets.UTF_8);
    }

    private byte[] nextPayload(RotorTask task, Instant now) {
        Matcher match = PROGRESS.matcher(new String(task.payload(), StandardCharsets.UTF_8));
        if (!match.find()) {
            return createPayload(task.id());
        }
        String progress = "\"iteration\":" + (Long.parseLong(match.group(1)) + 1) + ",\"updatedAt\":" + now.toEpochMilli();
        return match.replaceFirst(progress).getBytes(StandardCharsets.UTF_8);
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

    private record Subscription(String queue, int minDelayMs, int maxDelayMs) {
        private static final Pattern FORMAT = Pattern.compile("([^:]+):(\\d+)(ms|s|m|h)");

        static Subscription parse(String text) {
            Matcher match = FORMAT.matcher(text);
            if (!match.matches()) {
                throw new IllegalArgumentException("'" + text + "' is not queue:period, such as jobs:5m.");
            }
            int unit = switch (match.group(3)) {
                case "ms" -> 1;
                case "s" -> 1_000;
                case "m" -> 60_000;
                default -> 3_600_000;
            };
            int milliseconds = Math.multiplyExact(Integer.parseInt(match.group(2)), unit);
            return new Subscription(match.group(1), milliseconds, milliseconds);
        }
    }
}
