package io.rotor.loadtest;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.rotor.v1.Ack;
import io.rotor.v1.AckBatch;
import io.rotor.v1.AckResult;
import io.rotor.v1.AckStatus;
import io.rotor.v1.ConsumeRequest;
import io.rotor.v1.ConsumeResponse;
import io.rotor.v1.CreateQueueRequest;
import io.rotor.v1.EnqueueRequest;
import io.rotor.v1.NewTask;
import io.rotor.v1.Reschedule;
import io.rotor.v1.RotorGrpc;
import io.rotor.v1.Subscribe;
import io.rotor.v1.TaskDelivery;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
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
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    public static void main(String[] args) throws InterruptedException {
        new LoadTestClient().run(setting("ROTOR_ADDRESS", "http://localhost:8080"));
    }

    private void run(String address) throws InterruptedException {
        ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(address.replaceFirst("^https?://", ""));
        if (!address.startsWith("https://")) {
            builder.usePlaintext();
        }
        Metadata headers = new Metadata();
        String token = setting("ROTOR_TOKEN", "");
        if (!token.isEmpty()) {
            headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
        }
        ManagedChannel connection = builder.build();
        Channel channel = ClientInterceptors.intercept(connection, MetadataUtils.newAttachHeadersInterceptor(headers));
        reportEveryFiveSeconds();

        boolean seeded = false;
        while (true) {
            try {
                // Repeating it is harmless, and brings back a queue that was deleted.
                RotorGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(30, TimeUnit.SECONDS)
                        .createQueue(CreateQueueRequest.newBuilder().setQueue(queue).build());
                if (!seeded) {
                    seed(RotorGrpc.newBlockingStub(channel));
                    seeded = true;
                }
                consume(RotorGrpc.newStub(channel));
            } catch (RuntimeException exception) {
                System.out.println("Connection lost, retrying: " + exception.getMessage());
            }
            Thread.sleep(1000);
        }
    }

    private void seed(RotorGrpc.RotorBlockingStub stub) {
        ByteString payload = ByteString.copyFrom(new byte[payloadBytes]);
        EnqueueRequest.Builder request = EnqueueRequest.newBuilder().setQueue(queue);
        int bytes = 0;
        for (int i = 0; i < taskCount; i++) {
            NewTask task = NewTask.newBuilder()
                    .setTaskId(name + "-" + i)
                    .setPayload(payload)
                    .setScheduleAtUnixMs(
                            System.currentTimeMillis() + ThreadLocalRandom.current().nextInt(maxDelayMs + 1))
                    .build();
            int size = CodedOutputStream.computeMessageSize(1, task);
            if (request.getTasksCount() == 500 || (bytes > 0 && bytes + size > 2 * 1024 * 1024)) {
                stub.withDeadlineAfter(30, TimeUnit.SECONDS).enqueue(request.build());
                request.clearTasks();
                bytes = 0;
            }
            request.addTasks(task);
            bytes += size;
        }
        if (request.getTasksCount() > 0) {
            stub.withDeadlineAfter(30, TimeUnit.SECONDS).enqueue(request.build());
        }
        System.out.println("Seeded " + taskCount + " tasks in queue " + queue + ".");
    }

    /** Consumes one stream until it ends. */
    private void consume(RotorGrpc.RotorStub stub) throws InterruptedException {
        LinkedBlockingQueue<Ack> acks = new LinkedBlockingQueue<>();
        CountDownLatch closed = new CountDownLatch(1);
        StreamObserver<ConsumeRequest> requests = stub.consume(new StreamObserver<>() {
            @Override
            public void onNext(ConsumeResponse response) {
                for (AckResult result : response.getResultsList()) {
                    (result.getStatus() == AckStatus.ACK_STATUS_ACCEPTED ? accepted : rejected).incrementAndGet();
                }
                for (TaskDelivery task : response.getTasksList()) {
                    received.incrementAndGet();
                    scheduler.schedule(() -> acks.add(reschedule(task)), processingMs, TimeUnit.MILLISECONDS);
                }
            }

            @Override
            public void onError(Throwable error) {
                System.out.println("Stream failed: " + error.getMessage());
                closed.countDown();
            }

            @Override
            public void onCompleted() {
                closed.countDown();
            }
        });

        // Only this thread writes to the request stream.
        requests.onNext(ConsumeRequest.newBuilder()
                .setSubscribe(Subscribe.newBuilder().setQueue(queue).setConsumer(name).setMaxInFlight(prefetch))
                .build());
        List<Ack> batch = new ArrayList<>();
        while (closed.getCount() > 0) {
            Ack first = acks.poll(100, TimeUnit.MILLISECONDS);
            if (first == null) {
                continue;
            }
            batch.add(first);
            acks.drainTo(batch, 499);
            requests.onNext(ConsumeRequest.newBuilder()
                    .setAcks(AckBatch.newBuilder().addAllAcks(batch))
                    .build());
            batch.clear();
        }
    }

    private Ack reschedule(TaskDelivery task) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        long now = System.currentTimeMillis();
        long scheduleAt = random.nextDouble() < pastRatio
                ? now - random.nextInt(1, 1000)
                : now + random.nextInt(minDelayMs, maxDelayMs + 1);
        return Ack.newBuilder()
                .setTaskId(task.getTaskId())
                .setVersion(task.getVersion())
                .setReschedule(Reschedule.newBuilder().setScheduleAtUnixMs(scheduleAt))
                .build();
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
