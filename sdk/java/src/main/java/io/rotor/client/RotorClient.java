package io.rotor.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Channel;
import io.grpc.ChannelCredentials;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.TlsChannelCredentials;
import io.grpc.stub.MetadataUtils;
import io.rotor.v1.CreateQueueRequest;
import io.rotor.v1.DeleteQueueRequest;
import io.rotor.v1.DeleteRequest;
import io.rotor.v1.EnqueueRequest;
import io.rotor.v1.ListQueuesRequest;
import io.rotor.v1.NewTask;
import io.rotor.v1.RotorGrpc;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * A connection to Rotor. Thread safe; keep one for the life of the application.
 *
 * <p>Calls throw {@link io.grpc.StatusRuntimeException} when the server refuses or cannot be reached.
 */
public final class RotorClient implements AutoCloseable {
    private static final int MAX_BATCH_TASKS = 500;
    private static final int MAX_BATCH_BYTES = 2 * 1024 * 1024;

    private final RotorClientOptions options;
    private final ManagedChannel channel;
    private final RotorGrpc.RotorStub stub;
    private final RotorGrpc.RotorBlockingStub blocking;
    private final Set<RotorConsumer> consumers = ConcurrentHashMap.newKeySet();
    // Guarded by consumers.
    private boolean closed;

    public RotorClient(RotorClientOptions options) {
        this.options = options;
        URI address = URI.create(options.address);
        boolean tls = "https".equalsIgnoreCase(address.getScheme());
        if (!tls && !"http".equalsIgnoreCase(address.getScheme()) || address.getHost() == null) {
            throw new IllegalArgumentException("The address must be an http or https URL: " + options.address);
        }
        if (!tls && (options.caPath != null || options.certificatePath != null)) {
            throw new IllegalArgumentException("Certificates require an https address.");
        }
        int port = address.getPort() >= 0 ? address.getPort() : tls ? 443 : 80;
        channel = Grpc.newChannelBuilderForAddress(address.getHost(), port, credentials(tls, options))
                // Pings notice a server that vanished without closing the connection.
                .keepAliveTime(30, TimeUnit.SECONDS)
                .keepAliveTimeout(10, TimeUnit.SECONDS)
                .build();
        Channel intercepted = channel;
        if (options.token != null && !options.token.isEmpty()) {
            Metadata headers = new Metadata();
            headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + options.token);
            intercepted = ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(headers));
        }
        stub = RotorGrpc.newStub(intercepted);
        blocking = RotorGrpc.newBlockingStub(intercepted);
    }

    /**
     * Creates a queue, which tasks need before they can be added or consumed. Returns false if it already exists.
     * A name has 1 to 100 ASCII letters, digits, '.', '_' or '-'.
     */
    public boolean createQueue(String queue) {
        return calls().createQueue(CreateQueueRequest.newBuilder().setQueue(queue).build()).getCreated();
    }

    /** Deletes a queue and its tasks, and stops its consumers. Returns false if it does not exist. */
    public boolean deleteQueue(String queue) {
        return calls().deleteQueue(DeleteQueueRequest.newBuilder().setQueue(queue).build()).getDeleted();
    }

    public List<String> listQueues() {
        return List.copyOf(calls().listQueues(ListQueuesRequest.getDefaultInstance()).getQueuesList());
    }

    /** Creates a task that is due at once. Returns false if the queue already has one with the ID. */
    public boolean enqueue(String queue, String taskId, byte[] payload) {
        return enqueue(queue, taskId, payload, null);
    }

    public boolean enqueue(String queue, String taskId, byte[] payload, Instant scheduleAt) {
        return enqueue(queue, List.of(new NewRotorTask(taskId, payload, scheduleAt))).get(0);
    }

    /**
     * Returns one entry per task, false where the ID already existed. Large lists are sent in several requests, so a
     * failure can leave some of the tasks created.
     */
    public List<Boolean> enqueue(String queue, Iterable<NewRotorTask> tasks) {
        requireQueue(queue);
        List<Boolean> created = new ArrayList<>();
        EnqueueRequest.Builder request = EnqueueRequest.newBuilder().setQueue(queue);
        int bytes = 0;
        for (NewRotorTask task : tasks) {
            Instant scheduleAt = task.scheduleAt() != null ? task.scheduleAt() : Instant.now();
            NewTask next = NewTask.newBuilder()
                    .setTaskId(task.id())
                    .setPayload(ByteString.copyFrom(task.payload()))
                    .setScheduleAtUnixMs(scheduleAt.toEpochMilli())
                    .build();
            int size = CodedOutputStream.computeMessageSize(1, next);
            if (request.getTasksCount() == MAX_BATCH_TASKS || bytes > 0 && bytes + size > MAX_BATCH_BYTES) {
                created.addAll(calls().enqueue(request.build()).getCreatedList());
                request.clearTasks();
                bytes = 0;
            }
            request.addTasks(next);
            bytes += size;
        }
        if (request.getTasksCount() > 0) {
            created.addAll(calls().enqueue(request.build()).getCreatedList());
        }
        return created;
    }

    /** Returns false if the task does not exist or is at another version. A new task is at version 1. */
    public boolean delete(String queue, String taskId, long version) {
        DeleteRequest request =
                DeleteRequest.newBuilder().setQueue(queue).setTaskId(taskId).setVersion(version).build();
        return calls().delete(request).getDeleted();
    }

    public RotorConsumer consume(String queue, TaskHandler handler) {
        return consume(queue, handler, ConsumeOptions.builder().build());
    }

    /**
     * Starts running the handler for each task delivered from the queue, renewing its lease until it returns, and
     * reconnecting whenever the stream breaks. Delivery is at least once. Close the returned consumer to stop.
     */
    public RotorConsumer consume(String queue, TaskHandler handler, ConsumeOptions options) {
        requireQueue(queue);
        Objects.requireNonNull(handler);
        // A consumer is either refused or among those that close() stops.
        synchronized (consumers) {
            if (closed) {
                throw new IllegalStateException("The client is closed.");
            }
            RotorConsumer consumer = new RotorConsumer(stub, this::reconnectNow, queue, handler, options);
            consumers.add(consumer);
            consumer.completion().whenComplete((result, error) -> consumers.remove(consumer));
            consumer.start();
            return consumer;
        }
    }

    /** Stops the consumers, waiting for them to drain, and disconnects. */
    @Override
    public void close() {
        List<RotorConsumer> running;
        synchronized (consumers) {
            closed = true;
            running = List.copyOf(consumers);
        }
        running.forEach(RotorConsumer::stop);
        running.forEach(RotorConsumer::close);
        channel.shutdown();
        try {
            if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private RotorGrpc.RotorBlockingStub calls() {
        reconnectNow();
        return blocking.withDeadlineAfter(options.requestTimeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    // gRPC's backoff otherwise keeps calls failing for up to two minutes after an unreachable server returns.
    private void reconnectNow() {
        channel.resetConnectBackoff();
    }

    private static void requireQueue(String queue) {
        if (queue == null || queue.isEmpty()) {
            throw new IllegalArgumentException("A queue name is required.");
        }
    }

    private static ChannelCredentials credentials(boolean tls, RotorClientOptions options) {
        if (!tls) {
            return InsecureChannelCredentials.create();
        }
        TlsChannelCredentials.Builder builder = TlsChannelCredentials.newBuilder();
        try {
            if (options.caPath != null) {
                builder.trustManager(options.caPath.toFile());
            }
            if (options.certificatePath != null) {
                builder.keyManager(
                        options.certificatePath.toFile(),
                        (options.keyPath != null ? options.keyPath : options.certificatePath).toFile());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return builder.build();
    }
}
