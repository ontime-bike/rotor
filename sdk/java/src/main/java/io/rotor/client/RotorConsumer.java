package io.rotor.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Status;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.rotor.v1.Ack;
import io.rotor.v1.AckBatch;
import io.rotor.v1.AckResult;
import io.rotor.v1.AckStatus;
import io.rotor.v1.Complete;
import io.rotor.v1.ConsumeRequest;
import io.rotor.v1.ConsumeResponse;
import io.rotor.v1.Drain;
import io.rotor.v1.Heartbeat;
import io.rotor.v1.HeartbeatResult;
import io.rotor.v1.Reschedule;
import io.rotor.v1.RotorGrpc;
import io.rotor.v1.Subscribe;
import io.rotor.v1.TaskDelivery;
import io.rotor.v1.TaskRef;
import java.lang.System.Logger.Level;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A running consumption of a queue. Handlers and their acknowledgments outlive the streams: after a reconnect, the new
 * stream renews the leases and sends what the server has not answered.
 *
 * <p>All state below belongs to the one thread of {@code loop}.
 */
public final class RotorConsumer implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(RotorConsumer.class.getName());
    private static final int MAX_BATCH_ITEMS = 500;
    private static final int MAX_BATCH_BYTES = 2 * 1024 * 1024;
    // The server's default limit on a message, less room for the envelope.
    private static final int MAX_ACK_BYTES = 4 * 1024 * 1024 - 1024;
    private static final long TICK_MS = 10;
    private static final AtomicInteger IDS = new AtomicInteger();

    private final RotorGrpc.RotorStub stub;
    private final Runnable reconnectNow;
    private final String queue;
    private final TaskHandler handler;
    private final ConsumeOptions options;
    private final CompletableFuture<Void> completion = new CompletableFuture<>();
    private final ScheduledThreadPoolExecutor loop;
    private final ThreadPoolExecutor handlers;

    private final Map<String, Running> running = new HashMap<>();
    private final Map<AckKey, PendingAck> acks = new LinkedHashMap<>();
    private Stream stream;
    private long reconnectDelayNanos;
    private boolean flushQueued;
    private boolean finished;
    private volatile boolean stopping;

    RotorConsumer(
            RotorGrpc.RotorStub stub,
            Runnable reconnectNow,
            String queue,
            TaskHandler handler,
            ConsumeOptions options) {
        this.stub = stub;
        this.reconnectNow = reconnectNow;
        this.queue = queue;
        this.handler = handler;
        this.options = options;
        String name = "rotor-" + queue + "-" + IDS.incrementAndGet();
        loop = new ScheduledThreadPoolExecutor(1, task -> new Thread(task, name));
        loop.setRemoveOnCancelPolicy(true);
        AtomicInteger threads = new AtomicInteger();
        ThreadFactory factory = task -> new Thread(task, name + "-handler-" + threads.incrementAndGet());
        handlers = new ThreadPoolExecutor(
                options.maxInFlight, options.maxInFlight, 10, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), factory);
        handlers.allowCoreThreadTimeOut(true);
        reconnectDelayNanos = options.minReconnectDelay.toNanos();
    }

    void start() {
        loop.execute(this::connect);
        loop.scheduleWithFixedDelay(this::sendHeartbeats, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Completes once the consumer has stopped. It fails with a {@link io.grpc.StatusRuntimeException} if the server
     * refuses the consumer, as it does when the queue does not exist or is deleted.
     */
    public CompletableFuture<Void> completion() {
        return completion.copy();
    }

    /**
     * Stops without waiting: no more tasks are started, and the running handlers have the drain timeout to finish and
     * be acknowledged.
     */
    public void stop() {
        post(() -> {
            if (stopping) {
                return;
            }
            stopping = true;
            loop.schedule(() -> finish(null), options.drainTimeout.toNanos(), TimeUnit.NANOSECONDS);
            if (stream == null) {
                finishIfDrained();
            } else {
                flush();
            }
        });
    }

    /** Stops and waits. Does not wait when called from a handler or a callback of this consumer. */
    @Override
    public void close() {
        stop();
        String thread = Thread.currentThread().getName();
        if (thread.startsWith("rotor-" + queue + "-")) {
            return;
        }
        // A failure is reported by completion().
        completion.handle((result, error) -> null).join();
    }

    private void post(Runnable action) {
        try {
            loop.execute(() -> {
                if (!finished) {
                    action.run();
                }
            });
        } catch (RejectedExecutionException e) {
            // Already stopped.
        }
    }

    private void connect() {
        if (finished) {
            return;
        }
        running.values().forEach(task -> task.heartbeatDue = System.nanoTime());
        acks.values().forEach(ack -> ack.sent = false);
        Stream next = new Stream();
        stream = next;
        reconnectNow.run();
        stub.consume(next);
        next.send(ConsumeRequest.newBuilder()
                .setSubscribe(Subscribe.newBuilder()
                        .setQueue(queue)
                        .setConsumer(options.consumer)
                        .setMaxInFlight(options.maxInFlight)));
    }

    private void disconnected(Stream broken, Throwable error) {
        if (broken != stream) {
            return;
        }
        stream = null;
        if (error != null) {
            Status status = Status.fromThrowable(error);
            switch (status.getCode()) {
                case UNAUTHENTICATED, PERMISSION_DENIED, INVALID_ARGUMENT, UNIMPLEMENTED, NOT_FOUND -> {
                    finish(status.asRuntimeException());
                    return;
                }
                default -> LOG.log(Level.WARNING, "The consumer stream broke", error);
            }
        }
        if (stopping && isDrained()) {
            finish(null);
            return;
        }
        long max = options.maxReconnectDelay.toNanos();
        if (System.nanoTime() - broken.started > max) {
            reconnectDelayNanos = options.minReconnectDelay.toNanos();
        }
        // Jitter keeps consumers that lost the same server from returning together.
        long delay = (long) (reconnectDelayNanos * ThreadLocalRandom.current().nextDouble(0.5, 1));
        reconnectDelayNanos = Math.min(reconnectDelayNanos * 2, max);
        loop.schedule(this::connect, delay, TimeUnit.NANOSECONDS);
    }

    private void receive(ConsumeResponse response) {
        for (AckResult result : response.getResultsList()) {
            if (acks.remove(new AckKey(result.getTaskId(), result.getVersion())) != null) {
                report(result);
            }
        }
        response.getHeartbeatsList().forEach(this::renewed);
        // A stopping consumer starts nothing; the task returns when its lease expires.
        if (!stopping) {
            response.getTasksList().forEach(this::startTask);
        }
        flush();
    }

    private void report(AckResult result) {
        if (options.onAcknowledged == null) {
            return;
        }
        AcknowledgmentStatus status = switch (result.getStatus()) {
            case ACK_STATUS_ACCEPTED -> AcknowledgmentStatus.ACCEPTED;
            case ACK_STATUS_NOT_FOUND -> AcknowledgmentStatus.NOT_FOUND;
            case ACK_STATUS_VERSION_MISMATCH -> AcknowledgmentStatus.VERSION_MISMATCH;
            case ACK_STATUS_NOT_IN_FLIGHT -> AcknowledgmentStatus.NOT_IN_FLIGHT;
            case ACK_STATUS_INVALID -> AcknowledgmentStatus.INVALID;
            default -> AcknowledgmentStatus.ERROR;
        };
        try {
            options.onAcknowledged.accept(new Acknowledgment(result.getTaskId(), result.getVersion(), status));
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "onAcknowledged failed for task " + result.getTaskId(), e);
        }
    }

    private void renewed(HeartbeatResult heartbeat) {
        Running task = running.get(heartbeat.getTaskId());
        if (task == null || task.version != heartbeat.getVersion()) {
            return;
        }
        if (heartbeat.getStatus() == AckStatus.ACK_STATUS_ACCEPTED) {
            task.interval = heartbeatInterval(heartbeat.getLeaseRemainingMs(), heartbeat.getLeaseExpiresAtUnixMs());
            expireIn(task, heartbeat.getLeaseRemainingMs());
        } else if (heartbeat.getStatus() != AckStatus.ACK_STATUS_ERROR) {
            LOG.log(Level.WARNING, "Task {0} lost its lease: {1}", heartbeat.getTaskId(), heartbeat.getStatus());
            running.remove(heartbeat.getTaskId());
            task.stopExpiry();
            task.cancel();
        }
    }

    private void startTask(TaskDelivery delivery) {
        Running task = new Running(delivery.getVersion());
        task.interval = heartbeatInterval(delivery.getLeaseRemainingMs(), delivery.getLeaseExpiresAtUnixMs());
        task.heartbeatDue = System.nanoTime() + task.interval;
        expireIn(task, delivery.getLeaseRemainingMs());
        // A delivery of a task still being handled means the older attempt lost its lease.
        Running previous = running.put(delivery.getTaskId(), task);
        if (previous != null) {
            previous.stopExpiry();
            previous.cancel();
        }
        RotorTask delivered = new RotorTask(
                delivery.getTaskId(),
                delivery.getPayload().toByteArray(),
                Instant.ofEpochMilli(delivery.getScheduleAtUnixMs()),
                delivery.getVersion());
        handlers.execute(() -> handle(delivered, task));
    }

    /** Runs on a handler thread. */
    private void handle(RotorTask task, Running state) {
        Ack ack = null;
        if (!stopping && state.enter()) {
            try {
                ack = toAck(task, handler.handle(task, state));
            } catch (Throwable e) {
                if (!state.isCancelled()) {
                    LOG.log(Level.ERROR, "Handling task " + task.id() + " failed", e);
                }
            } finally {
                state.exit();
            }
        }
        Ack result = ack;
        post(() -> {
            // Not there if the lease was lost.
            if (running.remove(task.id(), state)) {
                state.stopExpiry();
                // A handler told its lease ran out has no say in the task any more.
                if (result != null && !state.isCancelled()) {
                    acks.put(new AckKey(task.id(), task.version()), new PendingAck(result));
                }
            }
            queueFlush();
        });
    }

    private static Ack toAck(RotorTask task, TaskResult result) {
        Ack.Builder ack = Ack.newBuilder().setTaskId(task.id()).setVersion(task.version());
        if (result.scheduleAt == null) {
            ack.setComplete(Complete.getDefaultInstance());
        } else {
            Reschedule.Builder reschedule =
                    Reschedule.newBuilder().setScheduleAtUnixMs(result.scheduleAt.toEpochMilli());
            if (result.payload != null) {
                reschedule.setPayload(ByteString.copyFrom(result.payload));
            }
            ack.setReschedule(reschedule);
        }
        Ack built = ack.build();
        // Sending it would break every stream it was tried on.
        if (built.getSerializedSize() > MAX_ACK_BYTES) {
            throw new IllegalStateException("The new payload is too large to send.");
        }
        return built;
    }

    /** Lets the results that are already queued share a batch. */
    private void queueFlush() {
        if (!flushQueued) {
            flushQueued = true;
            post(() -> {
                flushQueued = false;
                flush();
            });
        }
    }

    private void flush() {
        Stream current = stream;
        if (current == null) {
            finishIfDrained();
            return;
        }
        if (current.halfClosed) {
            return;
        }
        // Ahead of the acks, or the capacity they free would be filled with more tasks.
        if (stopping && !current.drainSent) {
            current.send(ConsumeRequest.newBuilder().setDrain(Drain.getDefaultInstance()));
            current.drainSent = true;
        }
        while (current.requests.isReady()) {
            AckBatch.Builder batch = AckBatch.newBuilder();
            int bytes = 0;
            for (PendingAck pending : acks.values()) {
                if (pending.sent) {
                    continue;
                }
                int size = CodedOutputStream.computeMessageSize(1, pending.ack);
                if (batch.getAcksCount() == MAX_BATCH_ITEMS || bytes > 0 && bytes + size > MAX_BATCH_BYTES) {
                    break;
                }
                pending.sent = true;
                batch.addAcks(pending.ack);
                bytes += size;
            }
            if (batch.getAcksCount() == 0) {
                break;
            }
            current.send(ConsumeRequest.newBuilder().setAcks(batch));
        }
        if (stopping && isDrained()) {
            // The server then ends the stream.
            current.halfClosed = true;
            current.requests.onCompleted();
        }
    }

    private void sendHeartbeats() {
        Stream current = stream;
        if (finished || current == null || current.halfClosed) {
            return;
        }
        long now = System.nanoTime();
        Heartbeat.Builder heartbeat = Heartbeat.newBuilder();
        for (Map.Entry<String, Running> entry : running.entrySet()) {
            Running task = entry.getValue();
            if (!task.isCancelled() && task.heartbeatDue - now <= 0) {
                task.heartbeatDue = now + task.interval;
                heartbeat.addTasks(TaskRef.newBuilder().setTaskId(entry.getKey()).setVersion(task.version));
                if (heartbeat.getTasksCount() == MAX_BATCH_ITEMS) {
                    current.send(ConsumeRequest.newBuilder().setHeartbeat(heartbeat));
                    heartbeat.clear();
                }
            }
        }
        if (heartbeat.getTasksCount() > 0) {
            current.send(ConsumeRequest.newBuilder().setHeartbeat(heartbeat));
        }
    }

    // A server that does not send the time left leaves only its own clock to go by.
    private long heartbeatInterval(long leaseRemainingMs, long leaseExpiresAtUnixMs) {
        if (options.heartbeatInterval != null) {
            return options.heartbeatInterval.toNanos();
        }
        long left = leaseRemainingMs > 0 ? leaseRemainingMs : leaseExpiresAtUnixMs - System.currentTimeMillis();
        return TimeUnit.MILLISECONDS.toNanos(Math.max(10, Math.min(left / 3, 10_000)));
    }

    /** Cancels the handler when the lease runs out, whether or not the server can be reached. */
    private void expireIn(Running task, long milliseconds) {
        if (milliseconds > 0) {
            task.stopExpiry();
            task.expiry = loop.schedule(task::cancel, milliseconds, TimeUnit.MILLISECONDS);
        }
    }

    private boolean isDrained() {
        return running.isEmpty() && acks.isEmpty();
    }

    private void finishIfDrained() {
        if (stopping && isDrained()) {
            finish(null);
        }
    }

    private void finish(Throwable failure) {
        if (finished) {
            return;
        }
        finished = true;
        if (!isDrained()) {
            LOG.log(
                    Level.WARNING,
                    "The consumer stopped with {0} tasks unfinished and {1} acknowledgments unanswered",
                    running.size(),
                    acks.size());
        }
        stopping = true;
        running.values().forEach(Running::cancel);
        running.clear();
        if (stream != null) {
            stream.requests.cancel("The consumer stopped.", null);
            stream = null;
        }
        handlers.shutdown();
        loop.shutdownNow();
        // Callbacks on the future must not run on the loop, which is gone.
        if (failure == null) {
            completion.completeAsync(() -> null);
        } else {
            CompletableFuture.runAsync(() -> completion.completeExceptionally(failure));
        }
    }

    private final class Stream implements ClientResponseObserver<ConsumeRequest, ConsumeResponse> {
        final long started = System.nanoTime();
        ClientCallStreamObserver<ConsumeRequest> requests;
        boolean drainSent;
        boolean halfClosed;

        void send(ConsumeRequest.Builder request) {
            try {
                requests.onNext(request.build());
            } catch (IllegalStateException e) {
                // The call has ended; its response observer reports why.
            }
        }

        @Override
        public void beforeStart(ClientCallStreamObserver<ConsumeRequest> requestStream) {
            requests = requestStream;
            requestStream.setOnReadyHandler(() -> post(() -> {
                if (stream == this) {
                    flush();
                }
            }));
        }

        @Override
        public void onNext(ConsumeResponse response) {
            post(() -> {
                if (stream == this) {
                    receive(response);
                }
            });
        }

        @Override
        public void onError(Throwable error) {
            post(() -> disconnected(this, error));
        }

        @Override
        public void onCompleted() {
            post(() -> disconnected(this, null));
        }
    }

    private static final class Running implements TaskContext {
        final long version;
        long interval;
        long heartbeatDue;
        ScheduledFuture<?> expiry;
        private boolean cancelled;
        private Thread thread;

        Running(long version) {
            this.version = version;
        }

        @Override
        public synchronized boolean isCancelled() {
            return cancelled;
        }

        synchronized void cancel() {
            cancelled = true;
            if (thread != null) {
                thread.interrupt();
            }
        }

        synchronized boolean enter() {
            if (!cancelled) {
                thread = Thread.currentThread();
            }
            return !cancelled;
        }

        synchronized void exit() {
            thread = null;
            Thread.interrupted();
        }

        void stopExpiry() {
            if (expiry != null) {
                expiry.cancel(false);
            }
        }
    }

    private record AckKey(String taskId, long version) {
    }

    private static final class PendingAck {
        final Ack ack;
        boolean sent;

        PendingAck(Ack ack) {
            this.ack = ack;
        }
    }
}
