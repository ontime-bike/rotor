package io.rotor.client;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** What a handler wants done with its task. */
public final class TaskResult {
    private static final TaskResult COMPLETE = new TaskResult(null, null);

    final Instant scheduleAt;
    final byte[] payload;

    private TaskResult(Instant scheduleAt, byte[] payload) {
        this.scheduleAt = scheduleAt;
        this.payload = payload;
    }

    /** Removes the task. */
    public static TaskResult complete() {
        return COMPLETE;
    }

    /** Runs the task again at the given time, keeping its payload. */
    public static TaskResult reschedule(Instant scheduleAt) {
        return reschedule(scheduleAt, null);
    }

    /** Runs the task again at the given time. A null payload keeps the current one. */
    public static TaskResult reschedule(Instant scheduleAt, byte[] payload) {
        return new TaskResult(Objects.requireNonNull(scheduleAt), payload);
    }

    public static TaskResult reschedule(Duration delay) {
        return reschedule(Instant.now().plus(delay), null);
    }

    public static TaskResult reschedule(Duration delay, byte[] payload) {
        return reschedule(Instant.now().plus(delay), payload);
    }
}
