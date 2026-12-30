package io.rotor.client;

import java.time.Instant;

/** A task to create. It is due at once unless {@code scheduleAt} is set. */
public record NewRotorTask(String id, byte[] payload, Instant scheduleAt) {
    public NewRotorTask(String id, byte[] payload) {
        this(id, payload, null);
    }
}
