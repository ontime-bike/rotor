package io.rotor.client;

import java.time.Instant;

/** One delivery of a task. */
public record RotorTask(String id, byte[] payload, Instant scheduledAt, long version) {
}
