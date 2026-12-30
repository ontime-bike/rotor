package io.rotor.client;

/**
 * After a reconnect an acknowledgment is sent again, so one already applied is reported as
 * {@link AcknowledgmentStatus#NOT_FOUND} or {@link AcknowledgmentStatus#VERSION_MISMATCH}.
 */
public record Acknowledgment(String taskId, long version, AcknowledgmentStatus status) {
}
