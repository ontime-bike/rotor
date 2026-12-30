package io.rotor.client;

public enum AcknowledgmentStatus {
    ACCEPTED,
    NOT_FOUND,
    VERSION_MISMATCH,
    NOT_IN_FLIGHT,
    INVALID,
    /** The outcome is unknown. */
    ERROR
}
