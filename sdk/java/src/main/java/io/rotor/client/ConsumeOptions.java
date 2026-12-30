package io.rotor.client;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;

public final class ConsumeOptions {
    final String consumer;
    final int maxInFlight;
    final Duration heartbeatInterval;
    final Duration minReconnectDelay;
    final Duration maxReconnectDelay;
    final Duration drainTimeout;
    final Consumer<Acknowledgment> onAcknowledged;

    private ConsumeOptions(Builder builder) {
        consumer = builder.consumer;
        maxInFlight = builder.maxInFlight;
        heartbeatInterval = builder.heartbeatInterval;
        minReconnectDelay = builder.minReconnectDelay;
        maxReconnectDelay = builder.maxReconnectDelay;
        drainTimeout = builder.drainTimeout;
        onAcknowledged = builder.onAcknowledged;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String consumer = "rotor-client";
        private int maxInFlight = 100;
        private Duration heartbeatInterval;
        private Duration minReconnectDelay = Duration.ofMillis(100);
        private Duration maxReconnectDelay = Duration.ofSeconds(10);
        private Duration drainTimeout = Duration.ofSeconds(30);
        private Consumer<Acknowledgment> onAcknowledged;

        /** Name of the consuming application, used as a metric label. */
        public Builder consumer(String consumer) {
            this.consumer = Objects.requireNonNull(consumer);
            return this;
        }

        /** Tasks handled at once, each on its own thread, and unacknowledged tasks the server may send ahead. */
        public Builder maxInFlight(int maxInFlight) {
            if (maxInFlight <= 0) {
                throw new IllegalArgumentException("maxInFlight must be positive.");
            }
            this.maxInFlight = maxInFlight;
            return this;
        }

        /** How often leases are renewed. By default a third of the lease, at most every 10 seconds. */
        public Builder heartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        public Builder minReconnectDelay(Duration minReconnectDelay) {
            this.minReconnectDelay = Objects.requireNonNull(minReconnectDelay);
            return this;
        }

        public Builder maxReconnectDelay(Duration maxReconnectDelay) {
            this.maxReconnectDelay = Objects.requireNonNull(maxReconnectDelay);
            return this;
        }

        /** How long a stopping consumer waits for running handlers and their acknowledgments. */
        public Builder drainTimeout(Duration drainTimeout) {
            this.drainTimeout = Objects.requireNonNull(drainTimeout);
            return this;
        }

        /** Told what the server did with each acknowledgment. It must not block. */
        public Builder onAcknowledged(Consumer<Acknowledgment> onAcknowledged) {
            this.onAcknowledged = onAcknowledged;
            return this;
        }

        public ConsumeOptions build() {
            return new ConsumeOptions(this);
        }
    }
}
