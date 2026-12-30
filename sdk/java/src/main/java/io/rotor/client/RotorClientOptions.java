package io.rotor.client;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

public final class RotorClientOptions {
    final String address;
    final String token;
    final Path caPath;
    final Path certificatePath;
    final Path keyPath;
    final Duration requestTimeout;

    private RotorClientOptions(Builder builder) {
        address = builder.address;
        token = builder.token;
        caPath = builder.caPath;
        certificatePath = builder.certificatePath;
        keyPath = builder.keyPath;
        requestTimeout = builder.requestTimeout;
    }

    /** The address of the server or load balancer, such as {@code https://rotor:8080}. */
    public static Builder builder(String address) {
        return new Builder(address);
    }

    public static final class Builder {
        private final String address;
        private String token;
        private Path caPath;
        private Path certificatePath;
        private Path keyPath;
        private Duration requestTimeout = Duration.ofSeconds(30);

        private Builder(String address) {
            this.address = Objects.requireNonNull(address);
        }

        /** Sent as a bearer token. Without TLS it can be read on the network. */
        public Builder token(String token) {
            this.token = token;
            return this;
        }

        /** PEM file of the authorities that sign server certificates. The system's are used when unset. */
        public Builder caPath(Path caPath) {
            this.caPath = caPath;
            return this;
        }

        /** PEM file of the client certificate and its intermediates, for mutual TLS. */
        public Builder certificatePath(Path certificatePath) {
            this.certificatePath = certificatePath;
            return this;
        }

        /** PEM file of the certificate's unencrypted PKCS#8 key, unless it is in the certificate's file. */
        public Builder keyPath(Path keyPath) {
            this.keyPath = keyPath;
            return this;
        }

        /** Deadline of every call but consuming. */
        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = Objects.requireNonNull(requestTimeout);
            return this;
        }

        public RotorClientOptions build() {
            return new RotorClientOptions(this);
        }
    }
}
