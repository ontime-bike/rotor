package io.rotor.client;

import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.rotor.v1.ConsumeRequest;
import io.rotor.v1.ConsumeResponse;
import io.rotor.v1.RotorGrpc;
import io.rotor.v1.TaskDelivery;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Lets a test script what the server says on each consume stream. */
final class FakeServer implements AutoCloseable {
    final BlockingQueue<Stream> streams = new LinkedBlockingQueue<>();
    private final Server server;

    FakeServer() throws IOException {
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new RotorGrpc.RotorImplBase() {
                    @Override
                    public StreamObserver<ConsumeRequest> consume(StreamObserver<ConsumeResponse> responses) {
                        Stream stream = new Stream(responses);
                        streams.add(stream);
                        return stream;
                    }
                })
                .build()
                .start();
    }

    String address() {
        return "http://127.0.0.1:" + server.getPort();
    }

    Stream nextStream() throws InterruptedException {
        return await(streams);
    }

    @Override
    public void close() {
        server.shutdownNow();
    }

    private static <T> T await(BlockingQueue<T> queue) throws InterruptedException {
        T next = queue.poll(10, TimeUnit.SECONDS);
        if (next == null) {
            throw new AssertionError("Nothing arrived.");
        }
        return next;
    }

    static final class Stream implements StreamObserver<ConsumeRequest> {
        final BlockingQueue<ConsumeRequest> requests = new LinkedBlockingQueue<>();
        private final StreamObserver<ConsumeResponse> responses;

        private Stream(StreamObserver<ConsumeResponse> responses) {
            this.responses = responses;
        }

        ConsumeRequest next() throws InterruptedException {
            return await(requests);
        }

        /** The next request of the given kind, skipping others. */
        ConsumeRequest next(ConsumeRequest.MessageCase kind) throws InterruptedException {
            ConsumeRequest request = next();
            while (request.getMessageCase() != kind) {
                request = next();
            }
            return request;
        }

        void deliver(String taskId, long leaseRemainingMs) {
            responses.onNext(ConsumeResponse.newBuilder()
                    .addTasks(TaskDelivery.newBuilder()
                            .setTaskId(taskId)
                            .setVersion(1)
                            .setLeaseRemainingMs(leaseRemainingMs)
                            .setLeaseExpiresAtUnixMs(System.currentTimeMillis() + leaseRemainingMs))
                    .build());
        }

        void respond(ConsumeResponse response) {
            responses.onNext(response);
        }

        void fail(Status status) {
            responses.onError(status.asRuntimeException());
        }

        @Override
        public void onNext(ConsumeRequest request) {
            requests.add(request);
        }

        @Override
        public void onError(Throwable error) {
        }

        @Override
        public void onCompleted() {
            responses.onCompleted();
        }
    }
}
