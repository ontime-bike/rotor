package io.rotor.client;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** A real Rotor server, run from the Rotor.Host.dll that ROTOR_SERVER_DLL names. */
final class RotorServer implements AutoCloseable {
    private final Path data;
    private final List<String> arguments;
    private final boolean tls;
    private final int port = freePort();
    private final int healthPort = freePort();
    private Process process;

    RotorServer(Path data, boolean tls, String... arguments) throws IOException, InterruptedException {
        this.data = data;
        this.tls = tls;
        this.arguments = List.of(arguments);
        start();
    }

    String address() {
        return (tls ? "https" : "http") + "://127.0.0.1:" + port;
    }

    void start() throws IOException, InterruptedException {
        Path dll = Path.of(System.getenv("ROTOR_SERVER_DLL")).toAbsolutePath();
        List<String> command = new ArrayList<>(List.of(
                "dotnet",
                dll.toString(),
                "--Kestrel:Endpoints:Grpc:Url=" + address(),
                "--Kestrel:Endpoints:Http:Url=http://127.0.0.1:" + healthPort,
                "--Rotor:PartitionCount=4",
                "--Rotor:Storage:ConnectionString=" + data.resolve("data")));
        command.addAll(arguments);
        process = new ProcessBuilder(command)
                // Where appsettings.json is.
                .directory(dll.getParent().toFile())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(data.resolve("server.log").toFile()))
                .start();
        awaitReady();
    }

    void stop() throws InterruptedException {
        process.destroy();
        if (!process.waitFor(20, TimeUnit.SECONDS)) {
            process.destroyForcibly().waitFor();
        }
    }

    @Override
    public void close() throws InterruptedException {
        stop();
    }

    private void awaitReady() throws InterruptedException {
        HttpClient http = HttpClient.newHttpClient();
        HttpRequest ready =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + healthPort + "/health/ready")).build();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline && process.isAlive()) {
            try {
                if (http.send(ready, HttpResponse.BodyHandlers.discarding()).statusCode() == 200) {
                    return;
                }
            } catch (IOException e) {
                // Not listening yet.
            }
            Thread.sleep(100);
        }
        process.destroyForcibly();
        throw new AssertionError("The server did not start; see " + data.resolve("server.log"));
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
