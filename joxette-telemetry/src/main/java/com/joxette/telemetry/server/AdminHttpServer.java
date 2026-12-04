package com.joxette.telemetry.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Minimal admin endpoint: {@code /health} for probes and {@code /metrics} for Prometheus. */
public final class AdminHttpServer implements AutoCloseable {

    private final HttpServer server;

    private AdminHttpServer(HttpServer server) {
        this.server = server;
    }

    public static AdminHttpServer start(int port, BooleanSupplier healthy, Supplier<String> scrape) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", ex -> {
            try (ex) {
                switch (ex.getRequestURI().getPath()) {
                    case "/health" -> {
                        boolean up = healthy.getAsBoolean();
                        respond(ex, up ? 200 : 503, "application/json", up ? "{\"status\":\"UP\"}" : "{\"status\":\"DOWN\"}");
                    }
                    case "/metrics" -> respond(ex, 200, "text/plain; version=0.0.4; charset=utf-8", scrape.get());
                    default -> respond(ex, 404, "text/plain; charset=utf-8", "not found");
                }
            }
        });
        server.start();
        return new AdminHttpServer(server);
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private static void respond(HttpExchange ex, int status, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
