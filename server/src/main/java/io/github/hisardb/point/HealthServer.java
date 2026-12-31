package io.github.hisardb.point;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * Plain HTTP for probes and metrics (ADR 0015 decision 8). It shows states and numbers, and no keys or values.
 *
 * <ul>
 * <li>{@code /live}: the process answers. Nothing about the groups, because a restart does not give one its majority back.
 * <li>{@code /ready}: whether the node has caught up ({@link Readiness}), and otherwise why not.
 * <li>{@code /metrics}: the text format of Prometheus.
 * </ul>
 */
final class HealthServer implements AutoCloseable {
    static {
        // The server of the JDK has these limits only as properties, read once. Whoever sets one wins.
        limit("jdk.httpserver.maxConnections", ConnectionLimit.ofProbes());
        // In seconds, so that nobody holds a connection by sending or reading slowly.
        limit("sun.net.httpserver.maxReqTime", 10);
        limit("sun.net.httpserver.maxRspTime", 30);
        // In milliseconds: how often it looks for connections that say nothing. The default adds up to 10 s to the time above.
        limit("sun.net.httpserver.clockTick", 1_000);
    }

    private final HttpServer server;

    private static void limit(String property, int value) {
        if (System.getProperty(property) == null) {
            System.setProperty(property, Integer.toString(value));
        }
    }

    private HealthServer(HttpServer server) {
        this.server = server;
    }

    /** @param missing why the node is not ready, or nothing if it is */
    static HealthServer open(InetSocketAddress address, Supplier<List<String>> missing, Supplier<String> metrics)
            throws IOException {
        var server = HttpServer.create(address, 16);
        server.createContext("/", exchange -> {
            try (exchange) {
                String method = exchange.getRequestMethod();
                if (!method.equals("GET") && !method.equals("HEAD")) {
                    exchange.getResponseHeaders().set("Allow", "GET, HEAD");
                    answer(exchange, 405, "text/plain", "Only GET\n");
                    return;
                }
                switch (exchange.getRequestURI().getPath()) {
                    case "/live" -> answer(exchange, 200, "text/plain", "live\n");
                    case "/ready" -> {
                        var reasons = missing.get();
                        answer(exchange, reasons.isEmpty() ? 200 : 503, "text/plain",
                                reasons.isEmpty() ? "ready\n" : String.join("\n", reasons) + "\n");
                    }
                    case "/metrics" -> answer(exchange, 200, "text/plain; version=0.0.4", metrics.get());
                    default -> answer(exchange, 404, "text/plain", "/live, /ready or /metrics\n");
                }
            }
        });
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        return new HealthServer(server);
    }

    private static void answer(HttpExchange exchange, int status, String type, String text) throws IOException {
        byte[] body = text.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        boolean head = exchange.getRequestMethod().equals("HEAD");
        exchange.sendResponseHeaders(status, head ? -1 : body.length);
        if (!head) {
            exchange.getResponseBody().write(body);
        }
    }

    int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
