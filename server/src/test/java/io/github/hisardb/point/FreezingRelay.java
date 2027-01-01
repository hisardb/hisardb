package io.github.hisardb.point;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

/** Passes connections on to an address until it freezes. They then stay open, and nothing comes through any more. */
final class FreezingRelay implements AutoCloseable {
    private final String host;
    private final int port;
    private final ServerSocket server = new ServerSocket();
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final CountDownLatch closed = new CountDownLatch(1);
    private final java.util.concurrent.atomic.AtomicInteger accepted = new java.util.concurrent.atomic.AtomicInteger();
    /** Connections with a lower number are frozen. */
    private volatile int frozen;

    FreezingRelay(String address) throws IOException {
        int colon = address.lastIndexOf(':');
        host = address.substring(0, colon);
        port = Integer.parseInt(address.substring(colon + 1));
        server.bind(new InetSocketAddress(host, 0));
        Thread.ofPlatform().daemon().start(() -> {
            try {
                while (true) {
                    var in = server.accept();
                    Socket out;
                    try {
                        out = new Socket(host, port);
                    } catch (IOException away) {
                        in.close();
                        continue;
                    }
                    sockets.add(in);
                    sockets.add(out);
                    int number = accepted.getAndIncrement();
                    pass(in, out, number);
                    pass(out, in, number);
                }
            } catch (IOException ended) {
                // The relay is closed.
            }
        });
    }

    String address() {
        return host + ":" + server.getLocalPort();
    }

    int connections() {
        return sockets.size() / 2;
    }

    void freeze() {
        frozen = Integer.MAX_VALUE;
    }

    /** Only the connections that are open now, as if the other end had lost its power and come back. */
    void freezeOpen() {
        frozen = accepted.get();
    }

    private void pass(Socket from, Socket to, int number) {
        Thread.ofPlatform().daemon().start(() -> {
            try (from; to) {
                var bytes = new byte[1 << 16];
                for (int n = from.getInputStream().read(bytes); n >= 0; n = from.getInputStream().read(bytes)) {
                    if (number < frozen) {
                        closed.await();
                        return;
                    }
                    to.getOutputStream().write(bytes, 0, n);
                }
                if (number < frozen) {
                    closed.await();
                }
            } catch (IOException | InterruptedException ended) {
                // The connection is closed.
            }
        });
    }

    @Override
    public void close() throws IOException {
        closed.countDown();
        server.close();
        for (var socket : sockets) {
            socket.close();
        }
    }
}
