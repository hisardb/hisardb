package io.github.hisardb.point;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Stands between a node and another one, as a network whose delay changes. On one machine all groups of a round are
 * pinned within a millisecond, which is less than a write takes, so a rule that holds writes back would never matter.
 * The order of the bytes stays, as in TCP.
 */
final class SlowPath {
    private SlowPath() {}

    /** Listens on a port of its own for as long as the process runs, and sends on what it hears to {@code target}. */
    static String to(String target, long seed) throws IOException {
        int colon = target.lastIndexOf(':');
        String host = target.substring(0, colon);
        int port = Integer.parseInt(target.substring(colon + 1));
        var listener = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var random = new Random(seed);
        daemon("slow-path-" + port, () -> {
            while (true) {
                var from = listener.accept();
                try {
                    var to = new Socket(host, port);
                    daemon("slow-path-to-" + port, () -> copy(from, to, new Random(random.nextLong())));
                    daemon("slow-path-from-" + port, () -> copy(to, from, new Random(random.nextLong())));
                } catch (IOException away) {
                    // As if the node itself had refused.
                    from.close();
                }
            }
        });
        return "127.0.0.1:" + listener.getLocalPort();
    }

    private static void copy(Socket from, Socket to, Random random) throws Exception {
        try (from; to) {
            from.setTcpNoDelay(true);
            to.setTcpNoDelay(true);
            var bytes = new byte[64 << 10];
            for (int read = from.getInputStream().read(bytes); read >= 0; read = from.getInputStream().read(bytes)) {
                // Most are short, or no round would end well. A few are longer than a hold may last.
                int kind = random.nextInt(60);
                TimeUnit.MICROSECONDS.sleep(random.nextInt(kind == 0 ? 500_000 : kind < 10 ? 60_000 : 4_000));
                to.getOutputStream().write(bytes, 0, read);
            }
        } catch (IOException closed) {
            // Closing both tells the other side.
        }
    }

    private interface Work {
        void run() throws Exception;
    }

    private static void daemon(String name, Work work) {
        Thread.ofPlatform().daemon().name(name).start(() -> {
            try {
                work.run();
            } catch (Exception failed) {
                throw new IllegalStateException(name, failed);
            }
        });
    }
}
