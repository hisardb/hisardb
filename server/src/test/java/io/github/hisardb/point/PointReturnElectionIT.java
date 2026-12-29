package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** M1-62: a voter that was alone for long asks the one that comes back for its vote at once. */
class PointReturnElectionIT {
    @TempDir
    Path directory;

    /** How the voter that comes back was away. */
    enum Away {
        /** Its connections were refused. gRPC then waits longer after each one, and fails every request until then. */
        REFUSED(45),
        /** An earlier connection to it stays open, and nothing answers there, as after a loss of power. */
        SILENT(10);

        private final long seconds;

        Away(long seconds) {
            this.seconds = seconds;
        }
    }

    /** The voter that comes back has the shorter log, so only the one that was alone can win. */
    @ParameterizedTest
    @EnumSource(Away.class)
    @Timeout(280)
    void aVoterThatWasAloneLeadsSoonAfterTheSecondOneIsBack(Away away) throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {}); var silent = new Silent()) {
            cluster.startAll();
            int stays = cluster.awaitLeader(0, -1);
            int back = (stays + 1) % HostCluster.HOSTS;
            int gone = (stays + 2) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 100, written);
            stop(cluster, back);
            cluster.fill(0, 5, 20, 100, written);
            stop(cluster, gone);
            if (away == Away.SILENT) {
                silent.answerNothingAt(cluster.peers.get(back).getAddress());
            }
            Thread.sleep(TimeUnit.SECONDS.toMillis(away.seconds));
            if (away == Away.SILENT) {
                assertTrue(silent.connections() > 0, "a connection was opened");
                silent.leavePort();
            }
            cluster.recover(back);
            long open = System.nanoTime();
            while (!cluster.node(stays, 0).raftStateSummary().contains("role=LEADER")) {
                assertTrue(System.nanoTime() - open < TimeUnit.SECONDS.toNanos(12), "a leader within 12 s: "
                        + cluster.node(stays, 0).raftStateSummary());
                Thread.sleep(20);
            }
            System.out.printf("%s for %d s: a leader after %d ms%n", away, away.seconds,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - open));
            assertEquals(stays, cluster.awaitLeader(0, -1));
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** Takes connections at an address and never says anything. They stay open when the port is free again. */
    private static final class Silent implements AutoCloseable {
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private ServerSocket server;

        void answerNothingAt(String address) throws IOException {
            int colon = address.lastIndexOf(':');
            server = new ServerSocket();
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1))));
            var listening = server;
            Thread.ofPlatform().daemon().start(() -> {
                try {
                    while (true) {
                        sockets.add(listening.accept());
                    }
                } catch (IOException closed) {
                    // The port is free.
                }
            });
        }

        int connections() {
            return sockets.size();
        }

        void leavePort() throws IOException {
            server.close();
        }

        @Override
        public void close() throws IOException {
            if (server != null) {
                server.close();
            }
            for (var socket : sockets) {
                socket.close();
            }
        }
    }

    private static void stop(HostCluster cluster, int host) throws Exception {
        cluster.hosts[host].close();
        cluster.hosts[host] = null;
    }
}
