package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Snapshots over the groups of three nodes, through the peer endpoints (ADR 0013, M2-02b). A chain of writes checks
 * them: number n goes to group 0, then to group 1, and so on, each after the answer to the one before. A snapshot of one
 * moment that holds number n in a group holds at least n in every group before it.
 */
@Timeout(180)
class SnapshotRoundsIT {
    private static final int GROUPS = 6;

    @TempDir
    Path directory;

    private final AtomicInteger suffix = new AtomicInteger();
    /** The last number that was acknowledged, by group. */
    private final int[] written = new int[GROUPS];

    @Test
    void snapshotsFromEveryNodeAreOfOneMoment() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            var peers = snapshots(cluster, Map.of());
            var ending = new AtomicBoolean();
            var writer = chain(cluster, ending);
            var taken = new ArrayList<CompletableFuture<Integer>>();
            for (var node : peers) {
                for (int lane = 0; lane < 2; lane++) {
                    int first = lane;
                    taken.add(CompletableFuture.supplyAsync(() -> {
                        try {
                            for (int i = 0; i < 40; i++) {
                                // One lane reads all groups, the other a part that moves.
                                int from = first == 0 ? 0 : i % (GROUPS - 1);
                                // On a busy machine the groups can be too slow for five seconds. A client asks again.
                                for (int tries = 1;; tries++) {
                                    try {
                                        check(cluster, node, from, first == 0 ? GROUPS : 2);
                                        break;
                                    } catch (ExecutionException unavailable) {
                                        if (tries == 3 || !(unavailable.getCause()
                                                instanceof SnapshotRouter.SnapshotUnavailable)) {
                                            throw unavailable;
                                        }
                                        System.out.println("SNAPSHOT ROUNDS again: " + unavailable.getCause().getMessage());
                                    }
                                }
                            }
                            return 40;
                        } catch (Exception failure) {
                            throw new AssertionError(failure);
                        }
                    }, task -> Thread.ofVirtual().start(task)));
                }
            }
            for (var lane : taken) {
                assertEquals(40, lane.get(120, TimeUnit.SECONDS));
            }
            ending.set(true);
            writer.get(60, TimeUnit.SECONDS);
            assertTrue(written[0] > 20, "writes went on: " + Arrays.toString(written));
            long coordinators = 0;
            for (var node : peers) {
                var counters = node.ask(SnapshotCoordinator::counters);
                System.out.println("SNAPSHOT ROUNDS " + counters);
                coordinators += counters.taken() > 0 ? 1 : 0;
            }
            assertEquals(1, coordinators, "one coordinator serves the scans of all nodes");
            quiet(cluster, peers);
        }
    }

    @Test
    void theNextCoordinatorTakesOverWhenTheFirstNodeStops() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            var peers = snapshots(cluster, Map.of());
            int first = cluster.awaitLeader(0, -1);
            int other = (first + 1) % 3;
            write(cluster, 1);
            check(cluster, peers.get(other), 0, GROUPS);
            var ending = new AtomicBoolean();
            var during = CompletableFuture.supplyAsync(() -> {
                int complete = 0;
                while (!ending.get()) {
                    try {
                        check(cluster, peers.get(other), 0, GROUPS);
                        complete++;
                    } catch (ExecutionException unavailable) {
                        assertInstanceOf(SnapshotRouter.SnapshotUnavailable.class, unavailable.getCause());
                    } catch (Exception failure) {
                        throw new AssertionError(failure);
                    }
                }
                return complete;
            }, task -> Thread.ofVirtual().start(task));
            Thread.sleep(300);
            stopped = first;
            cluster.hosts[first].close();
            cluster.hosts[first] = null;
            for (int group = 0; group < GROUPS; group++) {
                cluster.awaitLeader(group, first);
            }
            write(cluster, 2);
            check(cluster, peers.get(other), 0, GROUPS);
            check(cluster, peers.get((first + 2) % 3), 0, GROUPS);
            ending.set(true);
            assertTrue(during.get(60, TimeUnit.SECONDS) > 0);
            peers.remove(first);
            quiet(cluster, peers);
        }
    }

    @Test
    void aCoordinatorBehindADeadPathIsReplaced() throws Exception {
        // Connections open, but nothing answers there: a cut that no error tells of.
        try (var cluster = cluster(); var nowhere = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            cluster.startAll();
            for (int group = 0; group < GROUPS; group++) {
                cluster.lead(group, group % 3);
            }
            var dead = Map.of(cluster.id(0).toString(), "127.0.0.1:" + nowhere.getLocalPort());
            // Node 2 does not reach node 0, which coordinates and leads groups 0 and 3. The others do.
            var peers = snapshots(cluster, Map.of(2, dead));
            write(cluster, 1);
            long begin = System.nanoTime();
            check(cluster, peers.get(2), 0, GROUPS);
            long millis = Duration.ofNanos(System.nanoTime() - begin).toMillis();
            assertTrue(millis >= SnapshotRouter.RECEIPT.toMillis() && millis < 3_000, "took " + millis + " ms");
            assertTrue(peers.get(1).ask(SnapshotCoordinator::counters).taken() > 0, "node 1 coordinates");
            // It does not wait for the receipt of node 0 each time.
            begin = System.nanoTime();
            for (int i = 0; i < 5; i++) {
                check(cluster, peers.get(2), 0, GROUPS);
            }
            assertTrue(System.nanoTime() - begin < Duration.ofSeconds(4).toNanos());
            quiet(cluster, peers);
        }
    }

    @Test
    void snapshotsGoOnAfterAGroupChangesItsLeader() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            var peers = snapshots(cluster, Map.of());
            write(cluster, 1);
            for (int change = 0; change < 4; change++) {
                int group = change;
                check(cluster, peers.get(change % 3), 0, GROUPS);
                cluster.lead(group, (cluster.awaitLeader(group, -1) + 1) % 3);
                write(cluster, change + 2);
                for (var node : peers) {
                    check(cluster, node, 0, GROUPS);
                }
            }
            quiet(cluster, peers);
        }
    }

    @Test
    void aGroupWithoutAMajorityIsNamedAndTheOthersAreRead() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            var peers = snapshots(cluster, Map.of());
            write(cluster, 1);
            check(cluster, peers.get(0), 0, GROUPS);
            int stopped = GROUPS - 1;
            for (int host = 0; host < 3; host++) {
                cluster.isolate(host, stopped);
            }
            var both = peers.get(1).acquire(WholeScan.of(interval(stopped - 1, 2)), Duration.ofSeconds(3));
            check(cluster, peers.get(1), 0, GROUPS - 1);
            var unavailable = assertThrows(ExecutionException.class, () -> both.get(10, TimeUnit.SECONDS));
            assertInstanceOf(SnapshotRouter.SnapshotUnavailable.class, unavailable.getCause());
            assertEquals(cluster.groupId(stopped).getUuid(),
                    ((SnapshotRouter.SnapshotUnavailable) unavailable.getCause()).group(), unavailable.getMessage());
            for (int host = 0; host < 3; host++) {
                cluster.heal(host, stopped);
            }
            cluster.awaitLeader(stopped, -1);
            check(cluster, peers.get(1), 0, GROUPS);
            quiet(cluster, peers);
        }
    }

    /** M3-04c: every node replaces its connections to every other one again and again, and no snapshot fails for it. */
    @Test
    void connectionsAreRenewedWhileSnapshotsAreTaken() throws Exception {
        try (var cluster = cluster()) {
            cluster.startAll();
            var peers = snapshots(cluster, Map.of());
            write(cluster, 1);
            var ending = new AtomicBoolean();
            var writing = chain(cluster, ending);
            var renewals = new java.util.concurrent.atomic.AtomicInteger();
            var renewing = CompletableFuture.runAsync(() -> {
                try {
                    while (!ending.get()) {
                        for (int host = 0; host < 3; host++) {
                            String target = cluster.id(host).toString();
                            var old = PeerConnection.renew(target);
                            // Each may take some seconds, because Ratis lets its old streams end first.
                            var each = cluster.running().stream()
                                    .map(node -> Thread.ofVirtual().start(() -> node.renew(target))).toList();
                            for (var one : each) {
                                one.join();
                            }
                            old.forEach(io.grpc.ManagedChannel::shutdown);
                            renewals.incrementAndGet();
                        }
                    }
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            }, task -> Thread.ofVirtual().start(task));
            int taken = 0;
            for (long until = System.nanoTime() + Duration.ofSeconds(20).toNanos(); System.nanoTime() < until; taken++) {
                check(cluster, peers.get(taken % 3), 0, GROUPS);
            }
            ending.set(true);
            writing.get(60, TimeUnit.SECONDS);
            renewing.get(60, TimeUnit.SECONDS);
            System.out.println("M3-04c " + taken + " snapshots during " + renewals + " renewals");
            assertTrue(renewals.get() >= 3 && taken >= 10, taken + " snapshots, " + renewals + " renewals");
            quiet(cluster, peers);
        }
    }

    // Helpers

    private HostCluster cluster() throws Exception {
        return new HostCluster(directory, GROUPS, properties -> properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true),
                "1", "2", "3", "4", "5");
    }

    /** Starts the snapshots of every node. {@code wrong} replaces addresses that a node uses. */
    private static List<SnapshotPeers> snapshots(HostCluster cluster, Map<Integer, Map<String, String>> wrong) {
        var peers = new ArrayList<SnapshotPeers>();
        for (int host = 0; host < 3; host++) {
            var addresses = new HashMap<String, String>();
            cluster.peers.forEach(peer -> addresses.put(peer.getId().toString(), peer.getAddress()));
            addresses.putAll(wrong.getOrDefault(host, Map.of()));
            peers.add(cluster.hosts[host].startSnapshots(addresses));
        }
        return peers;
    }

    /** The keys of {@code count} groups. */
    private static ScanQuery interval(int from, int count) {
        return new ScanQuery(from == 0 ? null : ByteString.copyFromUtf8("" + from),
                from + count == GROUPS ? null : ByteString.copyFromUtf8("" + (from + count)), 10);
    }

    private CompletableFuture<Void> chain(HostCluster cluster, AtomicBoolean ending) {
        return CompletableFuture.runAsync(() -> {
            try {
                for (int number = 1; !ending.get(); number++) {
                    write(cluster, number);
                }
            } catch (Exception failure) {
                throw new AssertionError(failure);
            }
        }, task -> Thread.ofVirtual().start(task));
    }

    private void write(HostCluster cluster, int number) throws Exception {
        for (int group = 0; group < GROUPS; group++) {
            cluster.put(group, group + "-key", "" + number, suffix.incrementAndGet());
            synchronized (written) {
                written[group] = number;
            }
        }
    }

    /** Takes one snapshot, compares it with the chain of writes and gives its views back. */
    /** The node that the test stops while scans go on, or -1. */
    private volatile int stopped = -1;

    private void check(HostCluster cluster, SnapshotPeers node, int from, int count) throws Exception {
        int[] before;
        synchronized (written) {
            before = written.clone();
        }
        var parts = node.acquire(WholeScan.of(interval(from, count)), SnapshotRouter.LONGEST).get(20, TimeUnit.SECONDS);
        assertEquals(cluster.groups.subList(from, from + count).stream().map(group -> group.getGroupId().getUuid())
                .toList(), parts.stream().map(SnapshotRouter.Part::group).toList(), "in the order of the map");
        var read = new ArrayList<Integer>();
        for (int i = 0; i < count; i++) {
            var part = parts.get(i);
            int host = 0;
            while (!cluster.id(host).toString().equals(part.node())) {
                host++;
            }
            try {
                var voter = cluster.node(host, from + i);
                var view = voter.pages().resolve(part.token()).view();
                read.add(value(voter, view.scanId()));
                // Other scans of the round read the same snapshot and are not disturbed.
                voter.scans().release(view.scanId());
            } catch (Exception failed) {
                if (host != stopped) {
                    throw failed;
                }
                // It had given its part. A client would find nobody there, and ask for a new snapshot.
                throw new ExecutionException(new SnapshotRouter.SnapshotUnavailable("The node was stopped: " + failed));
            }
        }
        for (int i = 0; i < count; i++) {
            assertTrue(read.get(i) >= before[from + i], "a snapshot has every write before its scan: " + read);
            assertTrue(i == 0 || read.get(i - 1) >= read.get(i), "a snapshot is of one moment: " + read);
        }
    }

    private static int value(RatisPointNode voter, ByteString attempt) throws Exception {
        try (var borrow = voter.scans().borrow(attempt)) {
            var iterator = borrow.values();
            iterator.seekToFirst();
            return iterator.isValid() ? Integer.parseInt(new String(iterator.value(), StandardCharsets.UTF_8)) : 0;
        }
    }

    /** No coordinator has work left and no group holds or pins anything. */
    private static void quiet(HostCluster cluster, List<SnapshotPeers> peers) throws Exception {
        for (var node : peers) {
            cluster.await(() -> node.ask(SnapshotCoordinator::idle), "no coordinator has work");
        }
        for (int host = 0; host < 3; host++) {
            for (int group = 0; cluster.hosts[host] != null && group < GROUPS; group++) {
                var voter = cluster.node(host, group);
                cluster.await(() -> !voter.scans().hold().holds() && voter.liveSnapshots() == 0,
                        "voter " + host + " of group " + group + " keeps nothing");
            }
        }
        assertEquals(List.of(), cluster.processStops);
    }
}
