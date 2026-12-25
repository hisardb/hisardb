package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The last entry of a group in a running cluster (ADR 0014 decision 2, M2B-03a). No voter begins a successor yet. */
@Timeout(300)
class GroupEndIT {
    /** The group that ends, and one that must not notice. */
    private static final int A = 0;
    private static final int B = 1;

    @TempDir
    Path directory;

    /**
     * Writers go on while the group ends. What was acknowledged is in the state that every voter keeps, and what was
     * answered with the end is not. Then the leader changes and every voter restarts, twice.
     */
    @Test
    void whatWasAcknowledgedLiesBeforeTheEndAndNothingFollows() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 5, 10, written);
            cluster.put(B, "z", "in B", 1);
            int leader = cluster.awaitLeader(A, -1);
            var node = cluster.node(leader, A);
            var step = replacing(node.machine().membership(), cluster.id((leader + 1) % 3).toString());

            // A command for another group of the line changes nothing, and the group goes on.
            var stale = new Succession(step.rangeId(), new UUID(3, 3), step.successor(), 2, step.voters(),
                    step.preferredLeader());
            assertEquals(PointResult.NotEnded.OTHER_GROUP, submit(node, new PointCommand.Succeed(stale)));
            cluster.put(A, "after-the-refusal", "v", 90);
            written.put("after-the-refusal", "v");

            var view = node.openScan(new ScanQuery(null, ByteString.copyFromUtf8("m"), 10)).get(20, TimeUnit.SECONDS);
            var acknowledged = new ConcurrentSkipListMap<>(written);
            var tooLate = new ConcurrentSkipListSet<String>();
            var sequence = new AtomicInteger(1_000);
            var writers = new ArrayList<CompletableFuture<Void>>();
            for (int w = 0; w < 8; w++) {
                writers.add(CompletableFuture.runAsync(() -> write(cluster, node, sequence, acknowledged, tooLate)));
            }
            cluster.await(() -> acknowledged.size() > 200, "the writers run");
            assertEquals(PointResult.Ack.OK, submit(node, new PointCommand.Succeed(step)));
            for (var writer : writers) {
                writer.get(60, TimeUnit.SECONDS);
            }
            assertTrue(acknowledged.size() > 200 && !tooLate.isEmpty(), "both kinds of answers were seen");
            long end = node.machine().storedIndex();

            // Every request, also on a voter that does not lead, and a repeated one that was acknowledged before.
            var repeated = put(cluster, "after-the-refusal", "v", 90);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                var voter = cluster.node(host, A);
                cluster.await(() -> voter.machine().storedIndex() == end && !goesOn(voter), "the voter ends");
                for (var command : List.of(repeated, put(cluster, "new", "v", 91),
                        new PointCommand.Get(ByteString.copyFromUtf8("key-1")), new PointCommand.Succeed(step))) {
                    ended(step, voter.submit(command));
                }
                ended(step, voter.openScan(new ScanQuery(null, ByteString.copyFromUtf8("m"), 10)));
                assertThrows(RatisPointNode.GroupEnded.class, () -> voter.askRound(ROUND));
                ended(step, voter.pinRound(ATTEMPT, ROUND));
            }
            assertInstanceOf(RatisPointNode.ScanRestartRequired.class, assertThrows(ExecutionException.class,
                    () -> node.confirmScan(view).get(20, TimeUnit.SECONDS)).getCause());
            assertEquals(0, node.liveSnapshots(), "no view of the group stays open");

            // Entries of Ratis itself follow: a new leader writes its configuration.
            cluster.isolate(leader, A);
            int second = awaitRatisLeader(cluster, leader);
            cluster.await(() -> cluster.node(second, A).logProgress().applied() > end, "Ratis writes on");
            cluster.heal(leader, A);
            awaitEven(cluster, second);

            requireEnded(cluster, step, end, acknowledged, tooLate, false);
            // Now every voter has an image at the end, and replays only what follows it.
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                for (int i = 0; i < 2; i++) {
                    assertEquals(end, cluster.node(host, A).takeCheckpoint(30).orElseThrow().getIndex());
                }
            }
            requireEnded(cluster, step, end, acknowledged, tooLate, true);
            cluster.put(B, "zz", "in B", 2);
            cluster.requireAll(B, new TreeMap<>(Map.of("z", "in B", "zz", "in B")));
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A voter that was away gets the image at the last entry, and knows from it that the group has ended. */
    @Test
    void aVoterThatWasAwayLearnsTheEndFromTheImage() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 5, 10, written);
            int away = (cluster.awaitLeader(A, -1) + 1) % 3;
            cluster.isolate(away, A);
            int leader = cluster.awaitLeader(A, away);
            var node = cluster.node(leader, A);
            long own = cluster.node(away, A).logProgress().flushed();
            cluster.fill(A, 100, 12, 3_500, written);
            var step = replacing(node.machine().membership(), cluster.id(away).toString());
            assertEquals(PointResult.Ack.OK, submit(node, new PointCommand.Succeed(step)));
            long end = node.machine().storedIndex();
            assertEquals(end, node.takeCheckpoint(30).orElseThrow().getIndex());
            cluster.await(() -> node.logStartIndex() > own + 1, "the leader purges what the voter needs");
            assertTrue(cluster.node(away, A).machine().storedIndex() < end);
            cluster.heal(away, A);
            cluster.await(() -> {
                var voter = cluster.node(away, A);
                return voter != null && voter.machine().storedIndex() == end && !goesOn(voter);
            }, "the voter has the state at the end");
            assertEquals(end, cluster.node(away, A).publishedBase().orElseThrow().getIndex(), "it was installed");
            cluster.isolate(leader, A);
            int second = awaitRatisLeader(cluster, leader);
            cluster.await(() -> cluster.node(second, A).logProgress().applied() > end, "Ratis writes on");
            cluster.heal(leader, A);
            awaitEven(cluster, second);
            requireEnded(cluster, step, end, written, Set.of(), false);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static final ByteString ATTEMPT = ByteString.copyFrom(new byte[PointCommand.IDENTITY_BYTES]);
    private static final RoundOrder ROUND = new RoundOrder(1, "test", "test", 0);

    /** Closes every voter, compares what it left, and starts all again. */
    private static void requireEnded(HostCluster cluster, Succession step, long end, Map<String, String> acknowledged,
            Set<String> tooLate, boolean images) throws Exception {
        for (var host : cluster.hosts) {
            host.close();
        }
        Object first = null;
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            var store = VoterState.newestGeneration(cluster.voterRoot(host, A));
            var position = new long[1];
            var stored = new TreeMap<String, String>();
            PointStoreInspection.readStore(store, (db, families) -> {
                position[0] = PointStoreInspection.readMarker(db, families.getFirst())
                        .getLong(Integer.BYTES + PointCommand.IDENTITY_BYTES + Long.BYTES);
                assertEquals(step, Succession.decode(ByteString.copyFrom(
                        db.get(families.getFirst(), "succession".getBytes(java.nio.charset.StandardCharsets.US_ASCII)))));
                try (var values = db.newIterator(families.get(1))) {
                    for (values.seekToFirst(); values.isValid(); values.next()) {
                        stored.put(new String(values.key()), new String(values.value()));
                    }
                }
            });
            assertEquals(end, position[0], "the store of host " + host + " stays at the last entry");
            var missing = new TreeSet<>(acknowledged.keySet());
            missing.removeAll(stored.keySet());
            assertEquals(Set.of(), missing, "acknowledged and lost on host " + host);
            assertTrue(Collections.disjoint(stored.keySet(), tooLate), "applied after the end on host " + host);
            var dump = VoterState.dump(store);
            if (first == null) {
                first = dump;
            }
            assertEquals(first, dump, "host " + host);
        }
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            cluster.recover(host);
        }
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            var voter = cluster.node(host, A);
            cluster.await(() -> !goesOn(voter) && voter.logProgress().applied() > end, "the voter replays the end");
            assertEquals(end, voter.machine().storedIndex());
            if (images) {
                assertEquals(end, voter.restoredFrom().orElseThrow().getIndex());
            }
            ended(step, voter.submit(new PointCommand.Get(ByteString.copyFromUtf8("key-1"))));
        }
    }

    private static void write(HostCluster cluster, RatisPointNode node, AtomicInteger sequence,
            Map<String, String> acknowledged, Set<String> tooLate) {
        while (true) {
            int number = sequence.incrementAndGet();
            String key = "a-" + number;
            try {
                assertEquals(PointResult.Ack.OK, submit(node, put(cluster, key, "v", number)));
                acknowledged.put(key, "v");
            } catch (ExecutionException refused) {
                assertInstanceOf(RatisPointNode.GroupEnded.class, refused.getCause());
                tooLate.add(key);
                return;
            } catch (Exception unexpected) {
                throw new AssertionError(unexpected);
            }
        }
    }

    private static boolean goesOn(RatisPointNode node) {
        try {
            node.machine().requireNotEnded();
            return true;
        } catch (RatisPointNode.GroupEnded ended) {
            return false;
        }
    }

    /** {@link HostCluster#awaitLeader} proposes a command, which a group that has ended refuses. */
    private static int awaitRatisLeader(HostCluster cluster, int excluded) throws Exception {
        var found = new int[] {-1};
        cluster.await(() -> {
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                if (host != excluded && cluster.node(host, A).isLeader()) {
                    found[0] = host;
                }
            }
            return found[0] >= 0;
        }, "another voter leads");
        return found[0];
    }

    private static void awaitEven(HostCluster cluster, int leader) throws Exception {
        long last = cluster.settled(cluster.node(leader, A));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            var voter = cluster.node(host, A);
            cluster.await(() -> voter.logProgress().applied() >= last - 1, "all voters have the log");
        }
    }

    /** The step that puts a new node in the place of {@code gone}. */
    private static Succession replacing(Membership group, String gone) {
        var voters = new ArrayList<Succession.Voter>();
        group.voters().forEach((node, id) -> {
            if (!node.equals(gone)) {
                voters.add(new Succession.Voter(node, id, SuccessionTest.address(node.substring(node.length() - 1))));
            }
        });
        voters.add(new Succession.Voter("a-new-node", VoterId.draw(), "127.0.0.1:9"));
        return new Succession(group.rangeId(), group.groupId(), UUID.randomUUID(), group.number() + 1, voters,
                voters.getFirst().node());
    }

    private static void ended(Succession step, CompletableFuture<?> request) {
        var refusal = assertThrows(ExecutionException.class, () -> request.get(20, TimeUnit.SECONDS)).getCause();
        assertEquals(step, assertInstanceOf(RatisPointNode.GroupEnded.class, refusal).succession());
        assertFalse(StorageErrors.isIoError(refusal), "it says nothing about the storage");
    }

    private static PointResult submit(RatisPointNode node, PointCommand command) throws Exception {
        return node.submit(command).get(20, TimeUnit.SECONDS);
    }

    private static PointCommand.Put put(HostCluster cluster, String key, String value, int suffix) {
        return new PointCommand.Put(ByteString.copyFromUtf8(key), ByteString.copyFromUtf8(value), cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW);
    }
}
