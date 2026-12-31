package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Groups with collections, and a voter that meets a committed command against their definitions (ADR 0016, acceptance
 * tests 2 and 3). The check of a voter is made to fail by a hook inside its apply.
 */
@Timeout(240)
class CollectionsIT {
    private static final int A = 0;
    private static final int B = 1;
    private static final int SPARE = HostCluster.SPARE;
    private static final String NEXT = "next";

    @TempDir
    Path directory;

    private HostCluster cluster;
    private final CollectionDefinition orders = new CollectionDefinition(1, DefinitionsTest.identity(1), "orders",
            Strategy.ORDERED, List.of(text("m")), List.of(A, B));
    private final CollectionDefinition users = CollectionDefinition.hashed(2, DefinitionsTest.identity(2), "users", 2);
    /** By stored key. */
    private final TreeMap<ByteString, ByteString> written = new TreeMap<>(ScanQuery.ORDER);
    private int suffix;

    private static ByteString text(String text) {
        return ByteString.copyFromUtf8(text);
    }

    @BeforeEach
    void start() throws Exception {
        cluster = HostCluster.forCollections(directory, 2, properties -> {
            HostCluster.installing(properties);
            properties.setLong(RatisPointNode.REBUILD_DEADLINE_KEY, 15_000);
        });
        cluster.startAll();
        for (int group : new int[] {A, B}) {
            cluster.commit(group, new PointCommand.Define(orders));
            cluster.commit(group, new PointCommand.Define(users));
        }
        fill(20);
    }

    @AfterEach
    void stop() throws Exception {
        SoftwareVersion.pretended = null;
        try {
            assertEquals(List.of(), cluster.processStops);
        } finally {
            cluster.close();
        }
    }

    private void put(ByteString stored) throws Exception {
        var value = text("value-" + ++suffix + "-" + "v".repeat(400));
        cluster.commit(CollectionDefinition.group(stored), new PointCommand.Put(stored, value, cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW));
        written.put(stored, value);
    }

    /** In both collections and in both groups. */
    private void fill(int count) throws Exception {
        for (int i = 0; i < count; i++) {
            put(orders.stored(text("a-" + i % 5)));
            put(orders.stored(text("z-" + i % 5)));
            put(users.stored(text("user-" + i % 9), text("s")));
        }
    }

    /** Every acknowledged write, read through a voter that leads. */
    private void requireAll(int group, int host) throws Exception {
        for (var row : written.entrySet()) {
            if (CollectionDefinition.group(row.getKey()) == group) {
                assertEquals(new PointResult.Found(row.getValue()), cluster.node(host, group).submit(
                        new PointCommand.Get(row.getKey())).get(20, TimeUnit.SECONDS));
            }
        }
    }

    private void requireAll() throws Exception {
        for (int group : new int[] {A, B}) {
            requireAll(group, cluster.awaitLeader(group, -1));
        }
    }

    /** Until no voter but this one still has the log after {@code own}, so that this one needs an image. */
    private void purgeAfter(long own, int away) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (true) {
            boolean purged = true;
            for (int host = 0; host < 3; host++) {
                if (host != away) {
                    checkpoint(host);
                    purged &= cluster.node(host, A).logStartIndex() > own + 1;
                }
            }
            if (purged) {
                return;
            }
            assertTrue(System.nanoTime() < until, "the others purge what the voter needs");
            fill(10);
        }
    }

    private void checkpoint(int host) throws Exception {
        cluster.node(host, A).takeCheckpoint(30).orElseThrow();
    }

    /** The next write to group A does not fit the definitions of this voter. Returns when it is down. */
    private void stopBy(int host) throws Exception {
        cluster.onApply(host, A, (term, index, command) -> {
            if (command instanceof PointCommand.Put) {
                throw new Definitions.Mismatch("A test says so.");
            }
        });
        put(orders.stored(text("b-" + suffix)));
        awaitDown(host);
    }

    private void awaitDown(int host) throws Exception {
        cluster.await(() -> cluster.status(host, A).state() == RatisPointHost.State.STOPPED, "the voter is down");
        assertNull(cluster.node(host, A));
    }

    private void restart(int host, String version) throws Exception {
        cluster.hosts[host].close();
        SoftwareVersion.pretended = version;
        cluster.recover(host);
    }

    /** Names, sizes and times of all files of the voter but its lock files. */
    private TreeMap<String, String> files(int host) throws IOException {
        var found = new TreeMap<String, String>();
        try (var files = Files.walk(cluster.rangeRoot(host, A))) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                found.put(file.toString(), Files.size(file) + " " + Files.getLastModifiedTime(file));
            }
        }
        return found;
    }

    private Path mark(int host) {
        return cluster.rangeRoot(host, A).resolve(MismatchMark.FILE);
    }

    /** The next start rebuilds the image from another voter (ADR 0011). */
    private void loseImage(int host) throws IOException {
        Path pointer = cluster.voterRoot(host, A).resolve(BaseRebuild.ROOT).resolve(CheckpointPublisher.POINTER);
        byte[] bytes = Files.readAllBytes(pointer);
        bytes[bytes.length / 2] ^= 1;
        Files.write(pointer, bytes);
    }

    /** M3-13a: the definitions are a part of the state, also in the image that another voter gives. */
    @Test
    void collectionsSurviveRestartInstallRebuildAndReplacement() throws Exception {
        requireAll();
        int away = (cluster.awaitLeader(A, -1) + 1) % 3;
        long own = cluster.node(away, A).logProgress().flushed();
        cluster.hosts[away].close();
        var late = DefinitionsTest.ordered(3, 3);
        cluster.commit(A, new PointCommand.Define(new CollectionDefinition(3, late.identity(), "late", Strategy.ORDERED,
                List.of(), List.of(A))));
        purgeAfter(own, away);
        cluster.recover(away);
        cluster.awaitQuiet();
        assertEquals(3, cluster.node(away, A).machine().definitions().all().size());

        // Its image is damaged, so it gets one from another voter.
        checkpoint(away);
        cluster.hosts[away].close();
        loseImage(away);
        cluster.recover(away);
        cluster.awaitQuiet();
        assertEquals(3, cluster.node(away, A).machine().definitions().all().size());
        cluster.lead(A, away);
        requireAll(A, away);

        cluster.openSpare();
        int gone = (away + 1) % 3;
        cluster.hosts[SPARE].replace(cluster.voter(SPARE, A), cluster.groupId(A).getUuid(), cluster.id(gone).toString(),
                Duration.ofSeconds(60));
        fill(3);
        requireAll();
        cluster.await(() -> cluster.node(SPARE, A) != null
                && cluster.node(SPARE, A).machine().definitions().all().size() == 3, "the new voter has the definitions");
    }

    /** What the leader applies next is what is proposed next. Ratis adds entries of its own, so the log may grow. */
    @Test
    void aRequestThatDoesNotFitIsNotProposed() throws Exception {
        int leader = cluster.awaitLeader(A, -1);
        var applied = new java.util.concurrent.CopyOnWriteArrayList<PointCommand>();
        cluster.onApply(leader, A, (term, index, command) -> {
            // Null is an entry of Ratis.
            if (command != null) {
                applied.add(command);
            }
        });
        for (var wrong : List.of(DefinitionsTest.ordered(9, 9).stored(text("a")), orders.stored(text("z")),
                ByteString.copyFrom(new byte[] {0, 0, 0, 0, 0, 1, 'z'}))) {
            var refused = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> cluster.node(leader, A).submit(new PointCommand.Get(wrong)).get(5, TimeUnit.SECONDS));
            assertTrue(refused.getCause() instanceof Ownership.NotOwned, refused.toString());
        }
        var last = new PointCommand.Delete(orders.stored(text("a-1")), cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, ++suffix), PointFaultCluster.NOW);
        assertEquals(PointResult.Ack.OK, cluster.node(leader, A).submit(last).get(5, TimeUnit.SECONDS));
        assertEquals(List.of(last), applied);
    }

    @Test
    void onlyTheVoterStopsAndItStaysDownWithTheSameVersion() throws Exception {
        int leader = cluster.awaitLeader(A, -1);
        int down = (leader + 1) % 3;
        int other = (leader + 2) % 3;
        checkpoint(down);
        stopBy(down);
        assertTrue(cluster.status(down, A).failure().getMessage().contains("A test says so."));
        assertNotNull(cluster.node(down, B), "the other voter of the node goes on");
        assertEquals(RatisPointHost.State.SERVING, cluster.status(down, B).state());
        assertNotNull(MismatchMark.read(cluster.rangeRoot(down, A)));

        // What was wrong is gone, but the same version does not find out.
        cluster.onApply(down, A, null);
        var before = files(down);
        fill(40);
        checkpoint(leader);
        checkpoint(other);
        requireAll();
        assertEquals(before, files(down), "it takes no entry and no image");
        restart(down, null);
        assertEquals(RatisPointHost.State.STOPPED, cluster.status(down, A).state());
        assertEquals(RatisPointHost.State.SERVING, cluster.status(down, B).state());
        fill(5);
        assertEquals(before, files(down));

        // It gives no vote and confirms nothing: with one more voter away nobody leads the group.
        cluster.isolate(other, A);
        cluster.await(() -> {
            var alone = cluster.node(leader, A);
            return alone != null && !alone.leads();
        }, "nobody leads");
        assertThrows(Exception.class, () -> cluster.node(leader, A).submit(new PointCommand.Get(orders.stored(text("a-1"))))
                .get(3, TimeUnit.SECONDS));
        cluster.heal(other, A);
        requireAll();

        // With a damaged image it would rebuild one from a peer.
        cluster.hosts[down].close();
        loseImage(down);
        before = files(down);
        cluster.recover(down);
        assertEquals(RatisPointHost.State.STOPPED, cluster.status(down, A).state());
        fill(2);
        assertEquals(before, files(down));
    }

    /** Puts a row into the store of a running voter that no definition covers, as wrong software would. */
    private void corrupt(int host) throws Exception {
        var machine = cluster.node(host, A).machine();
        var store = field(machine, "store");
        ((org.rocksdb.RocksDB) field(store, "db")).put((org.rocksdb.ColumnFamilyHandle) field(store, "values"),
                new byte[] {0, 0, 0, 0, 0, 9, 'x'}, new byte[] {1});
    }

    static void set(Object of, String name, Object value) throws Exception {
        var field = of.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(of, value);
    }

    static Object field(Object of, String name) throws Exception {
        var field = of.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(of);
    }

    /** The mistake of another voter does not come along with its image, in an install as little as in a rebuild. */
    @Test
    void anImageThatDoesNotFitIsNotTaken() throws Exception {
        int leader = cluster.awaitLeader(A, -1);
        int away = (leader + 1) % 3;
        checkpoint(away);
        long own = cluster.node(away, A).logProgress().flushed();
        cluster.hosts[away].close();
        for (int host = 0; host < 3; host++) {
            if (host != away) {
                corrupt(host);
            }
        }
        purgeAfter(own, away);
        cluster.recover(away);
        cluster.await(() -> {
            var node = cluster.node(away, A);
            var failure = node == null ? null : node.installFailure().orElse(null);
            return failure != null && String.valueOf(failure).contains("the number 9");
        }, "it refuses the image");
        try (var files = Files.list(cluster.voterRoot(away, A).resolve(BaseRebuild.ROOT)
                .resolve(CheckpointPublisher.STAGING))) {
            assertTrue(files.count() <= 1, "refused images do not stay");
        }
        cluster.hosts[away].close();
        loseImage(away);
        var refused = assertThrows(IOException.class, () -> cluster.recover(away));
        assertTrue(refused.getMessage().contains("the number 9"), refused.getMessage());
        assertNull(cluster.node(away, A), "nor does it serve after a rebuild");

        // A store that has such a row does not open.
        cluster.hosts[leader].close();
        var damaged = assertThrows(IOException.class, () -> cluster.recover(leader));
        assertTrue(damaged.getMessage().contains("the number 9"), damaged.getMessage());
        assertNull(cluster.node(leader, A));
        cluster.hosts[leader].recover(cluster.voter(leader, B));
        assertEquals(RatisPointHost.State.SERVING, cluster.status(leader, B).state());
    }

    @Test
    void anotherVersionCatchesUpAndEndsTheMarkWithItsOwnImage() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        stopBy(down);
        cluster.onApply(down, A, null);
        fill(5);

        restart(down, NEXT);
        cluster.awaitQuiet();
        assertTrue(Files.exists(mark(down)), "no image yet");
        restart(down, null);
        assertEquals(RatisPointHost.State.STOPPED, cluster.status(down, A).state(), "back to the old version");

        restart(down, NEXT);
        cluster.awaitQuiet();
        checkpoint(down);
        cluster.await(() -> !Files.exists(mark(down)), "the mark is gone");
        cluster.lead(A, down);
        requireAll(A, down);
        restart(down, null);
        cluster.awaitQuiet();
        assertEquals(RatisPointHost.State.SERVING, cluster.status(down, A).state());
    }

    @Test
    void anotherVersionThatMeetsTheCommandAgainStopsAgain() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        stopBy(down);
        restart(down, NEXT);
        awaitDown(down);
        cluster.await(() -> MismatchMark.read(cluster.rangeRoot(down, A)).version().equals(NEXT), "its own mark");
        restart(down, NEXT);
        assertEquals(RatisPointHost.State.STOPPED, cluster.status(down, A).state());
        fill(5);
        requireAll();
    }

    /**
     * The others have purged what came after the command. The voter still has the command in its own log, so it usually
     * meets it there first. Its new image ends the mark without a checkpoint of its own.
     */
    @Test
    void anotherVersionTakesAnImageThatLiesAfterTheCommand() throws Exception {
        int leader = cluster.awaitLeader(A, -1);
        int down = (leader + 1) % 3;
        stopBy(down);
        purgeAfter(MismatchMark.read(cluster.rangeRoot(down, A)).index(), down);
        cluster.onApply(down, A, null);
        restart(down, NEXT);
        cluster.awaitQuiet();
        cluster.await(() -> !Files.exists(mark(down)), "the mark is gone");
        assertEquals(RatisPointHost.State.SERVING, cluster.status(down, A).state());
        cluster.lead(A, down);
        requireAll(A, down);
    }

    /** A disk without room and a kill before the mark is there: the voter meets the command again and marks it then. */
    @Test
    void withoutTheMarkTheVoterStaysDownAsLongAsTheProcessLives() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        cluster.rangeSteps = (host, step) -> {
            if (step == RangeDirectory.Step.STOPPING) {
                throw new IOException(StorageErrors.ENOSPC);
            }
        };
        restart(down, null);
        cluster.awaitQuiet();
        stopBy(down);
        assertFalse(Files.exists(mark(down)));
        var before = files(down);
        fill(5);
        assertEquals(before, files(down));
        cluster.rangeSteps = (host, step) -> {};
        restart(down, null);
        awaitDown(down);
        assertTrue(Files.exists(mark(down)));
    }

    /** The two voters that follow refuse what the third one leads. Returns the leader. */
    private int bothOthersRefuse(ByteString key) throws Exception {
        int leader = cluster.awaitLeader(A, -1);
        for (int host : new int[] {(leader + 1) % 3, (leader + 2) % 3}) {
            cluster.onApply(host, A, (term, index, command) -> {
                if (command instanceof PointCommand.Put put && put.key().equals(key)) {
                    throw new Definitions.Mismatch("A test says so.");
                }
            });
        }
        // They have it in their logs, so the leader may confirm it before they apply it. After that nobody confirms.
        try {
            var result = cluster.node(leader, A).submit(new PointCommand.Put(key, text("x"), cluster.incarnation,
                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, ++suffix), PointFaultCluster.NOW)).get(6, TimeUnit.SECONDS);
            assertEquals(PointResult.Ack.OK, result);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException unknown) {
            // Then the client does not know it.
        }
        requireNoLeader(leader, key);
        fillGroupB();
        return leader;
    }

    private void requireNoLeader(int leader, ByteString key) throws Exception {
        awaitDown((leader + 1) % 3);
        awaitDown((leader + 2) % 3);
        cluster.await(() -> !cluster.node(leader, A).leads(), "the leader has no majority");
        assertThrows(Exception.class, () -> cluster.node(leader, A).submit(new PointCommand.Get(key)).get(3, TimeUnit.SECONDS));
    }

    /** Acceptance test 3, if the two that stopped were wrong: a corrected version accepts the command. */
    @Test
    void ifTwoVotersWereWrongACorrectedVersionBringsTheGroupBack() throws Exception {
        var key = orders.stored(text("a-wrong"));
        int leader = bothOthersRefuse(key);
        for (int host : new int[] {(leader + 1) % 3, (leader + 2) % 3}) {
            cluster.onApply(host, A, null);
        }
        restart((leader + 1) % 3, NEXT);
        restart((leader + 2) % 3, NEXT);
        written.put(key, text("x"));
        requireAll();
        cluster.lead(A, (leader + 1) % 3);
        requireAll(A, (leader + 1) % 3);
    }

    /**
     * Acceptance test 3, if the leader was wrong: the command is committed, and every correct version refuses it. The
     * group stays unavailable, and nobody confirms anything on top of the mistake.
     */
    @Test
    void ifTheLeaderWasWrongTheGroupStaysDownWithEveryCorrectVersion() throws Exception {
        var key = orders.stored(text("a-wrong"));
        int leader = bothOthersRefuse(key);
        for (String version : List.of(NEXT, "another")) {
            restart((leader + 1) % 3, version);
            restart((leader + 2) % 3, version);
            requireNoLeader(leader, key);
        }
        fillGroupB();
    }

    /** One version after the other refuses the command. The mark is the one of the last, and the first tries once more. */
    @Test
    void theOldVersionTriesOnceMoreAfterTheNewOneStoppedToo() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        stopBy(down);
        for (String version : new String[] {NEXT, null}) {
            restart(down, version);
            awaitDown(down);
            String by = version == null ? SoftwareVersion.BUILT : version;
            cluster.await(() -> MismatchMark.read(cluster.rangeRoot(down, A)).version().equals(by), "a mark of its own");
        }
        fill(3);
        requireAll();
    }

    @Test
    void aDamagedMarkKeepsTheVoterDown() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        stopBy(down);
        cluster.onApply(down, A, null);
        Files.write(mark(down), new byte[] {1, 2, 3});
        restart(down, NEXT);
        assertEquals(RatisPointHost.State.STOPPED, cluster.status(down, A).state());
        assertTrue(cluster.status(down, A).failure().getMessage().contains("damaged"));
        assertEquals(RatisPointHost.State.SERVING, cluster.status(down, B).state());
        fill(3);
        requireAll();
    }

    /** ADR 0007 has no exception, also not here. */
    @Test
    void anIoErrorWhileTheMarkIsWrittenStopsTheProcess() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        cluster.rangeSteps = (host, step) -> {
            if (step == RangeDirectory.Step.STOPPING) {
                throw new IOException("Input/output error");
            }
        };
        restart(down, null);
        cluster.awaitQuiet();
        cluster.onApply(down, A, (term, index, command) -> {
            if (command instanceof PointCommand.Put) {
                throw new Definitions.Mismatch("A test says so.");
            }
        });
        put(orders.stored(text("b")));
        cluster.await(() -> !cluster.processStops.isEmpty(), "the process stops");
        assertTrue(cluster.processStops.stream().allMatch(stop -> stop.startsWith(down + ": ")), cluster.processStops + "");
        assertFalse(Files.exists(mark(down)));
        cluster.processStops.clear();
        cluster.rangeSteps = (host, step) -> {};
    }

    private void fillGroupB() throws Exception {
        for (int i = 0; i < 5; i++) {
            put(orders.stored(text("z-" + i)));
        }
    }

    /** By a voter on another node. The one that was stopped hears of it, and the operator deletes it. */
    @Test
    void anOperatorReplacesTheVoter() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        stopBy(down);
        var refused = assertThrows(Replacement.Refused.class, () -> replace(down, down));
        assertTrue(refused.getMessage().contains("delete this one"), refused.getMessage());
        assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[down].delete(cluster.voter(down, A)));
        cluster.openSpare();
        replace(down, SPARE);
        fill(5);
        requireAll();
        cluster.await(() -> cluster.status(down, A).state() == RatisPointHost.State.ENDED, "it hears that it was replaced");
        assertTrue(Files.exists(mark(down)));
        cluster.onApply(down, A, null);
        cluster.await(() -> {
            try {
                cluster.hosts[down].delete(cluster.voter(down, A));
                return true;
            } catch (StorageErrors.CheckFailed soon) {
                return false;
            }
        }, "it is deleted");
        assertFalse(Files.exists(mark(down)));
    }

    /** On the same node, by the steps of the guide for operators. */
    @Test
    void anOperatorReplacesTheVoterOnItsNode() throws Exception {
        int down = (cluster.awaitLeader(A, -1) + 1) % 3;
        stopBy(down);
        cluster.onApply(down, A, null);
        cluster.hosts[down].close();
        Files.move(cluster.rangeRoot(down, A), directory.resolve("moved-away"));
        cluster.openHost(down);
        cluster.hosts[down].recover(cluster.voter(down, B));
        replace(down, down);
        fill(5);
        requireAll();
        cluster.await(() -> cluster.status(down, A).state() == RatisPointHost.State.SERVING, "the new voter serves");
        assertFalse(Files.exists(mark(down)));
    }

    /** The range goes on with the stopped voter as one of three: the new directory does not end the mark. */
    @Test
    void theRangeGoesOnWithoutWaitingForTheMark() throws Exception {
        int leader = cluster.awaitLeader(A, -1);
        int down = (leader + 1) % 3;
        stopBy(down);
        cluster.onApply(down, A, null);
        cluster.openSpare();
        // The operator replaces a healthy voter by mistake. The step needs both others, so it is refused or waits.
        assertThrows(Exception.class, () -> cluster.hosts[SPARE].replace(cluster.voter(SPARE, A),
                cluster.groupId(A).getUuid(), cluster.id((leader + 2) % 3).toString(), Duration.ofSeconds(5)));
        assertEquals(RatisPointHost.State.STOPPED, cluster.status(down, A).state());
        fill(3);
        requireAll();
    }

    private void replace(int gone, int host) throws Exception {
        cluster.hosts[host].replace(cluster.voter(host, A), cluster.groupId(A).getUuid(), cluster.id(gone).toString(),
                Duration.ofSeconds(60));
    }
}
