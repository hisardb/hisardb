package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The operator's command that replaces a voter (ADR 0014 decision 7, M2B-04b). */
@Timeout(300)
class ReplaceVoterIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;
    private static final Duration LIMIT = Duration.ofSeconds(60);

    @TempDir
    Path directory;

    private HostCluster started(TreeMap<String, String> written) throws Exception {
        var cluster = new HostCluster(directory, 2, HostCluster::installing, "m");
        try {
            cluster.startAll();
            cluster.fill(A, 1, 20, 500, written);
            cluster.awaitQuiet();
            for (int host = 0; host < 3; host++) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            cluster.openSpare();
            return cluster;
        } catch (Throwable failed) {
            cluster.close();
            throw failed;
        }
    }

    private static UUID first(HostCluster cluster) {
        return cluster.groupId(A).getUuid();
    }

    private static Succession replace(HostCluster cluster, int gone, int host, UUID group) throws Exception {
        return cluster.hosts[host].replace(cluster.voter(host, A), group, cluster.id(gone).toString(), LIMIT);
    }

    private static CompletableFuture<Succession> replacing(HostCluster cluster, int gone, int host, UUID group) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return replace(cluster, gone, host, group);
            } catch (Exception failed) {
                throw new java.util.concurrent.CompletionException(failed);
            }
        });
    }

    private static String refused(org.junit.jupiter.api.function.Executable action) {
        return assertThrows(Replacement.Refused.class, action).getMessage();
    }

    private static void loseDisk(HostCluster cluster, int host) throws Exception {
        cluster.hosts[host].close();
        CheckpointStage.deleteTree(cluster.hostRoot(host));
        Files.createDirectories(cluster.hostRoot(host));
        cluster.openHost(host);
    }

    private static List<String> nodes(Succession step) {
        return step.voters().stream().map(Succession.Voter::node).sorted().toList();
    }

    private static List<String> ids(HostCluster cluster, int... hosts) {
        return java.util.Arrays.stream(hosts).mapToObj(host -> cluster.id(host).toString()).sorted().toList();
    }

    /** Changes a byte of the largest table of the voter's image, in the first group, so that no stamp shows it. */
    private static void damage(HostCluster cluster, int host) throws java.io.IOException {
        try (var files = Files.walk(cluster.voterRoot(host, A).resolve("checkpoints"))) {
            var table = files.filter(file -> file.toString().endsWith(".sst"))
                    .max(java.util.Comparator.comparingLong(file -> file.toFile().length())).orElseThrow();
            var modified = Files.getLastModifiedTime(table);
            byte[] bytes = Files.readAllBytes(table);
            bytes[bytes.length / 4] ^= 1;
            Files.write(table, bytes);
            Files.setLastModifiedTime(table, modified);
        }
    }

    /**
     * A voter that stays takes the digests of its tables from the image before and starts at once, so it does not notice
     * that a table is damaged. It reads its base before it lets the older group go, and then gets another one from a peer.
     */
    @Test
    void aDamagedTableIsFoundBeforeTheOldGroupGoes() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            // Values that no compression makes smaller, so that the largest table is the one that holds them.
            var random = new java.util.Random(1);
            for (int i = 1; i <= 200; i++) {
                byte[] noise = new byte[1_500];
                random.nextBytes(noise);
                String value = java.util.Base64.getEncoder().encodeToString(noise);
                cluster.put(A, "a-noise-" + i, value, 1_000 + i);
                written.put("a-noise-" + i, value);
            }
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int damaged = (leader + 1) % 3;
            cluster.node(damaged, A).takeCheckpoint(30).orElseThrow();
            var steps = new java.util.concurrent.ConcurrentLinkedQueue<RatisPointHost.Step>();
            cluster.steps = (host, step) -> {
                if (host == damaged) {
                    if (step == RatisPointHost.Step.ENDED && steps.isEmpty()) {
                        damage(cluster, damaged);
                    }
                    steps.add(step);
                }
            };
            var step = replace(cluster, (leader + 2) % 3, SPARE, first(cluster));
            cluster.await(() -> steps.contains(RatisPointHost.Step.FORGOTTEN), "the first group is deleted");
            var order = List.copyOf(steps);
            System.out.println("M2B-06 steps with a damaged table: " + order);
            assertEquals(List.of(RatisPointHost.Step.ENDED, RatisPointHost.Step.FILLED, RatisPointHost.Step.LEFT,
                    RatisPointHost.Step.MOVED), order.subList(0, 4), "nothing was noticed before it served");
            assertTrue(order.contains(RatisPointHost.Step.RECOVERED), "it restarted: " + order);
            cluster.fill(A, 2_000, 5, 100, written);
            cluster.requireAll(A, written);
            // Its new base is whole.
            var voter = cluster.voter(damaged, A);
            try (var images = Files.list(cluster.rangeRoot(damaged, A).resolve(RangeDirectory.GROUP_PREFIX + 2)
                    .resolve("checkpoints").resolve("images"))) {
                for (Path image : images.toList()) {
                    CheckpointStage.verify(image, LocalCheckpoints.identity(step.group(), voter.incarnation(),
                            voter.ownership()), LocalCheckpoints.MAX_BYTES);
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The leader itself goes, while a writer runs. Then the node that was left takes the place of another one. */
    @Test
    void oneCommandReplacesAVoterAndSaysSoAgain() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int gone = cluster.awaitLeader(A, -1);
            var stop = new AtomicBoolean();
            var next = new AtomicInteger(100);
            var writer = CompletableFuture.runAsync(() -> {
                while (!stop.get()) {
                    try {
                        cluster.fill(A, next.getAndIncrement(), 1, 500, written);
                    } catch (Exception failed) {
                        throw new AssertionError(failed);
                    }
                }
            });
            var step = replace(cluster, gone, SPARE, first(cluster));
            assertEquals(ids(cluster, (gone + 1) % 3, (gone + 2) % 3, SPARE), nodes(step));
            assertEquals(2, step.number());
            assertEquals(RatisPointHost.State.SERVING, cluster.status(SPARE, A).state());
            // The answer was lost, or the operator is not sure.
            assertEquals(step, replace(cluster, gone, SPARE, first(cluster)));
            assertTrue(refused(() -> replace(cluster, (gone + 1) % 3, SPARE, first(cluster))).contains("is in the group "
                    + step.successor()));
            assertTrue(refused(() -> replace(cluster, (gone + 1) % 3, SPARE, step.successor())).contains("cannot be replaced"));

            cluster.await(() -> cluster.status(gone, A).state() == RatisPointHost.State.ENDED, "the replaced voter ended");
            int left = (gone + 1) % 3;
            // It asks at once and not at the next of its rare turns, because the range has two voters until it serves.
            cluster.hosts[gone].roundsForEnded = Integer.MAX_VALUE;
            var back = replace(cluster, left, gone, step.successor());
            assertEquals(3, back.number());
            assertEquals(ids(cluster, gone, (gone + 2) % 3, SPARE), nodes(back));
            stop.set(true);
            writer.get(60, TimeUnit.SECONDS);
            // Two groups ago. Nobody says that this was done.
            assertTrue(refused(() -> replace(cluster, left, SPARE, step.ended())).contains("is in the group "
                    + back.successor()));
            cluster.requireAll(A, written);
            assertTrue(cluster.hosts[SPARE].limits().replacements().idle());
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A voter that stays has to be waited for. The copy does not get old meanwhile. */
    @Test
    void theCopyIsBroughtUpToDateWhileTheCommandWaits() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int gone = cluster.awaitLeader(A, -1);
            int away = (gone + 1) % 3;
            cluster.isolate(away, A);
            cluster.hosts[SPARE].copyIsOld = Duration.ofSeconds(1);
            var command = replacing(cluster, gone, SPARE, first(cluster));
            cluster.await(() -> {
                try {
                    return cluster.hosts[SPARE].copyOf(cluster.groupId(A)).copied() != null;
                } catch (IllegalArgumentException soon) {
                    return false;
                }
            }, "the first copy");
            long serial = cluster.hosts[SPARE].copyOf(cluster.groupId(A)).copied().serial();
            cluster.fill(A, 100, 40, 500, written);
            cluster.await(() -> cluster.hosts[SPARE].copyOf(cluster.groupId(A)).copied().serial() > serial + 1,
                    "newer copies");
            assertFalse(command.isDone());
            cluster.heal(away, A);
            assertEquals(2, command.get(120, TimeUnit.SECONDS).number());
            cluster.requireAll(A, written);
        }
    }

    /** The process of the command stops at a durable step. Its next one starts what it has, and the operator asks again. */
    @ParameterizedTest
    @EnumSource(value = RangeDirectory.Step.class, names = {"PREPARED", "COPIED", "FILLED", "APPEARED", "RAISED"})
    void theSameCommandGoesOnAfterAStop(RangeDirectory.Step at) throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int gone = cluster.awaitLeader(A, -1);
            var closing = new CompletableFuture<Void>();
            var once = new AtomicBoolean();
            cluster.hosts[SPARE].onFounding(step -> {
                if (step == at && once.compareAndSet(false, true)) {
                    CompletableFuture.runAsync(() -> {
                        try {
                            cluster.hosts[SPARE].close();
                            closing.complete(null);
                        } catch (Throwable failed) {
                            closing.completeExceptionally(failed);
                        }
                    });
                    try {
                        // The close has begun, and waits for this step.
                        Thread.sleep(200);
                    } catch (InterruptedException interrupted) {
                        throw new IOException(interrupted);
                    }
                }
            });
            var first = replacing(cluster, gone, SPARE, first(cluster));
            var failure = assertThrows(ExecutionException.class, () -> first.get(120, TimeUnit.SECONDS)).getCause();
            assertTrue(failure instanceof Replacement.Unfinished || failure instanceof StorageErrors.Inactive
                    || failure instanceof StorageErrors.CheckFailed, String.valueOf(failure));
            closing.get(60, TimeUnit.SECONDS);
            cluster.recover(SPARE);
            var step = replace(cluster, gone, SPARE, first(cluster));
            assertEquals(ids(cluster, (gone + 1) % 3, (gone + 2) % 3, SPARE), nodes(step));
            assertEquals(2, step.number(), "one step");
            cluster.fill(A, 100, 5, 500, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A dead voter that stays keeps the command waiting. It may be replaced itself instead, then the first command ends. */
    @Test
    void twoOperatorsWhoAskForDifferentReplacements() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int leader = cluster.awaitLeader(A, -1);
            int one = (leader + 1) % 3;
            int two = (leader + 2) % 3;
            cluster.hosts[two].close();
            cluster.hosts[two] = null;
            var waits = assertThrows(Replacement.Unfinished.class, () -> cluster.hosts[SPARE].replace(
                    cluster.voter(SPARE, A), first(cluster), cluster.id(one).toString(), Duration.ofSeconds(15)));
            assertTrue(waits.getMessage().contains("could end it"), waits.getMessage());
            assertEquals(1, cluster.node(leader, A).machine().membership().number());
            assertNotNull(cluster.hosts[SPARE].copyOf(cluster.groupId(A)).copied());

            var first = replacing(cluster, one, SPARE, first(cluster));
            // The other operator gives the dead node a new disk.
            CheckpointStage.deleteTree(cluster.hostRoot(two));
            Files.createDirectories(cluster.hostRoot(two));
            cluster.openHost(two);
            var second = replace(cluster, two, two, first(cluster));
            assertEquals(ids(cluster, 0, 1, 2), nodes(second));
            var failure = assertThrows(ExecutionException.class, () -> first.get(120, TimeUnit.SECONDS)).getCause();
            assertInstanceOf(Replacement.Refused.class, failure);
            // By the leader, which finds another voter on the node with the new disk, or because the group has ended.
            assertTrue(failure.getMessage().contains(second.successor().toString())
                    || failure.getMessage().contains("another voter than the one on " + cluster.id(two)), failure.getMessage());
            assertTrue(refused(() -> replace(cluster, one, SPARE, first(cluster))).contains(second.successor().toString()));
            assertEquals(RatisPointHost.State.PREPARED, cluster.status(SPARE, A).state());

            // It may still get in, by the group that is there now.
            var third = replace(cluster, one, SPARE, second.successor());
            assertEquals(ids(cluster, leader, two, SPARE), nodes(third));
            cluster.fill(A, 100, 5, 500, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The only node that answers was away when the range went on. The operator is right, and it does not know. */
    @Test
    void oneNodeThatIsBehindRefusesNoCommand() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int behind = (cluster.awaitLeader(A, -1) + 1) % 3;
            int stays = (behind + 1) % 3;
            close(cluster, behind);
            var second = replace(cluster, behind, SPARE, first(cluster));
            for (int host : new int[] {stays, (behind + 2) % 3, SPARE}) {
                close(cluster, host);
            }
            cluster.recover(behind);
            cluster.openSpare(SPARE + 1);
            var waits = assertThrows(Replacement.Unfinished.class, () -> cluster.hosts[SPARE + 1].replace(
                    cluster.voter(SPARE + 1, A), second.successor(), cluster.id(stays).toString(), Duration.ofSeconds(8)));
            assertTrue(waits.getMessage().contains("may be in a later group"), waits.getMessage());

            for (int host : new int[] {stays, (behind + 2) % 3, SPARE}) {
                cluster.recover(host);
            }
            var third = replace(cluster, stays, SPARE + 1, second.successor());
            assertEquals(3, third.number());
            cluster.requireAll(A, written);

            // Two of the three voters are outside the map, and this node has never heard of them.
            cluster.openSpare(SPARE + 2);
            assertTrue(refused(() -> replace(cluster, SPARE, SPARE + 2, UUID.randomUUID())).contains("is in the group "
                    + third.successor()));
            // This node has one of the two voters that are left.
            close(cluster, SPARE + 1);
            assertTrue(refused(() -> replace(cluster, SPARE + 1, SPARE, UUID.randomUUID())).contains("is in the group "
                    + third.successor()));
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static void close(HostCluster cluster, int host) throws Exception {
        cluster.hosts[host].close();
        cluster.hosts[host] = null;
    }

    /** One voter after the other, so that few ranges have only two voters, and no more than the node was opened for. */
    @Test
    void aNodeTakesOneVoterAfterTheOtherWhileItHasPlace() throws Exception {
        var places = new AtomicInteger(1);
        try (var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            if (properties.getInt(RatisPointHost.VOTERS_KEY, 0) == 2 && places.get() == 1) {
                // Only the spare node is given this number.
                properties.setInt(RatisPointHost.VOTERS_KEY, 1);
            }
        }, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.awaitQuiet();
            cluster.openSpare();
            var second = cluster.groupId(1).getUuid();
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int stays = (leader + 2) % 3;
            cluster.isolate(stays, A);
            var first = replacing(cluster, gone, SPARE, first(cluster));
            cluster.await(() -> !cluster.hosts[SPARE].limits().replacements().idle(), "the first command runs");
            var waits = assertThrows(Replacement.Unfinished.class, () -> cluster.hosts[SPARE].replace(
                    cluster.voter(SPARE, 1), second, cluster.id(gone).toString(), Duration.ofSeconds(4)));
            assertTrue(waits.getMessage().contains("Another voter of this node"), waits.getMessage());
            cluster.heal(stays, A);
            first.get(120, TimeUnit.SECONDS);
            assertTrue(refused(() -> cluster.hosts[SPARE].replace(cluster.voter(SPARE, 1), second,
                    cluster.id(gone).toString(), LIMIT)).contains("opened for 1 voters"));

            cluster.hosts[SPARE].close();
            places.set(2);
            cluster.recover(SPARE);
            assertEquals(2, cluster.hosts[SPARE].replace(cluster.voter(SPARE, 1), second, cluster.id(gone).toString(),
                    LIMIT).number());
            // The voters of the node that was replaced twice have ended and take no place. It gets one of them back.
            cluster.await(() -> cluster.status(gone, A).state() == RatisPointHost.State.ENDED, "the replaced voter ended");
            cluster.fill(A, 100, 5, 500, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The new node's disk is too small for a voter, or has not enough room for the state. The range goes on as before. */
    @Test
    void aNodeWithoutRoomTakesNoVoter() throws Exception {
        var full = new java.util.concurrent.atomic.AtomicBoolean(true);
        try (var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            if (properties.getInt(RatisPointHost.VOTERS_KEY, 0) == 2 && full.get()) {
                // Only the spare node is given this number.
                properties.setLong(RatisPointNode.STORAGE_RESERVE_KEY, 1L << 60);
            }
        }, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.awaitQuiet();
            cluster.openSpare();
            var group = first(cluster);
            String gone = cluster.id(cluster.awaitLeader(A, -1)).toString();
            for (boolean prepared : new boolean[] {false, true}) {
                if (prepared) {
                    full.set(false);
                    cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
                    full.set(true);
                }
                String refused = refused(() -> cluster.hosts[SPARE].replace(cluster.voter(SPARE, A), group, gone, LIMIT));
                assertTrue(refused.contains(prepared ? "no room for the state" : "reserve"), refused);
                if (!prepared) {
                    assertThrows(IllegalArgumentException.class, () -> cluster.hosts[SPARE].copyOf(cluster.groupId(A)),
                            "no voter was made");
                }
            }
            full.set(false);
            assertEquals(2, cluster.hosts[SPARE].replace(cluster.voter(SPARE, A), group, gone, LIMIT).number());
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** Otherwise the new voter could need the vote of one that it cannot ask. */
    @Test
    void aNodeThatDoesNotKnowWhoStaysReplacesNobody() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            String stays = cluster.id((leader + 2) % 3).toString();
            var fewer = new java.util.HashMap<>(cluster.places());
            fewer.remove(stays);
            HostCluster.configure(fewer);
            try {
                assertTrue(refused(() -> replace(cluster, gone, SPARE, first(cluster))).contains("where [" + stays + "] are"));
                assertTrue(Files.notExists(cluster.voter(SPARE, A).directory()), "nothing was prepared");
            } finally {
                HostCluster.configure(cluster.places());
            }
            assertEquals(ids(cluster, leader, (leader + 2) % 3, SPARE), nodes(replace(cluster, gone, SPARE, first(cluster))));
        }
    }

    /** After the end there is no way back, so the leader believes no address and no voter that it did not look at. */
    @Test
    void theLeaderEndsNoGroupThatCouldNotGoOn() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int stays = (leader + 2) % 3;
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            var group = first(cluster);
            String node = cluster.id(SPARE).toString();
            String goes = cluster.id(gone).toString();
            String address = cluster.peer(SPARE).getAddress();
            var knows = new Asker(cluster, id);
            var good = new Replacement.Wish(group, goes, node, id, address, group);

            assertTrue(refused(() -> knows.ask(leader, new Replacement.Wish(group, goes, node, id, address,
                    UUID.randomUUID()))).contains("no copy"));
            assertTrue(refused(() -> knows.ask(leader, new Replacement.Wish(group, goes, node, id, "localhost:1234",
                    group))).contains("not the ID of a node"));
            assertTrue(refused(() -> knows.ask(leader, new Replacement.Wish(group, goes, node, id, "nonsense", group)))
                    .contains("address"));
            assertTrue(refused(() -> knows.ask(leader, new Replacement.Wish(group, goes, node, VoterId.draw(), address,
                    group))).contains("another voter"));
            assertTrue(refused(() -> knows.ask(leader, new Replacement.Wish(group, goes, node, id,
                    cluster.peer(stays).getAddress(), group))).contains("address of its node"));
            assertTrue(refused(() -> knows.ask(leader, new Replacement.Wish(group, goes, cluster.id(stays).toString(), id,
                    cluster.peer(stays).getAddress(), group))).contains("SHARED_NODE"));
            assertTrue(refused(() -> knows.ask(leader, new Replacement.Wish(group, "nobody", node, id, address, group)))
                    .length() > 0);
            // These may pass, so they are no refusals.
            assertTrue(open(() -> knows.ask(leader, new Replacement.Wish(group, goes, "a-new-node", id,
                    NodePlaces.address("a-new-node"), group)))
                    .contains("did not answer"));
            assertTrue(open(() -> knows.ask(stays, good)).contains("does not lead"));
            assertTrue(open(() -> knows.ask(leader, new Replacement.Wish(UUID.randomUUID(), goes, node, id, address,
                    group))).contains("another group"));
            assertEquals(java.util.Map.of(cluster.id(stays).toString(), "its configuration does not say where the node nowhere is"),
                    cluster.node(leader, A).notReady(List.of(cluster.id(stays).toString()), "nowhere"));
            assertEquals(java.util.Map.of(), cluster.node(leader, A).notReady(List.of(cluster.id(stays).toString()), node));
            // The voter that stays cannot be reached, and then it answers but is behind.
            cluster.isolate(stays, A);
            assertTrue(open(() -> knows.ask(leader, good)).contains("path is unavailable"));
            cluster.heal(stays, A);
            var release = new java.util.concurrent.CountDownLatch(1);
            cluster.node(stays, A).machine().beforeApply(() -> {
                try {
                    release.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            });
            cluster.lead(A, leader);
            cluster.fill(A, 100, 1, 500, written);
            assertTrue(open(() -> knows.ask(leader, good)).contains("=is behind"));
            release.countDown();
            cluster.fill(A, 101, 1, 500, written);
            for (int host = 0; host < 3; host++) {
                assertEquals(1, cluster.node(host, A).machine().membership().number());
                assertEquals(RatisPointHost.State.SERVING, cluster.status(host, A).state());
            }

            // Two at once: one of them ends the group, and the other one hears of it or gets no answer.
            int now = cluster.awaitLeader(A, -1);
            var others = java.util.stream.IntStream.range(0, 3).filter(host -> host != now).toArray();
            cluster.awaitQuiet();
            var asked = java.util.Arrays.stream(others).mapToObj(host -> CompletableFuture.supplyAsync(() -> {
                try {
                    return knows.ask(now, new Replacement.Wish(group, cluster.id(host).toString(), node, id, address, group));
                } catch (Replacement.Refused refused) {
                    throw new AssertionError(refused);
                } catch (IOException unknown) {
                    return null;
                }
            })).toList();
            var steps = new java.util.HashSet<Succession>();
            for (var answer : asked) {
                var step = answer.get(60, TimeUnit.SECONDS);
                if (step != null) {
                    steps.add(step);
                }
            }
            assertEquals(1, steps.size(), steps.toString());
            var step = steps.iterator().next();
            cluster.await(() -> cluster.status(SPARE, A).state() == RatisPointHost.State.SERVING, "the new voter joins");
            assertEquals(step.successor(), cluster.node(SPARE, A).machine().membership().groupId());
            cluster.fill(A, 200, 5, 500, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static String open(org.junit.jupiter.api.function.Executable action) {
        var failure = assertThrows(IOException.class, action);
        assertFalse(failure instanceof Replacement.Refused, failure.toString());
        return failure.getMessage();
    }

    /** Sends what a node with the prepared voter would send. */
    private record Asker(HostCluster cluster, ByteString id) {
        Succession ask(int host, Replacement.Wish wish) throws IOException {
            return Replacement.end(cluster.peer(host).getAddress(), cluster.voter(SPARE, A).ownership(),
                    cluster.incarnation, wish, Duration.ofSeconds(40)).step();
        }
    }

    /** The node of the lost voter gets the new one. It has nothing in the old group, so nobody there waits for it. */
    @Test
    void theRangeServesSoonAfterALostDisk() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            int lost = (cluster.awaitLeader(A, -1) + 1) % 3;
            loseDisk(cluster, lost);
            var command = replacing(cluster, lost, lost, first(cluster));
            long longest = 0;
            for (int i = 100; !command.isDone() || i < 105; i++) {
                long start = System.nanoTime();
                cluster.fill(A, i, 1, 500, written);
                longest = Math.max(longest, System.nanoTime() - start);
            }
            assertEquals(2, command.get().number());
            long pause = TimeUnit.NANOSECONDS.toMillis(longest);
            System.out.println("M2B-06 longest write during the replacement of a lost voter " + pause + " ms");
            assertTrue(pause < 20_000, "no wait of 30 s for a voter that is gone: " + pause + " ms");
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** Each node lost its disk once, and the leadership moves while the commands run. */
    @Test
    void lostDisksAndLeaderChanges() throws Exception {
        var written = new TreeMap<String, String>();
        try (var cluster = started(written)) {
            var group = first(cluster);
            for (int lost = 0; lost < 3; lost++) {
                loseDisk(cluster, lost);
                var command = replacing(cluster, lost, lost, group);
                for (int i = 0; i < 3 && !command.isDone(); i++) {
                    int host = (lost + 1 + i % 2) % 3;
                    cluster.isolate(host, A);
                    Thread.sleep(700);
                    cluster.heal(host, A);
                    Thread.sleep(700);
                }
                var step = command.get(120, TimeUnit.SECONDS);
                assertEquals(lost + 2, step.number());
                assertEquals(ids(cluster, 0, 1, 2), nodes(step));
                group = step.successor();
                cluster.fill(A, 100 * (lost + 1), 5, 500, written);
            }
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }
}
