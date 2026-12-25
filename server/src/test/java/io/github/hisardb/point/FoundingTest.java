package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The first voters of a range and what each keeps of them (ADR 0014 decisions 3 to 5). */
class FoundingTest {
    private static final List<String> NODES = List.of("a", "b", "c");
    private static final RaftGroup GROUP = RaftGroup.valueOf(RaftGroupId.randomId(), NODES.stream()
            .map(node -> RaftPeer.newBuilder().setId(node).setAddress("127.0.0.1:" + (100 + node.charAt(0))).build())
            .toList());
    private static final ByteString CLUSTER = ByteString.copyFrom(new byte[16]);
    private static final Ownership RANGE = new Ownership(1, ByteString.copyFrom(new byte[32]),
            GROUP.getGroupId().getUuid(), ByteString.EMPTY, null);
    private static final RangeDirectory.Hook NO_HOOK = step -> {};

    @TempDir
    Path directory;

    private Path root(String node) {
        return directory.resolve(node);
    }

    private RangeDirectory found(String node) throws IOException {
        return RangeDirectory.found(root(node), RaftPeerId.valueOf(node), GROUP, CLUSTER, RANGE, NO_HOOK);
    }

    private RangeDirectory open(String node) throws IOException {
        return RangeDirectory.open(root(node), RaftPeerId.valueOf(node), GROUP, CLUSTER, RANGE, NO_HOOK);
    }

    private static List<String> othersOf(String node) {
        return NODES.stream().filter(other -> !other.equals(node)).toList();
    }

    private static String advance(String node, RangeDirectory range, Map<String, RangeDirectory.Held> answers)
            throws IOException {
        var others = new HashMap<>(answers);
        others.remove(node);
        others.values().removeIf(java.util.Objects::isNull);
        return Founding.advance(node, range, othersOf(node), others);
    }

    @Test
    void noVoterStartsBeforeAllThreeHaveFixedEachOther() throws Exception {
        try (var a = found("a"); var b = found("b"); var c = found("c")) {
            assertTrue(advance("a", a, Map.of("b", b.held())).contains("waits for the voters on c"));
            assertNull(a.held().voters(), "two are not enough");

            assertTrue(advance("a", a, Map.of("b", b.held(), "c", c.held())).contains("waits for the voters on b, c"));
            assertEquals(Set.copyOf(NODES), a.held().voters().keySet());
            assertFalse(a.held().begun());
            assertTrue(advance("b", b, Map.of("a", a.held(), "c", c.held())).contains("waits for the voters on c"));
            assertTrue(advance("a", a, Map.of("b", b.held(), "c", c.held())).contains("waits for the voters on c"));

            assertNull(advance("c", c, Map.of("a", a.held(), "b", b.held())), "the last one sees both confirmations");
            assertTrue(c.held().begun());
            assertNull(advance("a", a, Map.of("c", c.held())), "one that began passes on what the third confirmed");
            assertTrue(a.held().begun());
        }
    }

    @Test
    void aVoterWithALostDiskIsNeverTakenForTheOldOne() throws Exception {
        try (var a = found("a"); var b = found("b")) {
            RangeDirectory.Held lost;
            try (var c = found("c")) {
                advance("a", a, Map.of("b", b.held(), "c", c.held()));
                advance("b", b, Map.of("a", a.held(), "c", c.held()));
                lost = c.held();
            }
            CheckpointStage.deleteTree(root("c"));
            try (var again = found("c")) {
                assertNotEquals(lost.voterId(), again.held().voterId());
                assertTrue(advance("a", a, Map.of("b", b.held(), "c", again.held())).contains("another one"));
                assertTrue(advance("c", again, Map.of("a", a.held(), "b", b.held())).contains("fixed other first"));
                assertNull(again.held().voters(), "it fixes nothing that no one can start with");
                assertFalse(a.held().begun());

                // Nobody has begun. The operator gives up all of them and asks again.
                a.abandon();
                b.abandon();
                assertThrows(StorageErrors.Inactive.class, () -> advance("a", a, Map.of()));
                a.close();
                b.close();
                try (var a2 = found("a"); var b2 = found("b")) {
                    for (int round = 0; round < 2; round++) {
                        for (var node : Map.of("a", a2, "b", b2, "c", again).entrySet()) {
                            advance(node.getKey(), node.getValue(),
                                    Map.of("a", a2.held(), "b", b2.held(), "c", again.held()));
                        }
                    }
                    assertNull(advance("a", a2, Map.of("b", b2.held(), "c", again.held())));
                    assertNull(advance("b", b2, Map.of("a", a2.held(), "c", again.held())));
                }
            }
        }
    }

    /**
     * Random orders with late answers, stops after any durable step, restarts, lost disks and voters that are given up.
     * Voters that began with different ones never have a voter in common, so all three disks were lost in between. And
     * without a loss every voter begins.
     */
    @Test
    @Timeout(240)
    void neverTwoSetsOfVotersWithOneInCommon() throws Exception {
        long seed = Long.getLong("hisardb.test.seed", System.nanoTime());
        System.out.println("SEED " + seed);
        var random = new Random(seed);
        long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(Long.getLong("hisardb.test.seconds", 20));
        int runs = 0;
        int begun = 0;
        int refounded = 0;
        for (; System.nanoTime() < until; runs++) {
            int losses = random.nextInt(5);
            var world = new World(random, directory.resolve("run-" + runs));
            try {
                for (int step = 0; step < 40; step++) {
                    String node = NODES.get(random.nextInt(3));
                    switch (random.nextInt(12)) {
                        case 0, 1 -> {
                            if (losses > 0) {
                                losses--;
                                world.lose(node);
                            }
                        }
                        case 2 -> world.restart(node);
                        case 3 -> world.dieAt(node, RangeDirectory.Step.values()[random.nextInt(4)]);
                        case 4 -> world.abandon(node);
                        default -> world.step(node);
                    }
                    world.check();
                }
                begun += world.sets.isEmpty() ? 0 : 1;
                refounded += world.sets.size() > 1 ? 1 : 0;
                if (world.lost.isEmpty()) {
                    world.finish();
                }
            } catch (Throwable failure) {
                throw new AssertionError("seed " + seed + " run " + runs, failure);
            } finally {
                world.close();
            }
        }
        System.out.println("FOUNDING runs " + runs + " with a start " + begun + " with two sets " + refounded);
        assertTrue(begun > 0, "no run got anywhere");
    }

    /** Three nodes of one founding, each with its directory. */
    private static final class World {
        final Random random;
        final Path directory;
        final Map<String, RangeDirectory> open = new TreeMap<>();
        /** Everything that each node ever answered: an answer may arrive at any later time. */
        final Map<String, List<RangeDirectory.Held>> answers = new HashMap<>();
        final Map<String, RangeDirectory.Step> dies = new HashMap<>();
        /** The voters that began, by the ones that they had fixed. */
        final Map<Map<String, ByteString>, Set<ByteString>> sets = new HashMap<>();
        /** The disk on which each voter was first seen. A disk that was lost has a successor with the next number. */
        final Map<ByteString, String> disks = new HashMap<>();
        final Map<String, Integer> replaced = new HashMap<>();
        /** Nodes whose voter was lost or given up. */
        final Set<String> lost = new HashSet<>();

        World(Random random, Path directory) throws IOException {
            this.random = random;
            this.directory = Files.createDirectories(directory);
            NODES.forEach(node -> answers.put(node, new ArrayList<>()));
        }

        private RangeDirectory ensure(String node) throws IOException {
            var range = open.get(node);
            if (range != null) {
                return range;
            }
            RangeDirectory.Hook hook = step -> {
                if (dies.remove(node, step)) {
                    throw new StorageErrors.CheckFailed("stop at " + step);
                }
            };
            var root = directory.resolve(node);
            var id = RaftPeerId.valueOf(node);
            range = Files.exists(root.resolve(RangeDirectory.RECORD))
                    ? RangeDirectory.open(root, id, GROUP, CLUSTER, RANGE, hook)
                    : RangeDirectory.found(root, id, GROUP, CLUSTER, RANGE, hook);
            open.put(node, range);
            return range;
        }

        void step(String node) throws IOException {
            try {
                var range = ensure(node);
                var heard = new HashMap<String, RangeDirectory.Held>();
                for (String other : othersOf(node)) {
                    var said = answers.get(other);
                    if (!said.isEmpty() && random.nextInt(4) > 0) {
                        // Mostly the latest answer, sometimes any earlier one.
                        heard.put(other, random.nextInt(4) > 0 ? said.getLast() : said.get(random.nextInt(said.size())));
                    }
                }
                Founding.advance(node, range, othersOf(node), heard);
                answers.get(node).add(range.held());
            } catch (StorageErrors.CheckFailed stopped) {
                if (!stopped.getMessage().startsWith("stop at ")) {
                    throw stopped;
                }
                restart(node);
            }
        }

        void dieAt(String node, RangeDirectory.Step step) {
            dies.put(node, step);
        }

        void restart(String node) throws IOException {
            var range = open.remove(node);
            if (range != null) {
                range.close();
            }
        }

        void lose(String node) throws IOException {
            restart(node);
            CheckpointStage.deleteTree(directory.resolve(node));
            replaced.merge(node, 1, Integer::sum);
            lost.add(node);
        }

        void abandon(String node) throws IOException {
            var range = open.get(node);
            if (range == null) {
                return;
            }
            if (range.held().begun()) {
                assertThrows(StorageErrors.CheckFailed.class, range::abandon);
                assertTrue(range.held().begun());
            } else if (random.nextInt(3) == 0) {
                range.abandon();
                restart(node);
                replaced.merge(node, 1, Integer::sum);
                lost.add(node);
            }
        }

        void check() {
            for (var entry : open.entrySet()) {
                var held = entry.getValue().held();
                if (held != null) {
                    String disk = entry.getKey() + replaced.getOrDefault(entry.getKey(), 0);
                    assertEquals(disk, disks.computeIfAbsent(held.voterId(), voter -> disk),
                            "a new disk has the voter of an old one");
                }
                if (held != null && held.begun()) {
                    assertEquals(held.voterId(), held.voters().get(entry.getKey()));
                    sets.computeIfAbsent(held.voters(), voters -> new HashSet<>()).add(held.voterId());
                }
            }
            for (var one : sets.keySet()) {
                for (var other : sets.keySet()) {
                    assertTrue(one.equals(other) || Collections.disjoint(one.values(), other.values()),
                            () -> "two sets with a common voter began: " + one + " and " + other);
                }
            }
        }

        /** Without a loss the founding ends. */
        void finish() throws IOException {
            dies.clear();
            for (int round = 0; round < 60; round++) {
                for (String node : NODES) {
                    step(node);
                }
            }
            for (String node : NODES) {
                assertTrue(ensure(node).held().begun(), node + " did not begin");
            }
            check();
            assertEquals(1, sets.size());
        }

        void close() throws IOException {
            for (String node : NODES) {
                restart(node);
            }
            CheckpointStage.deleteTree(directory);
        }
    }

    @Test
    void aNodeWithoutADirectoryGetsNoVoterByItself() throws Exception {
        var refused = assertThrows(StorageErrors.CheckFailed.class, () -> open("a"));
        assertTrue(refused.getMessage().contains("has no voter of the range"), refused.getMessage());
        assertFalse(Files.exists(root("a")), "nothing is created");
        Files.createDirectory(root("a"));
        assertThrows(StorageErrors.CheckFailed.class, () -> open("a"));
        try (var a = found("a")) {
            assertFalse(a.held().begun());
        }
        try (var a = open("a")) {
            assertFalse(a.held().begun(), "a restart goes on with the founding");
        }
    }

    /** The voter of {@code node} began, together with two others that exist only as IDs. */
    private Map<String, ByteString> begin(String node) throws IOException {
        try (var range = found(node)) {
            var voters = new TreeMap<String, ByteString>();
            othersOf(node).forEach(other -> voters.put(other, VoterId.draw()));
            voters.put(node, range.held().voterId());
            range.fix(voters);
            range.fix(voters);
            var others = new TreeMap<>(voters);
            others.put(othersOf(node).getFirst(), VoterId.draw());
            assertThrows(StorageErrors.CheckFailed.class, () -> range.fix(others), "fixed for good");
            range.begin();
            return voters;
        }
    }

    @Test
    void aRangeThatHadAVoterIsNotFoundedAgain() throws Exception {
        var voters = begin("a");
        var again = assertThrows(StorageErrors.CheckFailed.class, () -> found("a"));
        assertTrue(again.getMessage().contains("cannot be founded again"), again.getMessage());
        try (var a = open("a")) {
            assertEquals(new RangeDirectory.Held(voters.get("a"), voters, true), a.held());
            assertThrows(StorageErrors.CheckFailed.class, a::abandon);
            assertThrows(StorageErrors.CheckFailed.class, () -> open("a"), "one owner at a time");
        }
        // Whoever deletes the voter's data leaves the record.
        CheckpointStage.deleteTree(root("a").resolve("group-1"));
        assertThrows(StorageErrors.CheckFailed.class, () -> found("a"));
        var lost = assertThrows(StorageErrors.CheckFailed.class, () -> open("a"));
        assertTrue(lost.getMessage().contains("is lost"), lost.getMessage());
    }

    @Test
    void lostOrDamagedFilesAreRefused() throws Exception {
        begin("a");
        Path record = root("a").resolve(RangeDirectory.RECORD);
        Path voters = root("a").resolve("group-1").resolve(RangeDirectory.VOTERS);
        Path identity = root("a").resolve("group-1").resolve(VoterGenesis.MANIFEST);
        for (Path file : List.of(record, voters, identity)) {
            byte[] whole = Files.readAllBytes(file);
            for (int position = 0; position < whole.length; position++) {
                byte[] flipped = whole.clone();
                flipped[position] ^= 1;
                Files.write(file, flipped);
                int at = position;
                assertThrows(StorageErrors.CheckFailed.class, () -> open("a"), () -> file + " at " + at);
            }
            Files.write(file, java.util.Arrays.copyOf(whole, whole.length - 1));
            assertThrows(StorageErrors.CheckFailed.class, () -> open("a"), () -> file + " cut");
            assertThrows(StorageErrors.CheckFailed.class, () -> found("a"), () -> file + " cut");
            Files.delete(file);
            assertThrows(StorageErrors.CheckFailed.class, () -> open("a"), () -> file + " lost");
            assertThrows(StorageErrors.CheckFailed.class, () -> found("a"), () -> file + " lost");
            assertFalse(Files.exists(file), "nothing is made up");
            Files.write(file, whole);
            open("a").close();
        }
        assertThrows(StorageErrors.CheckFailed.class, () -> RangeDirectory.open(root("a"), RaftPeerId.valueOf("a"), GROUP,
                ByteString.copyFrom(new byte[15]).concat(ByteString.copyFrom(new byte[] {1})), RANGE, NO_HOOK));
        assertThrows(StorageErrors.CheckFailed.class, () -> RangeDirectory.open(root("a"), RaftPeerId.valueOf("b"), GROUP,
                CLUSTER, RANGE, NO_HOOK));
    }

    @Test
    void whatAnInterruptedFoundingLeavesIsContinued() throws Exception {
        // Only the directory, or the lock, or a record that was not complete.
        Files.createDirectory(root("a"));
        Files.createFile(root("a").resolve(RangeDirectory.LOCK_FILE));
        Files.write(root("a").resolve(RangeDirectory.RECORD + ".tmp"), new byte[] {1});
        found("a").close();
        // An abandoned founding whose files were not all removed.
        ByteString before;
        try (var a = open("a")) {
            before = a.held().voterId();
            a.abandon();
            assertNull(a.held());
        }
        assertThrows(StorageErrors.CheckFailed.class, () -> open("a"), "nothing goes on by itself");
        Files.createDirectories(root("a").resolve("abandoned-1").resolve("raft"));
        try (var a = found("a")) {
            assertNotEquals(before, a.held().voterId());
            assertFalse(Files.exists(root("a").resolve("abandoned-1")));
        }
    }
}
