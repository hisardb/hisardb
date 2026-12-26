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
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** How a voter that stays goes on in the next group of its range (ADR 0014 decision 5, M2B-03b). */
class SuccessorDirectoryTest {
    static final RaftPeerId LOCAL = RaftPeerId.valueOf("a");
    static final UUID RANGE = new UUID(0, 1);
    static final UUID SECOND = new UUID(2, 2);
    static final UUID THIRD = new UUID(3, 3);
    static final RaftGroup FIRST = group(RANGE, "a", "b", "c");
    static final ByteString CLUSTER = ByteString.copyFrom(new byte[16]);
    static final Ownership OWNERSHIP = new Ownership(1, ByteString.copyFrom(new byte[32]), RANGE,
            ByteString.EMPTY, null);
    private static final long TIME = 10_000;
    private static final PointCommand.Bootstrap BOOTSTRAP = new PointCommand.Bootstrap(CLUSTER, TIME);
    /** The term and the index of the entry that ends the first group. */
    static final PointRecoveryWitness.Position END = new PointRecoveryWitness.Position(4, 3);
    static final RangeDirectory.Hook NO_HOOK = step -> {};

    @TempDir
    Path directory;

    /** The voter on node a that began in the first group, whose published image holds the end of that group. */
    static final class Voter implements AutoCloseable {
        final Path root;
        final Succession step;
        private CheckpointPublisher images;
        private final CheckpointManifest.Identity identity;

        Voter(Path root) throws IOException {
            this(root, id(2), id(4));
        }

        /** With the IDs of the voters on the nodes b and d. */
        Voter(Path root, ByteString b, ByteString d) throws IOException {
            this.root = root;
            var voters = new TreeMap<String, ByteString>();
            try (var range = RangeDirectory.found(root, LOCAL, FIRST, CLUSTER, OWNERSHIP, NO_HOOK)) {
                voters.put("a", range.held().voterId());
                voters.put("b", b);
                voters.put("c", id(3));
                range.fix(voters);
                range.begin();
            }
            step = new Succession(RANGE, RANGE, SECOND, 2, List.of(voter("a", voters.get("a")),
                    voter("b", b), voter("d", d)), "b");
            identity = LocalCheckpoints.identity(FIRST, CLUSTER, OWNERSHIP);
            Path group = root.resolve("group-1");
            images = CheckpointPublisher.create(group.resolve(BaseRebuild.ROOT), identity, LocalCheckpoints.MAX_BYTES);
            try (var store = RocksPointStore.create(group.resolve(StoreGenerations.GENESIS), CLUSTER)) {
                // Not closed, because that would close the publisher too.
                var checkpoints = LocalCheckpoints.over(images, store, identity);
                store.apply(1, 0, BOOTSTRAP);
                store.apply(1, 1, put("before", 1));
                store.apply(2, 2, put("another", 2));
                assertEquals(PointResult.Ack.OK, store.apply(END.term(), END.index(),
                        new PointCommand.Succeed(step), null, new Membership(RANGE, RANGE, 1, voters)));
                checkpoints.checkpoint();
            }
        }

        SuccessorDirectory.Image image() throws IOException {
            return new SuccessorDirectory.Image(images.current().orElseThrow(), identity);
        }

        RangeDirectory open(RangeDirectory.Hook hook) throws IOException {
            return RangeDirectory.open(root, LOCAL, FIRST, CLUSTER, OWNERSHIP, hook);
        }

        void succeed(RangeDirectory range) throws IOException {
            range.succeed(step, image(), StoreMemory.DEFAULTS);
        }

        void release() {
            if (images != null) {
                images.close();
            }
        }

        void take() throws IOException {
            images = CheckpointPublisher.open(root.resolve("group-1").resolve(BaseRebuild.ROOT), identity,
                    LocalCheckpoints.MAX_BYTES);
        }

        @Override
        public void close() {
            release();
        }
    }

    static RaftGroup group(UUID id, String... nodes) {
        return RaftGroup.valueOf(RaftGroupId.valueOf(id), java.util.Arrays.stream(nodes).map(node -> RaftPeer.newBuilder()
                .setId(node).setAddress("127.0.0.1:" + (100 + node.charAt(0))).build())
                .toList());
    }

    private static Succession.Voter voter(String node, ByteString id) {
        return new Succession.Voter(node, id, SuccessionTest.address(node));
    }

    /** With the addresses, which the equality of Ratis leaves out. */
    private static String described(RaftGroup group) {
        return group.getGroupId() + " " + group.getPeers().stream().map(peer -> peer.getRaftPeerProto().toString())
                .sorted().toList();
    }

    static ByteString id(int value) {
        byte[] bytes = new byte[VoterId.BYTES];
        bytes[0] = (byte) value;
        return ByteString.copyFrom(bytes);
    }

    static PointCommand.Put put(String value, int mutation) {
        var mutationId = java.nio.ByteBuffer.allocate(16).putLong(TIME << 16 | 0x7000L).putLong(Long.MIN_VALUE | mutation);
        return new PointCommand.Put(ByteString.copyFromUtf8("key-" + mutation), ByteString.copyFromUtf8(value), CLUSTER,
                ByteString.copyFrom(mutationId.array()), TIME);
    }

    /** What a file is, so that a rewritten or replaced one is noticed. */
    static Map<String, String> files(Path root) throws IOException {
        var found = new TreeMap<String, String>();
        try (var walk = Files.walk(root)) {
            for (Path file : walk.toList()) {
                var attributes = Files.readAttributes(file, BasicFileAttributes.class);
                found.put(root.relativize(file).toString(), attributes.fileKey() + " " + attributes.lastModifiedTime()
                        + (attributes.isRegularFile() ? " " + ByteString.copyFrom(
                                CheckpointManifest.sha256(Files.readAllBytes(file))).hashCode() : ""));
            }
        }
        return found;
    }

    /** Checks the group that the voter is in now as its next start does, and that its store goes on. */
    static void requireSecondGroup(Voter voter, RangeDirectory range) throws IOException {
        var successor = group(SECOND, "a", "b", "d");
        assertEquals(described(successor), described(range.group()));
        assertEquals(new Membership(RANGE, SECOND, 2, Map.of("a", voter.step.voters().getFirst().id(), "b", id(2), "d",
                id(4))), range.membership());
        assertEquals(voter.step.voters().getFirst().id(), range.held().voterId(), "the voter keeps its ID");
        assertTrue(range.held().begun());
        assertEquals("b", range.preferredLeader());
        Path own = range.groupDirectory();
        assertEquals(voter.root.toAbsolutePath().resolve("group-2"), own);
        Path raft = own.resolve("raft");
        assertEquals("term=" + END.term() + "\nvotedFor=\n",
                Files.readString(raft.resolve(SECOND.toString()).resolve("current").resolve("raft-meta")));
        assertEquals(-1, RatisLogRecovery.firstRetainedIndex(raft, successor), "the log is empty");
        VoterGenesis.open(own, LOCAL, successor, CLUSTER, OWNERSHIP).close();
        assertFalse(FirstStart.unfinished(own, successor), "it is never started over");

        // The steps of a restart.
        RatisLogRecovery.syncRetained(raft, successor);
        var witnesses = PointRecoveryWitness.load(own, CLUSTER);
        assertEquals(List.of(END), witnesses);
        var accepted = RatisLogRecovery.verify(raft, successor, CLUSTER, OWNERSHIP, SizeInBytes.valueOf("4MB"), witnesses,
                END, InstallRecord.read(own), null);
        assertEquals(END.index(), accepted.replayThroughIndex());
        var identity = LocalCheckpoints.identity(successor, CLUSTER, OWNERSHIP);
        Path generation = own.resolve("try-" + UUID.randomUUID());
        try (var images = CheckpointPublisher.open(own.resolve(BaseRebuild.ROOT), identity, LocalCheckpoints.MAX_BYTES);
                var store = CheckpointRestore.restore(images, generation, null, identity, LocalCheckpoints.MAX_BYTES,
                        (term, index, command) -> {}, StoreMemory.DEFAULTS)) {
            var base = images.current().orElseThrow();
            assertEquals(END, new PointRecoveryWitness.Position(base.term(), base.index()));
            var old = voter.image().published();
            int shared = 0;
            for (var file : base.manifest().files()) {
                if (file.name().endsWith(".sst") && Files.exists(old.data().resolve(file.name()))) {
                    assertTrue(Files.isSameFile(base.data().resolve(file.name()), old.data().resolve(file.name())),
                            "a table is linked");
                    shared++;
                }
            }
            assertTrue(shared > 0, "no table is shared");
            assertTrue(store.ended().isEmpty(), "the new group has not ended");
            store.advance(5, END.index() + 1);
            assertEquals(PointResult.Ack.OK, store.apply(5, 5, put("before", 1)), "a mutation from before the end is known");
            assertEquals(PointResult.Rejected.MUTATION_ID_CONFLICT, store.apply(5, 6, put("other", 1)));
            assertEquals(new PointResult.Found(ByteString.copyFromUtf8("another")),
                    store.apply(5, 7, new PointCommand.Get(ByteString.copyFromUtf8("key-2"))));
            assertEquals(PointResult.Ack.OK, store.apply(5, 8, put("after", 3)));
        }
        CheckpointStage.deleteTree(generation);
    }

    @Test
    void theNextGroupBeginsWithTheStateAtTheEndAndTheOldOneIsOnlyRead() throws Exception {
        try (var voter = new Voter(directory.resolve("range")); var range = voter.open(NO_HOOK)) {
            assertEquals(1, range.membership().number());
            var before = files(voter.root.resolve("group-1"));
            voter.succeed(range);
            assertEquals(before, files(voter.root.resolve("group-1")));
            var written = range.takeWrittenBase();
            try (var images = CheckpointPublisher.open(range.groupDirectory().resolve(BaseRebuild.ROOT),
                    LocalCheckpoints.identity(range.group(), CLUSTER, OWNERSHIP), LocalCheckpoints.MAX_BYTES)) {
                var read = images.evidence();
                assertEquals(new CheckpointPublisher.Evidence(read.image(), read.manifestDigest(), read.stamps(), false),
                        written);
            }
            assertNull(range.takeWrittenBase(), "only the first start goes without reading the base");
            requireSecondGroup(voter, range);
            range.close();
            try (var again = voter.open(NO_HOOK)) {
                assertNull(again.takeWrittenBase());
                requireSecondGroup(voter, again);
                assertThrows(IllegalStateException.class, again::begin);
                assertThrows(StorageErrors.CheckFailed.class, again::abandon);
                assertThrows(StorageErrors.CheckFailed.class, () -> voter.succeed(again), "the step is done");
            }
            assertThrows(StorageErrors.CheckFailed.class, () -> RangeDirectory.found(voter.root, LOCAL, FIRST, CLUSTER,
                    OWNERSHIP, NO_HOOK), "the range is not founded again");
        }
    }

    /** A stop after each durable step: the same process tries again, or another one opens what is there. */
    @ParameterizedTest
    @CsvSource({"FILLED, true", "FILLED, false", "APPEARED, true", "APPEARED, false", "RAISED, true", "RAISED, false"})
    void aStopAfterEachStepIsContinued(RangeDirectory.Step last, boolean reopen) throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            var stops = new java.util.concurrent.atomic.AtomicBoolean(true);
            var range = voter.open(step -> {
                if (step == last && stops.getAndSet(false)) {
                    throw new IOException("stop");
                }
            });
            try {
                assertEquals("stop", assertThrows(IOException.class, () -> voter.succeed(range)).getMessage());
                assertEquals(1, range.membership().number(), "nobody hears of the new group before the last step");
                Path second = voter.root.resolve("group-2");
                boolean appeared = last != RangeDirectory.Step.FILLED;
                assertEquals(appeared, Files.exists(second));
                var there = appeared ? files(second) : null;
                if (!reopen) {
                    voter.succeed(range);
                    if (appeared) {
                        assertEquals(there, files(second), "it is used as it is");
                    }
                    requireSecondGroup(voter, range);
                    return;
                }
                range.close();
                try (var again = voter.open(NO_HOOK)) {
                    assertFalse(Files.exists(voter.root.resolve("next-2")));
                    if (appeared) {
                        assertEquals(there, files(second), "it is used as it is");
                    } else {
                        assertEquals(1, again.membership().number());
                        voter.succeed(again);
                    }
                    requireSecondGroup(voter, again);
                }
            } finally {
                range.close();
            }
        }
    }

    /** The disk may have kept any part of a directory that has no name yet. */
    @Test
    void whatWasNotFinishedIsRemoved() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            Path remnant = Files.createDirectories(voter.root.resolve("next-2").resolve("checkpoints"));
            Files.writeString(remnant.resolve("half"), "x");
            try (var range = voter.open(NO_HOOK)) {
                assertFalse(Files.exists(voter.root.resolve("next-2")));
                Files.createDirectories(remnant);
                voter.succeed(range);
                requireSecondGroup(voter, range);
            }
        }
    }

    @Test
    void aGroupAtOrBelowTheRecordIsNotCreatedAgain() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            Path second = voter.root.resolve("group-2");
            var range = voter.open(step -> {
                if (step == RangeDirectory.Step.RAISED) {
                    throw new IOException("stop");
                }
            });
            try {
                assertThrows(IOException.class, () -> voter.succeed(range));
                CheckpointStage.deleteTree(second);
                refused("the directory of that group is lost", () -> voter.succeed(range));
            } finally {
                range.close();
            }
            refused("the directory of that group is lost", () -> voter.open(NO_HOOK));
            assertFalse(Files.exists(second));
        }
    }

    @Test
    void aDirectoryAboveTheRecordIsUsedAndOneWithoutARecordIsNot() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            Path record = voter.root.resolve(RangeDirectory.RECORD);
            byte[] first = Files.readAllBytes(record);
            try (var range = voter.open(NO_HOOK)) {
                voter.succeed(range);
            }
            byte[] second = Files.readAllBytes(record);
            var there = files(voter.root.resolve("group-2"));

            // The record goes back, as if its last write was lost.
            Files.write(record, first);
            try (var range = voter.open(NO_HOOK)) {
                requireSecondGroup(voter, range);
            }
            assertEquals(ByteString.copyFrom(second), ByteString.copyFrom(Files.readAllBytes(record)), "raised again");
            assertEquals(there.keySet(), files(voter.root.resolve("group-2")).keySet());

            // A record from before the first voter began, as an old copy of the volume has it.
            Path other = directory.resolve("another-range");
            RangeDirectory.found(other, LOCAL, FIRST, CLUSTER, OWNERSHIP, NO_HOOK).close();
            Files.write(record, Files.readAllBytes(other.resolve(RangeDirectory.RECORD)));
            refused("says that it never began", () -> voter.open(NO_HOOK));
            refused("says that it never began", () -> RangeDirectory.found(voter.root, LOCAL, FIRST, CLUSTER, OWNERSHIP,
                    NO_HOOK));

            Files.delete(record);
            refused("its record range-record is missing", () -> voter.open(NO_HOOK));
            refused("its record range-record is missing", () -> RangeDirectory.found(voter.root, LOCAL, FIRST, CLUSTER,
                    OWNERSHIP, NO_HOOK));
            second[second.length - 1] ^= 1;
            Files.write(record, second);
            refused("record is damaged", () -> voter.open(NO_HOOK));
        }
    }

    @Test
    void aDirectoryThatDoesNotFitIsRefused() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            for (String name : List.of("group-02", "group-0", "group--1", "group-x", "group-")) {
                Path other = Files.createDirectory(voter.root.resolve(name));
                refused("an unknown group", () -> voter.open(NO_HOOK));
                Files.delete(other);
            }
            Path first = voter.root.resolve("group-1");
            Path second = voter.root.resolve("group-2");
            Files.move(first, second);
            refused("lost or damaged", () -> voter.open(NO_HOOK));
            Files.move(second, first);
            try (var range = voter.open(NO_HOOK)) {
                voter.succeed(range);
            }
            Path fourth = voter.root.resolve("group-4");
            Files.move(second, fourth);
            refused("belongs to the group 2", () -> voter.open(NO_HOOK));
            Files.move(fourth, second);
            Files.move(first, voter.root.resolve("kept"));
            Files.move(second, first);
            refused("the directory of that group is lost", () -> voter.open(NO_HOOK));
            // What a copy of an old volume could leave: the record of a voter that began nothing.
            Files.move(first, second);
            Path other = directory.resolve("other");
            RangeDirectory.found(other, LOCAL, FIRST, CLUSTER, OWNERSHIP, NO_HOOK).close();
            Files.copy(other.resolve(RangeDirectory.RECORD), voter.root.resolve(RangeDirectory.RECORD),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            refused("never began", () -> voter.open(NO_HOOK));
        }
    }

    @Test
    void aStepThatDoesNotFitChangesNothing() throws Exception {
        try (var voter = new Voter(directory.resolve("range")); var range = voter.open(NO_HOOK)) {
            var step = voter.step;
            var own = step.voters().getFirst();
            var b = step.voters().get(1);
            var d = step.voters().get(2);
            var before = files(voter.root);
            refused("OTHER_NUMBER", () -> range.succeed(new Succession(RANGE, RANGE, SECOND, 3, step.voters(), "b"),
                    voter.image(), StoreMemory.DEFAULTS));
            refused("does not name the voter", () -> range.succeed(new Succession(RANGE, RANGE, SECOND, 2, List.of(d, b,
                    voter("c", id(3))), "b"), voter.image(), StoreMemory.DEFAULTS));
            refused("does not name the voter", () -> range.succeed(new Succession(RANGE, RANGE, SECOND, 2, List.of(b,
                    voter("c", id(3)), voter("a", id(9))), "b"), voter.image(), StoreMemory.DEFAULTS));
            assertEquals(before, files(voter.root));

            // Another step than the one that the image ended with.
            refused("does not hold the end", () -> range.succeed(new Succession(RANGE, RANGE, THIRD, 2,
                    List.of(own, b, d), "b"), voter.image(), StoreMemory.DEFAULTS));
            assertFalse(Files.exists(voter.root.resolve("group-2")));
            voter.succeed(range);
            requireSecondGroup(voter, range);
        }
    }

    /** Only an image at the end is a state to begin with. */
    @Test
    void aStateBeforeTheEndIsNoBeginning() throws Exception {
        var identity = LocalCheckpoints.identity(FIRST, CLUSTER, OWNERSHIP);
        try (var voter = new Voter(directory.resolve("range")); var range = voter.open(NO_HOOK);
                var images = CheckpointPublisher.create(directory.resolve("images"), identity, LocalCheckpoints.MAX_BYTES);
                var store = RocksPointStore.create(directory.resolve("store"), CLUSTER)) {
            var checkpoints = LocalCheckpoints.over(images, store, identity);
            store.apply(1, 0, BOOTSTRAP);
            store.apply(1, 1, put("before", 1));
            var early = checkpoints.checkpoint();
            refused("does not hold the end", () -> range.succeed(voter.step,
                    new SuccessorDirectory.Image(early, identity), StoreMemory.DEFAULTS));
            assertEquals(1, range.membership().number());
        }
    }

    /** The host asks for it before it starts anything of the old group. */
    @Test
    void theOwnImageAtTheEndIsEnough() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            voter.release();
            try (var range = voter.open(NO_HOOK)) {
                assertTrue(range.settlesBeyond(1).isEmpty(), "the first group has none before it");
                assertTrue(range.succeedFromBase(StoreMemory.DEFAULTS));
                voter.take();
                requireSecondGroup(voter, range);
                voter.release();
                assertFalse(range.succeedFromBase(StoreMemory.DEFAULTS), "the next group has not ended");
                assertEquals(END.index(), range.settlesBeyond(2).orElseThrow());
            }
            try (var range = voter.open(NO_HOOK)) {
                assertEquals(END.index(), range.settlesBeyond(2).orElseThrow(), "also after a restart");
                assertEquals(0, range.answer().settled(), "nobody has seen an entry of it since the restart");
                assertTrue(range.settled(2));
                assertFalse(Files.exists(voter.root.resolve("group-1")));
                assertEquals(2, range.answer().settled());
                assertFalse(range.settled(2), "nothing is left to delete");
            }
            try (var range = voter.open(NO_HOOK)) {
                assertEquals(2, range.membership().number());
            }
            voter.images = null;
        }
    }

    /** Damage is left to the start of the old group, which gets another base from a peer. */
    @Test
    void anImageThatCannotBeUsedChangesNothing() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            var image = voter.image().published();
            voter.release();
            Path current = image.data().resolve("CURRENT");
            Path manifest = image.directory().resolve(CheckpointStage.MANIFEST);
            Path table;
            try (var files = Files.list(image.data())) {
                table = files.filter(file -> file.toString().endsWith(".sst")).findFirst().orElseThrow();
            }
            Path pointer = voter.root.resolve("group-1").resolve(BaseRebuild.ROOT).resolve(CheckpointPublisher.POINTER);
            for (Path damaged : List.of(current, manifest, table, pointer)) {
                assertTrue(Files.exists(damaged), damaged.toString());
                byte[] whole = Files.readAllBytes(damaged);
                for (int kind = 0; kind < 3; kind++) {
                    if (kind == 0) {
                        Files.delete(damaged);
                    } else {
                        byte[] other = kind == 1 ? java.util.Arrays.copyOf(whole, whole.length / 2) : whole.clone();
                        other[other.length / 2] ^= 1;
                        Files.write(damaged, other);
                    }
                    try (var range = voter.open(NO_HOOK)) {
                        assertFalse(range.succeedFromBase(StoreMemory.DEFAULTS), damaged + " " + kind);
                        assertEquals(1, range.membership().number());
                        assertFalse(Files.exists(voter.root.resolve("group-2")));
                    }
                    Files.write(damaged, whole);
                }
            }
            try (var range = voter.open(NO_HOOK)) {
                assertTrue(range.succeedFromBase(StoreMemory.DEFAULTS), "whole again");
            }
            voter.images = null;
        }
    }

    /** The third group is found from its own directory: the keyspace map knows only the first one. */
    @Test
    void aSecondStepFollowsTheFirst() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            var third = new Succession(RANGE, SECOND, THIRD, 3, List.of(voter.step.voters().get(0),
                    voter.step.voters().get(2), voter("c", id(7))), "a");
            try (var range = voter.open(NO_HOOK)) {
                voter.succeed(range);
                var successor = group(SECOND, "a", "b", "d");
                var identity = LocalCheckpoints.identity(successor, CLUSTER, OWNERSHIP);
                Path own = range.groupDirectory();
                try (var images = CheckpointPublisher.open(own.resolve(BaseRebuild.ROOT), identity,
                        LocalCheckpoints.MAX_BYTES);
                        var store = CheckpointRestore.restore(images, directory.resolve("store"), null, identity,
                                LocalCheckpoints.MAX_BYTES, (term, index, command) -> {}, StoreMemory.DEFAULTS)) {
                    store.advance(6, END.index() + 1);
                    store.apply(6, 5, put("in the second group", 4));
                    assertEquals(PointResult.Ack.OK, store.apply(6, 6, new PointCommand.Succeed(third), null,
                            range.membership()));
                    var image = LocalCheckpoints.over(images, store, identity).checkpoint();
                    range.succeed(third, new SuccessorDirectory.Image(image, identity),
                            StoreMemory.DEFAULTS);
                }
                assertEquals(3, range.membership().number());
                // An instance of the second group that is late knows nothing of the third one.
                assertTrue(range.settlesBeyond(2).isEmpty());
                assertTrue(range.settled(2));
                assertFalse(Files.exists(voter.root.resolve("group-1")));
                assertTrue(Files.exists(own), "the second group may still run");
                assertEquals(6, range.settlesBeyond(3).orElseThrow());
            }
            try (var range = voter.open(NO_HOOK)) {
                assertEquals(described(group(THIRD, "a", "c", "d")), described(range.group()));
                assertEquals(3, range.membership().number());
                assertNotEquals(voter.step.voters().get(1).id(), range.held().voters().get("c"));
                assertEquals("term=6\nvotedFor=\n", Files.readString(range.groupDirectory().resolve("raft")
                        .resolve(THIRD.toString()).resolve("current").resolve("raft-meta")));
            }
        }
    }

    /**
     * A voter that the next group does not name knows from its own base that its group has ended. After a restart it says
     * so at once, or others would copy a state that they do not need.
     */
    @Test
    void aVoterThatIsNotNamedKnowsTheEndFromItsBase() throws Exception {
        try (var voter = new Voter(directory.resolve("range"))) {
            var third = new Succession(RANGE, SECOND, THIRD, 3, List.of(voter.step.voters().get(1),
                    voter.step.voters().get(2), voter("c", id(7))), "b");
            try (var range = voter.open(NO_HOOK)) {
                voter.succeed(range);
                voter.release();
                voter.images = null;
                assertFalse(range.succeedFromBase(StoreMemory.DEFAULTS));
                assertFalse(range.knowsEndOf(2));
                var identity = LocalCheckpoints.identity(group(SECOND, "a", "b", "d"), CLUSTER, OWNERSHIP);
                try (var images = CheckpointPublisher.open(range.groupDirectory().resolve(BaseRebuild.ROOT), identity,
                        LocalCheckpoints.MAX_BYTES);
                        var store = CheckpointRestore.restore(images, directory.resolve("store"), null, identity,
                                LocalCheckpoints.MAX_BYTES, (term, index, command) -> {}, StoreMemory.DEFAULTS)) {
                    store.advance(6, END.index() + 1);
                    assertEquals(PointResult.Ack.OK, store.apply(6, 5, new PointCommand.Succeed(third), null,
                            range.membership()));
                    LocalCheckpoints.over(images, store, identity).checkpoint();
                }
            }
            try (var range = voter.open(NO_HOOK)) {
                assertFalse(range.succeedFromBase(StoreMemory.DEFAULTS));
                assertEquals(2, range.membership().number(), "it stays");
                assertTrue(range.knowsEndOf(2));
                assertEquals(new NewestGroup.Answer(third, null, true, 0, 2), range.answer());
            }
        }
    }

    static void refused(String reason, org.junit.jupiter.api.function.Executable action) {
        var refusal = assertThrows(StorageErrors.CheckFailed.class, action);
        assertTrue(refusal.getMessage().contains(reason), refusal.getMessage());
    }
}
