package io.github.hisardb.point;

import static io.github.hisardb.point.SuccessorDirectoryTest.CLUSTER;
import static io.github.hisardb.point.SuccessorDirectoryTest.END;
import static io.github.hisardb.point.SuccessorDirectoryTest.FIRST;
import static io.github.hisardb.point.SuccessorDirectoryTest.NO_HOOK;
import static io.github.hisardb.point.SuccessorDirectoryTest.OWNERSHIP;
import static io.github.hisardb.point.SuccessorDirectoryTest.RANGE;
import static io.github.hisardb.point.SuccessorDirectoryTest.SECOND;
import static io.github.hisardb.point.SuccessorDirectoryTest.THIRD;
import static io.github.hisardb.point.SuccessorDirectoryTest.files;
import static io.github.hisardb.point.SuccessorDirectoryTest.group;
import static io.github.hisardb.point.SuccessorDirectoryTest.put;
import static io.github.hisardb.point.SuccessorDirectoryTest.refused;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/** How a voter joins a later group of its range with a state that another voter gives it (ADR 0014, M2B-03d). */
class LaterGroupDirectoryTest {
    @TempDir
    Path directory;

    /** Where the voter comes from. */
    enum Kind { PREPARED, MISSED_THE_END, NEVER_BEGAN }

    /** The voter that joins, on node d or b, and the one on node a that has the state. */
    static final class Joining implements AutoCloseable {
        final Path root;
        final RaftPeerId node;
        final ByteString id;
        final SuccessorDirectoryTest.Voter other;
        final Succession step;

        Joining(Path directory, Path root, Kind kind) throws IOException {
            this.root = root;
            node = RaftPeerId.valueOf(kind == Kind.PREPARED ? "d" : "b");
            try (var range = kind == Kind.PREPARED ? prepare(NO_HOOK)
                    : RangeDirectory.found(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK)) {
                id = range.held().voterId();
                other = kind == Kind.PREPARED
                        ? new SuccessorDirectoryTest.Voter(directory.resolve("a"), SuccessorDirectoryTest.id(2), id)
                        : new SuccessorDirectoryTest.Voter(directory.resolve("a"), id, SuccessorDirectoryTest.id(4));
                step = other.step;
                if (kind != Kind.PREPARED) {
                    range.fix(new TreeMap<>(Map.of("a", step.voters().getFirst().id(), "b", id, "c",
                            SuccessorDirectoryTest.id(3))));
                }
                if (kind == Kind.MISSED_THE_END) {
                    range.begin();
                }
            }
            try (var range = other.open(NO_HOOK)) {
                other.succeed(range);
            }
        }

        RangeDirectory prepare(RangeDirectory.Hook hook) throws IOException {
            return RangeDirectory.prepareToBeNamed(root, node, FIRST, CLUSTER, OWNERSHIP, hook);
        }

        RangeDirectory open(RangeDirectory.Hook hook) throws IOException {
            return RangeDirectory.open(root, node, FIRST, CLUSTER, OWNERSHIP, hook);
        }

        /** What the voter on node a has published in the second group, as a transfer brings it. */
        CheckpointStage.Staged fetch(CheckpointManifest.Identity identity, Path stage, long maxBytes,
                CheckpointFetcher.Known known) throws IOException {
            try (var images = CheckpointPublisher.open(other.root.resolve("group-2").resolve(BaseRebuild.ROOT), identity,
                    maxBytes)) {
                Path image = images.current().orElseThrow().directory();
                try (var walk = Files.walk(image)) {
                    for (Path file : walk.toList()) {
                        Files.copy(file, stage.resolve(image.relativize(file).toString()));
                    }
                }
            }
            return CheckpointStage.verify(stage, identity, maxBytes);
        }

        void follow(RangeDirectory range) throws IOException {
            range.follow(step, this::fetch);
        }

        /** The voter is in the second group, has promised nothing there, and starts from the state at the end. */
        void requireJoined(RangeDirectory range) throws IOException {
            assertEquals(new RangeDirectory.Held(id, step.membership().voters(), true, 2), range.held());
            assertEquals(step.membership(), range.membership());
            assertFalse(Files.exists(root.resolve(RangeDirectory.WAITING)));
            Path own = range.groupDirectory();
            assertEquals(root.toAbsolutePath().resolve("group-2"), own);
            Path raft = own.resolve("raft");
            assertEquals("term=" + END.term() + "\nvotedFor=\n",
                    Files.readString(raft.resolve(SECOND.toString()).resolve("current").resolve("raft-meta")));
            var successor = group(SECOND, "a", "b", "d");
            RatisLogRecovery.syncRetained(raft, successor);
            var accepted = RatisLogRecovery.verify(raft, successor, CLUSTER, OWNERSHIP, SizeInBytes.valueOf("4MB"),
                    PointRecoveryWitness.load(own, CLUSTER), END, InstallRecord.read(own), null);
            assertEquals(END.index(), accepted.replayThroughIndex());
            var identity = LocalCheckpoints.identity(successor, CLUSTER, OWNERSHIP);
            Path generation = own.resolve("try");
            try (var images = CheckpointPublisher.open(own.resolve(BaseRebuild.ROOT), identity, LocalCheckpoints.MAX_BYTES);
                    var store = CheckpointRestore.restore(images, generation, null, identity, LocalCheckpoints.MAX_BYTES,
                            (term, index, command) -> {}, StoreMemory.DEFAULTS)) {
                store.advance(5, END.index() + 1);
                assertEquals(PointResult.Ack.OK, store.apply(5, 5, put("before", 1)), "a mutation from before is known");
                assertEquals(PointResult.Rejected.MUTATION_ID_CONFLICT, store.apply(5, 6, put("other", 1)));
            }
            CheckpointStage.deleteTree(generation);
        }

        @Override
        public void close() {
            other.close();
        }
    }

    private Joining joining(Kind kind) throws IOException {
        return new Joining(directory, directory.resolve("range"), kind);
    }

    /** A stop after each durable step: the next process joins again, or is there already. */
    @ParameterizedTest
    @CsvSource({"PREPARED, FILLED", "PREPARED, APPEARED", "PREPARED, RAISED", "MISSED_THE_END, FILLED",
            "MISSED_THE_END, APPEARED", "MISSED_THE_END, RAISED", "NEVER_BEGAN, FILLED", "NEVER_BEGAN, APPEARED",
            "NEVER_BEGAN, RAISED"})
    void aStopAfterEachStepIsContinued(Kind kind, RangeDirectory.Step last) throws Exception {
        try (var joining = joining(kind)) {
            try (var range = joining.open(step -> {
                if (step == last) {
                    throw new IOException("stop");
                }
            })) {
                assertEquals(kind == Kind.PREPARED ? 0 : 1, range.held().number());
                assertEquals(kind == Kind.MISSED_THE_END, range.held().begun());
                assertEquals("stop", assertThrows(IOException.class, () -> joining.follow(range)).getMessage());
                assertNotEquals(2, range.held().number(), "nobody hears of the new group before the last step");
            }
            boolean appeared = last != RangeDirectory.Step.FILLED;
            var there = appeared ? files(joining.root.resolve("group-2")) : null;
            try (var again = joining.open(NO_HOOK)) {
                assertFalse(Files.exists(joining.root.resolve("next-2")));
                if (appeared) {
                    assertEquals(there, files(joining.root.resolve("group-2")), "it is used as it is");
                } else {
                    assertEquals(joining.id, again.held().voterId(), "the ID never changes");
                    assertEquals(kind == Kind.MISSED_THE_END, again.held().begun());
                    joining.follow(again);
                }
                joining.requireJoined(again);
                refused("cannot follow", () -> joining.follow(again));
            }
            try (var again = joining.open(NO_HOOK)) {
                joining.requireJoined(again);
                again.settled(2);
                assertFalse(Files.exists(joining.root.resolve("group-1")));
            }
            joining.open(NO_HOOK).close();
        }
    }

    /** What the voter on node a has published in the first group. */
    private static CheckpointStage.Staged firstGroup(Joining joining, CheckpointManifest.Identity identity, Path stage)
            throws IOException {
        Path image = joining.other.image().published().directory();
        try (var walk = Files.walk(image)) {
            for (Path file : walk.toList()) {
                Files.copy(file, stage.resolve(image.relativize(file).toString()));
            }
        }
        return CheckpointStage.verify(stage, identity, LocalCheckpoints.MAX_BYTES);
    }

    private static List<String> copies(Path root) throws IOException {
        try (var names = Files.list(root)) {
            return names.map(file -> file.getFileName().toString()).filter(name -> name.startsWith("cop")).sorted().toList();
        }
    }

    /** The marker decides, whatever a stop has left next to it. */
    @ParameterizedTest
    @CsvSource({"PREPARED, 0", "PREPARED, 1", "PREPARED, 2", "MISSED_THE_END, 0", "MISSED_THE_END, 1", "MISSED_THE_END, 2"})
    void aDeletionGoesOnAfterAStop(Kind kind, int gone) throws Exception {
        try (var joining = joining(kind)) {
            try (var range = joining.open(step -> {
                if (step == RangeDirectory.Step.MARKED) {
                    throw new IOException("stop");
                }
            })) {
                assertEquals("stop", assertThrows(IOException.class, range::delete).getMessage());
                assertNull(range.held(), "nobody is told of the voter any more");
            }
            Path root = joining.root;
            var node = joining.node;
            if (gone > 0) {
                Files.deleteIfExists(root.resolve(RangeDirectory.WAITING));
                CheckpointStage.deleteTree(root.resolve("group-1"));
            }
            if (gone > 1) {
                Files.delete(root.resolve(RangeDirectory.RECORD));
            }
            String same = "The same request goes on";
            refused(same, () -> joining.open(NO_HOOK));
            refused(same, () -> RangeDirectory.found(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
            refused(same, () -> RangeDirectory.prepareToBeNamed(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
            assertTrue(RangeDirectory.finishDeletion(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
            try (var names = Files.list(root)) {
                assertEquals(List.of(root.resolve(RangeDirectory.LOCK_FILE)), names.toList());
            }
            assertFalse(RangeDirectory.finishDeletion(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
            refused("has no voter", () -> joining.open(NO_HOOK));
            try (var fresh = RangeDirectory.prepareToBeNamed(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK)) {
                assertNotEquals(joining.id, fresh.held().voterId());
            }
        }
    }

    /** The voter joined on another way while the copy came. It must not appear then, and one that is unreadable goes. */
    @Test
    void aCopyThatComesTooLateOrCannotBeRead() throws Exception {
        try (var joining = joining(Kind.PREPARED)) {
            try (var range = joining.open(NO_HOOK)) {
                range.copy(null, "a", (identity, stage, max, known) -> firstGroup(joining, identity, stage));
                assertThrows(java.nio.file.AccessDeniedException.class, () -> range.copy(null, "a",
                        (identity, stage, max, known) -> {
                            throw new java.nio.file.AccessDeniedException("a file");
                        }));
                assertNull(range.copied());
                assertEquals(List.of(), copies(joining.root));
                range.copy(null, "a", (identity, stage, max, known) -> firstGroup(joining, identity, stage));
                // The manifest cannot be read: a directory is in its place.
                Path manifest = range.copied().directory().resolve(CheckpointStage.MANIFEST);
                Files.delete(manifest);
                Files.createDirectory(manifest);
            }
            try (var range = joining.open(NO_HOOK)) {
                assertNull(range.copied());
                refused("while it copied", () -> range.copy(null, "a", (identity, stage, max, known) -> {
                    joining.follow(range);
                    return firstGroup(joining, identity, stage);
                }));
                assertNull(range.copied());
                assertEquals(List.of(), copies(joining.root));
                joining.requireJoined(range);
            }
        }
    }

    /** It costs its space, and nothing more: the voter opens, copies again and joins. */
    @Test
    void aCopyThatCannotBeDeletedIsLeftBehind() throws Exception {
        try (var joining = joining(Kind.PREPARED)) {
            try (var range = joining.open(NO_HOOK)) {
                range.copy(null, "a", (identity, stage, max, known) -> firstGroup(joining, identity, stage));
                lock(range);
                assertThrows(java.nio.file.AccessDeniedException.class, () -> range.copy(null, "a",
                        (identity, stage, max, known) -> {
                            throw new java.nio.file.AccessDeniedException("a file");
                        }));
                assertNull(range.copied());
                range.copy(null, "a", (identity, stage, max, known) -> firstGroup(joining, identity, stage));
                lock(range);
                Path manifest = range.copied().directory().resolve(CheckpointStage.MANIFEST);
                Files.delete(manifest);
                Files.createDirectory(manifest);
            }
            for (int start = 0; start < 2; start++) {
                try (var range = joining.open(NO_HOOK)) {
                    assertNull(range.copied());
                    assertEquals(List.of(), copies(joining.root));
                    assertEquals(2, useless(joining.root).size());
                }
            }
            try (var range = joining.open(NO_HOOK)) {
                joining.follow(range);
                joining.requireJoined(range);
            }
            for (Path directory : useless(joining.root)) {
                assertTrue(directory.resolve(CheckpointStage.DATA).toFile().setWritable(true));
            }
            joining.open(NO_HOOK).close();
            assertEquals(List.of(), useless(joining.root));
        }
    }

    /** Nothing in the copy's data can be deleted from now on. */
    private static void lock(RangeDirectory range) {
        assertTrue(range.copied().directory().resolve(CheckpointStage.DATA).toFile().setWritable(false));
    }

    private static List<Path> useless(Path root) throws IOException {
        try (var files = Files.list(root)) {
            return files.filter(file -> file.getFileName().toString().startsWith("useless-")).toList();
        }
    }

    /** A copy in advance is no state to begin with. It outlives a restart, and goes when the voter has joined. */
    @Test
    void aCopyInAdvanceIsKnownWhenTheVoterJoins() throws Exception {
        try (var joining = joining(Kind.PREPARED)) {
            final CheckpointManifest manifest;
            try (var range = joining.open(NO_HOOK)) {
                assertNull(range.copied());
                assertThrows(StorageErrors.TransferFailed.class, () -> range.copy(null, "a", (identity, stage, max, known) -> {
                    Files.createDirectory(stage);
                    throw new StorageErrors.TransferFailed("gone", null);
                }));
                assertNull(range.copied());
                range.copy(null, "a", (identity, stage, max, known) -> {
                    assertEquals(CheckpointFetcher.Known.NOTHING, known);
                    assertEquals(LocalCheckpoints.identity(FIRST, CLUSTER, OWNERSHIP), identity);
                    return firstGroup(joining, identity, stage);
                });
                manifest = range.copied().manifest();
                assertEquals(List.of("copied-1-1-a"), copies(joining.root));
                assertEquals(new RangeDirectory.Held(joining.id, null, false, 0), range.held(), "it is in no group");
                // One that fails leaves the earlier one.
                assertThrows(StorageErrors.TransferFailed.class, () -> range.copy(null, "a", (identity, stage, max, known) -> {
                    assertEquals(manifest.files(), known.files());
                    throw new StorageErrors.TransferFailed("gone", null);
                }));
                assertEquals(1, range.copied().serial());
                range.copy(null, "node-b", (identity, stage, max, known) -> firstGroup(joining, identity, stage));
                assertEquals(List.of("copied-1-2-node-b"), copies(joining.root));
                // What it was named for later is its own group's state, never this one.
                refused("needs no copy", () -> range.copy(new Succession(THIRD, THIRD, SECOND, 2, joining.step.voters(), "b"),
                        "a", (identity, stage, max, known) -> fail()));
            }
            try (var range = joining.open(NO_HOOK)) {
                assertEquals(new RangeDirectory.Copy(1, 2, "node-b", joining.root.toAbsolutePath()
                        .resolve("copied-1-2-node-b"), manifest), range.copied());
                range.follow(joining.step, (identity, stage, max, known) -> {
                    assertEquals(manifest.files(), known.files());
                    assertTrue(Files.exists(known.data().resolve(manifest.files().getFirst().name())));
                    return joining.fetch(identity, stage, max, known);
                });
                joining.requireJoined(range);
                assertNull(range.copied());
                assertEquals(List.of(), copies(joining.root));
                refused("needs no copy", () -> range.copy(null, "a", (identity, stage, max, known) -> fail()));
                refused("needs no copy", () -> range.copy(joining.step, "a", (identity, stage, max, known) -> fail()));
            }
        }
    }

    /** What a stop can leave, and what a disk can do to a copy that nothing reads for a long time. */
    @Test
    void aCopyThatIsOfNoUseIsRemoved() throws Exception {
        try (var joining = joining(Kind.PREPARED)) {
            try (var range = joining.open(step -> {
                if (step == RangeDirectory.Step.COPIED) {
                    throw new IOException("stop");
                }
            })) {
                assertEquals("stop", assertThrows(IOException.class, () -> range.copy(null, "a",
                        (identity, stage, max, known) -> firstGroup(joining, identity, stage))).getMessage());
            }
            try (var range = joining.open(NO_HOOK)) {
                assertEquals(1, range.copied().serial(), "it was whole");
            }
            // A stop before the older one was deleted, and one in the middle of a copy.
            Path one = joining.root.resolve("copied-1-1-a");
            Path two = joining.root.resolve("copied-1-2-a");
            Files.createDirectory(two);
            Files.copy(one.resolve(CheckpointStage.MANIFEST), two.resolve(CheckpointStage.MANIFEST));
            Files.createDirectory(joining.root.resolve("copying"));
            try (var range = joining.open(NO_HOOK)) {
                assertEquals(2, range.copied().serial());
                assertEquals(List.of("copied-1-2-a"), copies(joining.root));
                refused("damaged", () -> range.follow(joining.step, (identity, stage, max, known) -> {
                    throw new CheckpointFetcher.KnownDamaged(new IOException("damaged"));
                }));
                assertNull(range.copied(), "the next try takes every file");
                assertEquals(List.of(), copies(joining.root));
                range.copy(null, "a", (identity, stage, max, known) -> firstGroup(joining, identity, stage));
            }
            byte[] manifest = Files.readAllBytes(one.resolve(CheckpointStage.MANIFEST));
            manifest[manifest.length / 2] ^= 1;
            Files.write(one.resolve(CheckpointStage.MANIFEST), manifest);
            try (var range = joining.open(NO_HOOK)) {
                assertNull(range.copied());
                assertEquals(List.of(), copies(joining.root));
                joining.follow(range);
                joining.requireJoined(range);
            }
        }
    }

    /** Until the state is here and whole the voter is what it was. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void aSourceThatFailsChangesNothing(Kind kind) throws Exception {
        try (var joining = joining(kind)) {
            var before = files(joining.root);
            before.remove("");
            try (var range = joining.open(NO_HOOK)) {
                var held = range.held();
                assertEquals("gone", assertThrows(StorageErrors.TransferFailed.class, () -> range.follow(joining.step,
                        (identity, stage, maxBytes, known) -> {
                            throw new StorageErrors.TransferFailed("gone", null);
                        })).getMessage());
                refused("", () -> range.follow(joining.step, (identity, stage, maxBytes, known) -> {
                    // The state of the group that ended.
                    return joining.fetch(LocalCheckpoints.identity(FIRST, CLUSTER, OWNERSHIP), stage, maxBytes, known);
                }));
                assertEquals(held, range.held());
            }
            try (var range = joining.open(NO_HOOK)) {
                var after = files(joining.root);
                after.remove("");
                assertEquals(before, after);
                joining.follow(range);
                joining.requireJoined(range);
            }
        }
    }

    @Test
    void onlyAStepThatNamesTheVoterIsFollowed() throws Exception {
        try (var joining = joining(Kind.PREPARED); var range = joining.open(NO_HOOK)) {
            var voters = joining.step.voters();
            var another = List.of(voters.get(0), voters.get(1), new Succession.Voter("d", SuccessorDirectoryTest.id(9),
                    voters.get(2).address()));
            var step = new Succession(RANGE, RANGE, SECOND, 2, another, "b");
            refused("cannot follow", () -> range.follow(step, joining::fetch));
            assertFalse(range.goesOn(step));

            // It heard of the later step first.
            var third = new Succession(RANGE, SECOND, THIRD, 3, voters, "b");
            range.hear(third);
            range.hear(joining.step);
            assertEquals(third, range.newest());
            joining.follow(range);
            assertEquals(third, range.newest());
            refused("cannot follow", () -> range.follow(joining.step, joining::fetch));
        }
    }

    /** Which groups a voter joins, by what the others say of the group that their own voter is in. */
    @Test
    void anOfferIsTakenIfTheRangeOrThatGroupNeedsTheVoter() throws Exception {
        try (var joining = joining(Kind.PREPARED); var range = joining.open(NO_HOOK)) {
            var second = joining.step;
            var voters = second.voters();
            var named = new Succession(RANGE, SECOND, THIRD, 3, voters, "b");
            var another = new Succession(RANGE, SECOND, THIRD, 3, List.of(voters.get(0), voters.get(1),
                    new Succession.Voter("e", SuccessorDirectoryTest.id(9), voters.get(2).address())), "b");
            var nothing = new NewestGroup.Answer(second, null, false);
            assertEquals(List.of(), range.offers(List.of(nothing)), "nobody has begun");
            range.hear(second);
            assertEquals(List.of(), range.offers(List.of(nothing)));
            assertEquals(List.of(second), range.offers(List.of(nothing, new NewestGroup.Answer(second, second, false))));

            // The newest group does not name it. The one before may still need it, unless that one is known to have ended.
            range.hear(another);
            assertEquals(List.of(second), range.offers(List.of(new NewestGroup.Answer(another, second, false))));
            assertEquals(List.of(), range.offers(List.of(new NewestGroup.Answer(another, second, true),
                    new NewestGroup.Answer(another, another, false))));
        }
    }

    /** The newest group that is offered comes first, and an earlier one if it names the voter too. */
    @Test
    void theOffersFollowWhereTheVoterIs() throws Exception {
        try (var joining = joining(Kind.PREPARED); var range = joining.open(NO_HOOK)) {
            var second = joining.step;
            var third = new Succession(RANGE, SECOND, THIRD, 3, second.voters(), "b");
            range.hear(third);
            range.hear(second);
            assertEquals(List.of(second, third), List.copyOf(range.heard()), "it asks the voters of both");
            var ended = new NewestGroup.Answer(third, second, true);
            assertEquals(List.of(second), range.offers(List.of(ended)));
            assertEquals(List.of(third, second), range.offers(List.of(ended, new NewestGroup.Answer(third, third, false))));
            assertEquals(new NewestGroup.Answer(third, null, false, 0, 0), range.answer());
            // The end of the group before says nothing about the one that the voter joins.
            range.ended(second);
            joining.follow(range);
            assertEquals(new NewestGroup.Answer(third, null, false, 0, 2), range.answer(), "nothing runs here yet");
            range.serves(2);
            assertEquals(new NewestGroup.Answer(third, second, false), range.answer());
            assertEquals(List.of(), range.offers(List.of(ended)));
            range.ended(third);
            assertEquals(ended, range.answer());
            assertEquals(List.of(third), List.copyOf(range.heard()));
        }
    }

    /** For whom a voter waits before it leaves a group that has ended. */
    @Test
    void whoOnlyHeardOfTheStepStillNeedsTheGroup() throws Exception {
        try (var joining = joining(Kind.PREPARED)) {
            var second = joining.step;
            var third = new Succession(RANGE, SECOND, THIRD, 3, second.voters(), "b");
            assertFalse(new NewestGroup.Answer(null, null, false).isDoneBefore(second));
            assertFalse(new NewestGroup.Answer(second, null, false).isDoneBefore(second), "it has only heard of it");
            assertTrue(new NewestGroup.Answer(second, null, true).isDoneBefore(second), "its group told it");
            assertTrue(new NewestGroup.Answer(second, second, false).isDoneBefore(second), "it has begun in the next one");
            assertFalse(new NewestGroup.Answer(third, second, false).isDoneBefore(third));
            assertTrue(new NewestGroup.Answer(second, null, false, 0, 2).isDoneBefore(second), "it cannot start there yet");
            assertFalse(new NewestGroup.Answer(second, null, false, 0, 0).isDoneBefore(second), "it waits to be named");
            assertFalse(new NewestGroup.Answer(third, null, true).isDoneBefore(third), "it knows the end of the first");
            assertTrue(new NewestGroup.Answer(third, second, true).isDoneBefore(third));
        }
    }

    /** A voter is prepared once, and it is no first voter. A first voter is not prepared. */
    @Test
    void preparingAndFoundingExcludeEachOther() throws Exception {
        Path root = directory.resolve("range");
        var node = RaftPeerId.valueOf("b");
        refused("has no voter", () -> RangeDirectory.open(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
        ByteString id;
        try (var range = RangeDirectory.prepareToBeNamed(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK)) {
            id = range.held().voterId();
            assertEquals(new RangeDirectory.Held(id, null, false, 0), range.held());
            refused("is in no founding", range::requireNotBegun);
            refused("is in no founding", range::abandon);
        }
        try (var range = RangeDirectory.prepareToBeNamed(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK)) {
            assertEquals(id, range.held().voterId(), "the same voter");
        }
        refused("was prepared to replace", () -> RangeDirectory.found(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
        Path file = root.resolve(RangeDirectory.WAITING);
        byte[] whole = Files.readAllBytes(file);
        byte[] damaged = whole.clone();
        damaged[6] ^= 1;
        Files.write(file, damaged);
        refused("is damaged", () -> RangeDirectory.open(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
        Files.write(file, whole);

        // A stop between the two files: nobody has heard of that voter yet.
        Files.delete(root.resolve(RangeDirectory.RECORD));
        refused("is missing", () -> RangeDirectory.open(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
        try (var range = RangeDirectory.prepareToBeNamed(root, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK)) {
            assertNotEquals(id, range.held().voterId());
        }

        Path first = directory.resolve("first");
        RangeDirectory.found(first, node, FIRST, CLUSTER, OWNERSHIP, NO_HOOK).close();
        refused("has or had a voter", () -> RangeDirectory.prepareToBeNamed(first, node, FIRST, CLUSTER, OWNERSHIP,
                NO_HOOK));
        // The voter that served in a group whose directory and record are here.
        try (var voter = new SuccessorDirectoryTest.Voter(directory.resolve("a"))) {
            refused("has or had a voter", () -> RangeDirectory.prepareToBeNamed(voter.root, SuccessorDirectoryTest.LOCAL,
                    FIRST, CLUSTER, OWNERSHIP, NO_HOOK));
            Files.delete(voter.root.resolve(RangeDirectory.RECORD));
            refused("is missing", () -> RangeDirectory.prepareToBeNamed(voter.root, SuccessorDirectoryTest.LOCAL, FIRST,
                    CLUSTER, OWNERSHIP, NO_HOOK));
        }
    }
}
