package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.RangeDirectory.Step;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.statemachine.TransactionContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** ADR 0016 decision 6: the mark that keeps a voter down, and what leads to it. */
class MismatchMarkTest {
    private static final String NEXT = "next";

    @TempDir
    Path directory;

    @AfterEach
    void sameVersionAgain() {
        SoftwareVersion.pretended = null;
    }

    private Path root() {
        return directory.resolve("range");
    }

    private Path file() {
        return root().resolve(MismatchMark.FILE);
    }

    private static RangeDirectory open(Path root, RangeDirectory.Hook hook) throws IOException {
        return RangeDirectory.open(root, SuccessorDirectoryTest.LOCAL, SuccessorDirectoryTest.FIRST,
                SuccessorDirectoryTest.CLUSTER, SuccessorDirectoryTest.OWNERSHIP, hook);
    }

    private RangeDirectory open() throws IOException {
        return open(root(), step -> {});
    }

    private static RangeDirectory.Hook failingAt(Step at, IOException failure) {
        return step -> {
            if (step == at) {
                throw failure;
            }
        };
    }

    @Test
    void theVersionComesFromTheBuild() {
        assertTrue(SoftwareVersion.BUILT.matches("[0-9]+\\.[0-9]+\\.[0-9]+.*"), SoftwareVersion.BUILT);
    }

    @Test
    void theSameVersionStaysDownAndAnotherOneStarts() throws Exception {
        new SuccessorDirectoryTest.Voter(root()).close();
        try (var range = open()) {
            assertNull(range.staysDown());
            assertNull(range.mark());
            range.keepDown(1, 4, 9, "Because.");
            assertTrue(range.staysDown().contains("the entry 9 of the group 1"), range.staysDown());
        }
        for (int again = 0; again < 2; again++) {
            try (var range = open()) {
                assertTrue(range.staysDown().endsWith("Because."), range.staysDown());
                assertEquals(new MismatchMark(1, 4, 9, SoftwareVersion.BUILT, "Because."), range.mark());
                range.passed(1, 100);
                assertNotNull(range.mark(), "a newer image alone does not end it");
            }
        }
        SoftwareVersion.pretended = NEXT;
        try (var range = open()) {
            assertNull(range.staysDown());
            assertNotNull(range.mark());
            range.passed(1, 8);
            assertNotNull(range.mark(), "the image ends before the command");
        }
        SoftwareVersion.pretended = null;
        try (var range = open()) {
            assertNotNull(range.staysDown(), "back to the old version before there was an image");
        }
        SoftwareVersion.pretended = NEXT;
        try (var range = open()) {
            range.passed(1, 9);
            assertNull(range.mark());
        }
        SoftwareVersion.pretended = null;
        try (var range = open()) {
            assertNull(range.staysDown());
        }
        assertFalse(Files.exists(file()));
    }

    @Test
    void anotherVersionThatMeetsTheCommandAgainWritesItsOwnMark() throws Exception {
        new SuccessorDirectoryTest.Voter(root()).close();
        try (var range = open()) {
            range.keepDown(1, 4, 9, "First.");
        }
        SoftwareVersion.pretended = NEXT;
        try (var range = open()) {
            range.keepDown(1, 4, 9, "Second.");
            range.passed(1, 100);
            assertEquals(NEXT, range.mark().version(), "its own mark is not removed");
        }
        try (var range = open()) {
            assertTrue(range.staysDown().endsWith("Second."), range.staysDown());
        }
    }

    @Test
    void anImageOfALaterGroupHoldsWhatTheCommandDid() {
        var mark = new MismatchMark(2, 4, 9, "v", "");
        assertFalse(mark.isCoveredBy(1, 100));
        assertFalse(mark.isCoveredBy(2, 8));
        assertTrue(mark.isCoveredBy(2, 9));
        assertTrue(mark.isCoveredBy(3, 1));
    }

    /** Every changed or missing byte: nothing says which version refused what, so no version starts. */
    @Test
    void aDamagedMarkKeepsEveryVersionDown() throws Exception {
        new SuccessorDirectoryTest.Voter(root()).close();
        try (var range = open()) {
            range.keepDown(1, 4, 9, "Because.");
        }
        byte[] good = Files.readAllBytes(file());
        SoftwareVersion.pretended = NEXT;
        var damaged = new ArrayList<byte[]>();
        for (int i = 0; i < good.length; i++) {
            byte[] changed = good.clone();
            changed[i] ^= 1;
            damaged.add(changed);
            damaged.add(java.util.Arrays.copyOf(good, i));
        }
        damaged.add(java.util.Arrays.copyOf(good, good.length + 1));
        for (byte[] bytes : damaged) {
            Files.write(file(), bytes);
            try (var range = open()) {
                assertNotNull(range.staysDown());
                range.passed(1, 100);
            }
            assertTrue(java.util.Arrays.equals(bytes, Files.readAllBytes(file())), "it is evidence");
        }
        Files.write(file(), good);
        try (var range = open()) {
            assertNull(range.staysDown());
        }
    }

    /** A kill at each step of writing. In this process the voter stays down in any case. */
    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"STOPPING", "STOPPED"})
    void aStopWhileItIsWritten(Step last) throws Exception {
        new SuccessorDirectoryTest.Voter(root()).close();
        try (var range = open(root(), failingAt(last, new IOException("killed")))) {
            assertThrows(IOException.class, () -> range.keepDown(1, 4, 9, "Because."));
            assertNotNull(range.staysDown());
        }
        // What a stop in the middle of the write leaves.
        Files.write(root().resolve(MismatchMark.FILE + ".tmp"), new byte[] {1, 2, 3});
        try (var range = open()) {
            assertEquals(last == Step.STOPPED, range.staysDown() != null);
            // The voter that starts meets the command again.
            range.keepDown(1, 4, 9, "Because.");
        }
        try (var range = open()) {
            assertNotNull(range.staysDown());
        }
    }

    /** Nothing that goes wrong with the mark lets the voter start again in this process. */
    @Test
    void aMarkThatCannotBeMadeKeepsTheVoterDownToo() throws Exception {
        new SuccessorDirectoryTest.Voter(root()).close();
        SoftwareVersion.pretended = "v".repeat(MismatchMark.MAX_VERSION_BYTES + 1);
        try (var range = open()) {
            assertThrows(IllegalArgumentException.class, () -> range.keepDown(1, 4, 9, "Because."));
            assertTrue(range.staysDown().endsWith("Because."));
        }
        assertFalse(Files.exists(file()));
    }

    @Test
    void anOperatorMayHaveRemovedIt() throws Exception {
        new SuccessorDirectoryTest.Voter(root()).close();
        try (var range = open()) {
            range.keepDown(1, 4, 9, "Because.");
        }
        SoftwareVersion.pretended = NEXT;
        try (var range = open()) {
            Files.delete(file());
            range.passed(1, 9);
            assertNull(range.mark());
        }
    }

    @Test
    void aStopAfterItWasRemoved() throws Exception {
        new SuccessorDirectoryTest.Voter(root()).close();
        try (var range = open()) {
            range.keepDown(1, 4, 9, "Because.");
        }
        SoftwareVersion.pretended = NEXT;
        try (var range = open(root(), failingAt(Step.CLEARED, new IOException("killed")))) {
            assertThrows(IOException.class, () -> range.passed(1, 9));
        }
        SoftwareVersion.pretended = null;
        try (var range = open()) {
            assertNull(range.staysDown());
        }
    }

    /** The mark belongs to the voter and not to the group, so it holds when the range goes on with this voter. */
    @Test
    void itHoldsInTheNextGroupAndGoesWithTheVoter() throws Exception {
        try (var voter = new SuccessorDirectoryTest.Voter(root()); var range = voter.open(step -> {})) {
            range.keepDown(1, 4, 2, "Because.");
            voter.succeed(range);
            assertEquals(2, range.membership().number());
        }
        try (var range = open()) {
            assertEquals(2, range.membership().number());
            assertNotNull(range.staysDown());
            range.delete();
        }
        try (var left = Files.list(root())) {
            assertEquals(List.of(RangeDirectory.LOCK_FILE), left.map(file -> file.getFileName().toString()).toList());
        }
        try (var fresh = RangeDirectory.prepareToBeNamed(root(), SuccessorDirectoryTest.LOCAL, SuccessorDirectoryTest.FIRST,
                SuccessorDirectoryTest.CLUSTER, SuccessorDirectoryTest.OWNERSHIP, step -> {})) {
            assertNull(fresh.staysDown());
        }
    }

    /** What a voter does when it applies: {@code marks}, {@code retires} and {@code stops} are the order of events. */
    private final class Applying implements AutoCloseable {
        final List<String> events = new ArrayList<>();
        final RatisPointStateMachine machine;
        final Ownership own = new Ownership(1, ByteString.copyFrom(new byte[32]), SuccessorDirectoryTest.RANGE,
                ByteString.copyFrom(new byte[] {0, 1}), null, 1);
        private long index;

        Applying(IOException whileMarking) throws IOException {
            machine = new RatisPointStateMachine(RocksPointStore.create(directory.resolve("store"),
                    SuccessorDirectoryTest.CLUSTER), SuccessorDirectoryTest.FIRST, SuccessorDirectoryTest.CLUSTER);
            machine.useOwnership(own, new Membership(SuccessorDirectoryTest.RANGE, SuccessorDirectoryTest.RANGE, 1,
                    java.util.Map.of()));
            machine.useFailStop(new FailStop() {
                @Override
                public void stop(String reason, Throwable cause) {
                    events.add("process stops");
                }

                @Override
                public void retire(String reason, Throwable cause) {
                    events.add("voter stops");
                }
            });
            machine.onMismatch((group, term, at, reason) -> {
                events.add("mark " + group + ":" + term + ":" + at);
                if (whileMarking != null) {
                    throw whileMarking;
                }
            });
            machine.notifyTermIndexUpdated(1, 0);
            apply(new PointCommand.Bootstrap(SuccessorDirectoryTest.CLUSTER, 100));
            apply(new PointCommand.Define(DefinitionsTest.ORDERS));
            apply(new PointCommand.Get(DefinitionsTest.ORDERS.stored(ByteString.copyFromUtf8("n"))));
            assertEquals(List.of(), events);
        }

        void apply(PointCommand command) {
            apply(index + 1, PointCommandCodec.encode(command, own));
        }

        void apply(long at, ByteString command) {
            var data = org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(command.asReadOnlyByteBuffer());
            var entry = LogEntryProto.newBuilder().setTerm(1).setIndex(at)
                    .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(data)).build();
            machine.applyTransaction(TransactionContext.newBuilder().setStateMachine(machine)
                    .setServerRole(RaftPeerRole.FOLLOWER).setLogEntry(entry).build()).join();
            index = at;
        }

        @Override
        public void close() throws IOException {
            machine.close();
        }
    }

    private static PointCommand unknown() {
        return new PointCommand.Get(DefinitionsTest.ordered(3, 3).stored(ByteString.copyFromUtf8("n")));
    }

    @Test
    void theMarkIsWrittenBeforeTheVoterStopsAndTheProcessGoesOn() throws Exception {
        try (var voter = new Applying(null)) {
            assertThrows(CompletionException.class, () -> voter.apply(unknown()));
            assertEquals(List.of("mark 1:1:4", "voter stops"), voter.events);
            assertEquals(3, voter.machine.getLastAppliedTermIndex().getIndex());
            assertThrows(CompletionException.class, () -> voter.apply(unknown()));
            assertEquals(2, voter.events.size(), "it takes nothing more");
        }
    }

    @Test
    void withAFullDiskTheVoterStopsAndAnIoErrorStopsTheProcess() throws Exception {
        try (var voter = new Applying(new IOException(StorageErrors.ENOSPC))) {
            assertThrows(CompletionException.class, () -> voter.apply(unknown()));
            assertEquals(List.of("mark 1:1:4", "voter stops"), voter.events);
        }
        CheckpointStage.deleteTree(directory.resolve("store"));
        try (var voter = new Applying(new IOException("Input/output error"))) {
            assertThrows(CompletionException.class, () -> voter.apply(unknown()));
            assertEquals(List.of("mark 1:1:4", "process stops"), voter.events);
        }
    }

    /** ADR 0008 decision 1 stays as it is for everything else that can be wrong with a committed command. */
    @ParameterizedTest
    @ValueSource(strings = {"unknown command", "cut", "other map", "no stamp", "other group's number", "gap", "bootstrap",
            "no host"})
    void everythingElseStopsTheProcess(String wrong) throws Exception {
        try (var voter = new Applying(null)) {
            var own = voter.own;
            var good = PointCommandCodec.encode(new PointCommand.Get(DefinitionsTest.ORDERS.stored(
                    ByteString.copyFromUtf8("n"))), own);
            byte[] bytes = good.toByteArray();
            long at = 4;
            switch (wrong) {
                case "unknown command" -> bytes[5] = 99;
                case "cut" -> bytes = java.util.Arrays.copyOf(bytes, bytes.length - 1);
                case "other map" -> bytes[bytes.length / 2] ^= 1;
                case "no stamp" -> bytes = PointCommandCodec.encode(unknown()).toByteArray();
                case "other group's number" -> bytes = PointCommandCodec.encode(new PointCommand.Get(
                        DefinitionsTest.ORDERS.stored(ByteString.copyFromUtf8("a"))), new Ownership(1, own.mapDigest(),
                                own.rangeId(), own.lower(), null, 0)).toByteArray();
                case "gap" -> {
                    at = 5;
                    bytes = PointCommandCodec.encode(unknown(), own).toByteArray();
                }
                case "bootstrap" -> bytes = PointCommandCodec.encode(new PointCommand.Bootstrap(
                        ByteString.copyFrom(new byte[15]).concat(ByteString.copyFrom(new byte[] {1})), 100), own)
                        .toByteArray();
                case "no host" -> voter.machine.onMismatch(null);
                default -> throw new AssertionError(wrong);
            }
            var command = wrong.equals("no host") ? PointCommandCodec.encode(unknown(), own) : ByteString.copyFrom(bytes);
            long index = at;
            assertThrows(CompletionException.class, () -> voter.apply(index, command));
            assertEquals(List.of("process stops"), voter.events);
        }
    }
}
