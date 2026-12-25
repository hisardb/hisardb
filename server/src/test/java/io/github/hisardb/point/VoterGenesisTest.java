package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VoterGenesisTest {
    private static final ByteString INCARNATION = ByteString.copyFromUtf8("incarnation12345");
    private static final ByteString OTHER_INCARNATION = ByteString.copyFromUtf8("incarnation12346");
    private static final RaftPeerId LOCAL = RaftPeerId.valueOf("local");
    private static final RaftPeerId OTHER = RaftPeerId.valueOf("other");
    private static final RaftPeer LOCAL_PEER = peer(LOCAL, "127.0.0.1:11101");
    private static final RaftPeer OTHER_PEER = peer(OTHER, "127.0.0.1:11102");

    @Test
    void requiresExactIdentityAndFixedConfiguration(@TempDir Path directory) throws Exception {
        Path voter = directory.resolve("voter");
        var groupId = RaftGroupId.randomId();
        RaftGroup group = RaftGroup.valueOf(groupId, LOCAL_PEER, OTHER_PEER);
        try (var owner = VoterGenesis.create(voter, LOCAL, group, INCARNATION)) {
            assertThrows(FileAlreadyExistsException.class,
                    () -> VoterGenesis.create(voter, LOCAL, group, INCARNATION));
        }

        assertThrows(IOException.class, () -> VoterGenesis.open(voter, OTHER, group, INCARNATION));
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, group, OTHER_INCARNATION));
        RaftGroup differentGroup = RaftGroup.valueOf(RaftGroupId.randomId(), LOCAL_PEER, OTHER_PEER);
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, differentGroup, INCARNATION));
        RaftGroup changedAddress = RaftGroup.valueOf(groupId, LOCAL_PEER, peer(OTHER, "127.0.0.1:11103"));
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, changedAddress, INCARNATION));
        RaftGroup removedPeer = RaftGroup.valueOf(groupId, LOCAL_PEER);
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, removedPeer, INCARNATION));

        try (var owner = VoterGenesis.open(voter, LOCAL,
                RaftGroup.valueOf(groupId, List.of(OTHER_PEER, LOCAL_PEER)), INCARNATION)) {
            assertTrue(Files.isRegularFile(voter.resolve("voter-genesis")));
        }
    }

    @Test
    void aVoterKeepsItsRangeForGood(@TempDir Path directory) throws Exception {
        var groupId = RaftGroupId.randomId();
        var group = RaftGroup.valueOf(groupId, LOCAL_PEER, OTHER_PEER);
        var digest = ByteString.copyFrom(new byte[32]);
        var range = new Ownership(1, digest, groupId.getUuid(), ByteString.copyFromUtf8("a"),
                ByteString.copyFromUtf8("m"));
        Path mapped = directory.resolve("mapped");
        VoterGenesis.create(mapped, LOCAL, group, INCARNATION, range).close();
        VoterGenesis.open(mapped, LOCAL, group, INCARNATION, range).close();
        for (var other : new Ownership[] {null, new Ownership(2, digest, range.rangeId(), range.lower(), range.upper()),
                new Ownership(1, digest.substring(1).concat(ByteString.copyFrom(new byte[] {1})), range.rangeId(),
                        range.lower(), range.upper()),
                new Ownership(1, digest, range.rangeId(), ByteString.copyFromUtf8("b"), range.upper()),
                new Ownership(1, digest, range.rangeId(), range.lower(), null)}) {
            assertThrows(StorageErrors.CheckFailed.class,
                    () -> VoterGenesis.open(mapped, LOCAL, group, INCARNATION, other), () -> "" + other);
        }
        var foreign = new Ownership(1, digest, java.util.UUID.randomUUID(), range.lower(), range.upper());
        assertThrows(StorageErrors.CheckFailed.class, () -> VoterGenesis.open(mapped, LOCAL, group, INCARNATION, foreign));
        assertThrows(IllegalArgumentException.class, () -> VoterGenesis.create(directory.resolve("foreign"), LOCAL, group,
                INCARNATION, foreign), "only a step makes a group with an ID of its own");

        // A voter of M1 does not get a range later either.
        Path plain = directory.resolve("plain");
        VoterGenesis.create(plain, LOCAL, group, INCARNATION).close();
        assertThrows(StorageErrors.CheckFailed.class, () -> VoterGenesis.open(plain, LOCAL, group, INCARNATION, range));
    }

    @Test
    void rejectsCorruptedOrMissingGenesisWithoutReplacingIt(@TempDir Path directory) throws Exception {
        Path voter = directory.resolve("voter");
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), LOCAL_PEER);
        try (var owner = VoterGenesis.create(voter, LOCAL, group, INCARNATION)) {
            assertTrue(Files.isRegularFile(voter.resolve("voter.lock")));
        }

        Path manifest = voter.resolve("voter-genesis");
        byte[] corrupted = Files.readAllBytes(manifest);
        corrupted[Integer.BYTES + Integer.BYTES - 1] ^= 1;
        Files.write(manifest, corrupted);
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, group, INCARNATION));
        Files.delete(manifest);
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, group, INCARNATION));
    }

    @Test
    void rejectsAbsentLockInsteadOfCreatingItOnRestart(@TempDir Path directory) throws Exception {
        Path voter = directory.resolve("voter");
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), LOCAL_PEER);
        try (var owner = VoterGenesis.create(voter, LOCAL, group, INCARNATION)) {
            assertTrue(Files.isRegularFile(voter.resolve("voter-genesis")));
        }
        Path lock = voter.resolve("voter.lock");
        Files.delete(lock);
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, group, INCARNATION));
        assertTrue(Files.notExists(lock));
    }

    @Test
    void rejectsSymlinkManifestAndLock(@TempDir Path directory) throws Exception {
        Path voter = directory.resolve("voter");
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), LOCAL_PEER);
        try (var owner = VoterGenesis.create(voter, LOCAL, group, INCARNATION)) {
            assertTrue(Files.isRegularFile(voter.resolve("voter-genesis")));
        }
        Path manifest = voter.resolve("voter-genesis");
        Path original = Files.move(manifest, directory.resolve("original-manifest"));
        Files.createSymbolicLink(manifest, original);
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, group, INCARNATION));
        Files.delete(manifest);
        Files.move(original, manifest);

        Path lock = voter.resolve("voter.lock");
        Path originalLock = Files.move(lock, directory.resolve("original-lock"));
        Files.createSymbolicLink(lock, originalLock);
        assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, group, INCARNATION));
    }

    @Test
    void excludesOtherChannelsInThisProcessAndOtherProcesses(@TempDir Path directory) throws Exception {
        Path voter = directory.resolve("voter");
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), LOCAL_PEER);
        Path lock = voter.resolve("voter.lock");
        try (var owner = VoterGenesis.create(voter, LOCAL, group, INCARNATION)) {
            assertThrows(IOException.class, () -> VoterGenesis.open(voter, LOCAL, group, INCARNATION));

            Path alias = Files.createDirectory(directory.resolve("alias"));
            Files.createLink(alias.resolve("voter.lock"), lock);
            Files.createLink(alias.resolve("voter-genesis"), voter.resolve("voter-genesis"));
            assertThrows(IOException.class, () -> VoterGenesis.open(alias, LOCAL, group, INCARNATION));
            assertEquals(2, probeOtherProcess(lock), "failed same-process opens must not release the OS lock");
        }

        assertEquals(0, probeOtherProcess(lock));
        try (var owner = VoterGenesis.open(voter, LOCAL, group, INCARNATION)) {
            assertEquals(2, probeOtherProcess(lock));
        }
    }


    /** Java closes a channel that nothing refers to, and its lock goes with it. */
    @Test
    void anOwnerThatWasNeverClosedKeepsItsLock(@TempDir Path directory) throws Exception {
        Path voter = directory.resolve("voter");
        var collected = new java.lang.ref.WeakReference<>(new Object());
        VoterGenesis.create(voter, LOCAL, RaftGroup.valueOf(RaftGroupId.randomId(), LOCAL_PEER), INCARNATION);
        while (collected.get() != null) {
            System.gc();
        }
        // The cleaner closes the file on a thread of its own.
        for (int i = 0; i < 5; i++) {
            System.gc();
            Thread.sleep(50);
        }
        assertEquals(2, probeOtherProcess(voter.resolve("voter.lock")));
    }

    /** 2 if another process cannot take the lock, 0 if it can. */
    static int probeOtherProcess(Path lock) throws Exception {
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        var process = new ProcessBuilder(java.toString(), "-cp", System.getProperty("java.class.path"),
                LockProbe.class.getName(), lock.toString()).redirectErrorStream(true).start();
        try {
            assertTrue(process.waitFor(10, TimeUnit.SECONDS), "file lock probe did not exit");
            return process.exitValue();
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    public static final class LockProbe {
        public static void main(String[] args) throws Exception {
            int result;
            try (var channel = FileChannel.open(Path.of(args[0]), StandardOpenOption.WRITE);
                    var acquired = channel.tryLock()) {
                result = acquired == null ? 2 : 0;
            }
            System.exit(result);
        }
    }

    private static RaftPeer peer(RaftPeerId id, String address) {
        return RaftPeer.newBuilder().setId(id).setAddress(address).build();
    }
}
