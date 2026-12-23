package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.raftlog.segmented.LogSegment;
import org.apache.ratis.server.raftlog.segmented.LogSegmentPath;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogFormat;
import org.apache.ratis.server.storage.RaftStorageDirectory;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedOutputStream;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M1-19: a voter restarted over Raft log entries that only the page cache holds must not count them as flushed until
 * they are on the device. Ratis 3.2.1 starts its log worker with the flush index at the last entry it finds, without a
 * sync, and the voter acknowledges up to that index (ADR 0005), so a leader can count such an entry toward a commit.
 *
 * <p>A previous process leaves such entries when it is killed while its log sync is in progress. The test builds that
 * state directly. The victim follower's Raft log lives on a dm-flakey device on which the kernel writes back nothing
 * on its own. While the victim is down, the leader and the other follower commit a Put. The test copies that entry,
 * byte for byte, to the end of the victim's open segment without a sync, then restarts the victim and waits until it
 * reports the entry flushed. The leader and the other follower are down by then, so no append reaches the victim: a
 * committed write is followed by a metadata entry, and storing it would sync the segment whether or not the restart
 * did. Then the victim's device loses power. The entry must still be in the victim's log.
 */
class PointRaftLogStartupSyncDiskFaultIT {
    private static final SizeInBytes MAX_ENTRY = SizeInBytes.valueOf("4MB");

    @Test
    @Timeout(600)
    void aRestartedVoterDoesNotCountUnsyncedLogEntriesAsFlushed(@TempDir Path directory) throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveRaftOntoDevice(victim);
            leader = cluster.awaitLeader(-1);
            if (leader == victim) {
                int other = (victim + 1) % cluster.size();
                cluster.lead(other);
                leader = other;
            }
            cluster.write(leader, 5);
            cluster.awaitCaughtUp(-1);
            awaitSameLastIndex(cluster.voter(victim), cluster.voter(leader));

            cluster.voter(victim).kill();
            Path victimLog = current(cluster, victim);
            var victimEnd = end(victimLog);
            int value = cluster.nextValue();
            var request = cluster.put(value);
            assertEquals(PutResponse.getDefaultInstance(), deadline(cluster.voter(leader).stub()).put(request),
                    "The leader and the other follower commit the Put");
            cluster.acknowledged(value);
            var found = awaitEntry(current(cluster, leader), request.getMutationId());
            int other = 3 - leader - victim;
            cluster.voter(leader).kill();
            cluster.voter(other).kill();
            LogEntryProto target = found.entry();
            assertEquals(victimEnd.lastIndex() + 1, target.getIndex(),
                    "The victim's log ends right before the Put");

            boolean durable;
            try (var hold = cluster.device(victim).holdWriteback()) {
                // The state a kill during the log sync leaves: the entry is in the page cache, not on the device.
                // First the preallocated padding goes, durably. Otherwise Ratis truncates it at load, and on ext4
                // (data=ordered) the block it zeroes joins the journal's ordered data, so the next journal commit,
                // such as a sync of the Raft metadata, writes the entry too. Appended past the synced end, the entry
                // is not in the journal's ordered data: only a writeback or a sync of this file writes it.
                try (var file = FileChannel.open(victimEnd.file(), StandardOpenOption.WRITE)) {
                    file.truncate(victimEnd.offset());
                    file.force(true);
                    file.write(ByteBuffer.wrap(found.bytes()), victimEnd.offset());
                }
                System.out.printf("Copied entry %d (%d bytes) unsynced to %s at offset %d%n", target.getIndex(),
                        found.bytes().length, victimEnd.file().getFileName(), victimEnd.offset());
                // Alone, the victim stores no append: only its own start can have synced the segment.
                var restarted = cluster.recover(victim);
                awaitFlushed(restarted, target.getIndex());
                restarted.kill();
                var cut = cluster.device(victim).cut();
                System.out.printf("Power-loss cut of the victim's Raft log: %d sectors dropped%n",
                        cut.droppedSectors());
                durable = entry(victimLog, target.getIndex())
                        .filter(entry -> entry.getTerm() == target.getTerm()).isPresent();
            }
            assertTrue(durable, "An entry the restarted victim counted as flushed survives its power loss");

            cluster.recover(leader);
            cluster.recover(other);
            cluster.recover(victim);
            cluster.awaitCaughtUp(-1);
        }
    }

    /**
     * M1-20: the same entry, but its sync failed with EIO instead of being cut short. The kernel marks the pages a
     * failed writeback leaves clean and keeps their content in the page cache, and the device becomes healthy again
     * without a remount, as for a container restarted on the same node. A sync on a new descriptor then succeeds
     * without writing anything ({@link FailedSyncPageCacheDiskFaultIT}), so the restart's sync alone cannot make the
     * entry durable. The restarted victim must still not count it as flushed unless it is on the device.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(600)
    void aRestartedVoterDoesNotCountLogEntriesWhoseSyncFailedAsFlushed(boolean newBlocks, @TempDir Path directory) throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveRaftOntoDevice(victim);
            leader = cluster.awaitLeader(-1);
            if (leader == victim) {
                int other = (victim + 1) % cluster.size();
                cluster.lead(other);
                leader = other;
            }
            cluster.write(leader, 5);
            cluster.awaitCaughtUp(-1);
            awaitSameLastIndex(cluster.voter(victim), cluster.voter(leader));

            cluster.voter(victim).kill();
            Path victimLog = current(cluster, victim);
            var victimEnd = end(victimLog);
            int value = cluster.nextValue();
            var request = cluster.put(value);
            if (newBlocks) {
                // M1-31: an entry longer than a block always needs blocks that the failed sync allocates.
                // Random, because lost blocks read as zeros.
                byte[] large = new byte[10_000];
                new java.util.Random(1).nextBytes(large);
                request = request.toBuilder().setKey(ByteString.copyFromUtf8("large"))
                        .setValue(ByteString.copyFrom(large)).build();
            }
            assertEquals(PutResponse.getDefaultInstance(), deadline(cluster.voter(leader).stub()).put(request),
                    "The leader and the other follower commit the Put");
            if (!newBlocks) {
                cluster.acknowledged(value);
            }
            var found = awaitEntry(current(cluster, leader), request.getMutationId());
            int other = 3 - leader - victim;
            cluster.voter(leader).kill();
            cluster.voter(other).kill();
            LogEntryProto target = found.entry();
            assertEquals(victimEnd.lastIndex() + 1, target.getIndex(),
                    "The victim's log ends right before the Put");

            var device = cluster.device(victim);
            try (var file = FileChannel.open(victimEnd.file(), StandardOpenOption.WRITE)) {
                // As in the M1-19 case: no padding left for Ratis to truncate at load, which would dirty the block.
                file.truncate(victimEnd.offset());
                file.force(true);
                device.failWrites();
                try {
                    file.write(ByteBuffer.wrap(found.bytes()), victimEnd.offset());
                    var failed = assertThrows(IOException.class, () -> file.force(true),
                            "The entry's sync fails while the device fails writes");
                    System.out.println("Sync of the copied entry failed: " + failed);
                } finally {
                    device.healWrites();
                }
            }
            System.out.printf("Copied entry %d (%d bytes) to %s at offset %d; its sync failed%n", target.getIndex(),
                    found.bytes().length, victimEnd.file().getFileName(), victimEnd.offset());
            long missing = DiskFaultDevice.bytesNotOnDevice(victimEnd.file());
            System.out.printf("Bytes of %s the cache holds and the device does not: %d%n", victimEnd.file().getFileName(),
                    missing);
            assertTrue(missing > 0, "The device lacks the entry the page cache still shows");
            var restarted = cluster.recover(victim);
            awaitFlushed(restarted, target.getIndex());
            restarted.kill();
            var cut = device.cut();
            System.out.printf("Power-loss cut of the victim's Raft log: %d sectors dropped%n", cut.droppedSectors());
            boolean durable = entry(victimLog, target.getIndex())
                    .filter(entry -> entry.getTerm() == target.getTerm()).isPresent();
            assertTrue(durable, "An entry the restarted victim counted as flushed survives its power loss");

            cluster.recover(leader);
            cluster.recover(other);
            cluster.recover(victim);
            cluster.awaitCaughtUp(-1);
        }
    }

    /**
     * M1-20 end to end: the victim's own Raft log sync fails, in the segment layout Ratis writes (entries over
     * preallocated zeros), and the victim fails stop. The device becomes healthy again without a remount and the victim
     * restarts alone on the same kernel. Every entry it then counts as flushed must survive a power loss.
     */
    @Test
    @Timeout(600)
    void aVoterWhoseOwnLogSyncFailedRestartsWithItsFlushedEntriesOnTheDevice(@TempDir Path directory)
            throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveRaftOntoDevice(victim);
            leader = cluster.awaitLeader(-1);
            if (leader == victim) {
                int other = (victim + 1) % cluster.size();
                cluster.lead(other);
                leader = other;
            }
            cluster.write(leader, 5);
            cluster.awaitCaughtUp(-1);
            awaitSameLastIndex(cluster.voter(victim), cluster.voter(leader));

            var device = cluster.device(victim);
            var failing = cluster.voter(victim);
            device.failWrites();
            PointVoterProcess.Exit exit;
            try {
                cluster.writeAvoiding(victim, 20);
                exit = failing.awaitExit(java.time.Duration.ofSeconds(60));
            } finally {
                device.healWrites();
            }
            System.out.println(DiskFaultCluster.stopReport(exit.console()));
            assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
            assertTrue(exit.console().contains("HisarDB fail stop: Persistent Raft log failed"), exit.console());
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != victim) {
                    cluster.voter(slot).kill();
                }
            }

            Path victimLog = current(cluster, victim);
            Path open = openSegment(victimLog);
            var cachedEntries = read(open);
            long cachedLast = cachedEntries.isEmpty() ? -1 : cachedEntries.getLast().getIndex();
            long missing = DiskFaultDevice.bytesNotOnDevice(open);
            System.out.printf("Open segment %s through the cache ends at entry %d; %d of its bytes are not on the device%n",
                    open.getFileName(), cachedLast, missing);
            assertTrue(missing > 0, "The device lacks entries the page cache still shows");
            var cachedTerms = new java.util.HashMap<Long, Long>();
            cachedEntries.forEach(entry -> cachedTerms.put(entry.getIndex(), entry.getTerm()));

            var restarted = cluster.recover(victim);
            awaitFlushed(restarted, cachedLast);
            restarted.kill();
            var cut = device.cut();
            System.out.printf("Power-loss cut of the victim's Raft log: %d sectors dropped%n", cut.droppedSectors());
            for (var expected : cachedTerms.entrySet()) {
                var survived = entry(victimLog, expected.getKey());
                assertTrue(survived.filter(entry -> entry.getTerm() == expected.getValue()).isPresent(),
                        "Entry " + expected.getKey() + ", counted as flushed by the restarted victim, survives its power loss");
            }

            for (int slot = 0; slot < cluster.size(); slot++) {
                cluster.recover(slot);
            }
            cluster.awaitCaughtUp(-1);
        }
    }

    /** Waits until the follower's last log index equals the leader's, so that the next entry is the leader's Put. */
    /** Ratis may append a metadata entry a little after a write, so the common last index has to stay for 500 ms. */
    private static void awaitSameLastIndex(PointVoterProcess follower, PointVoterProcess leader) throws Exception {
        var last = Pattern.compile("last=\\(t:\\d+, i:(-?\\d+)\\)");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        String states = "";
        String common = "";
        int same = 0;
        while (System.nanoTime() < deadline) {
            var mine = last.matcher(follower.raftState());
            var theirs = last.matcher(leader.raftState());
            if (mine.find() && theirs.find() && mine.group(1).equals(theirs.group(1))) {
                same = mine.group(1).equals(common) ? same + 1 : 0;
                common = mine.group(1);
                if (same == 5) {
                    return;
                }
            } else {
                same = 0;
                common = "";
            }
            states = follower.raftState() + " / " + leader.raftState();
            TimeUnit.MILLISECONDS.sleep(100);
        }
        fail("The follower's log never settled at the leader's last index: " + states);
    }

    /** Waits until the voter's Raft state reports its log flushed through {@code index}. */
    private static void awaitFlushed(PointVoterProcess voter, long index) throws Exception {
        var flushed = Pattern.compile("flushed=(-?\\d+)");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        String state = "";
        while (System.nanoTime() < deadline) {
            state = voter.raftState();
            var match = flushed.matcher(state);
            if (match.find() && Long.parseLong(match.group(1)) >= index) {
                System.out.println("Restarted victim: " + state);
                return;
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        fail("The restarted victim never reported its log flushed through " + index + ": " + state);
    }

    private static Path current(DiskFaultCluster cluster, int slot) {
        return cluster.voterPath(slot).resolve("raft").resolve(cluster.group.getGroupId().getUuid().toString())
                .resolve(RaftStorageDirectory.CURRENT_DIR_NAME);
    }

    private record End(Path file, long offset, long lastIndex) {}

    private record Found(LogEntryProto entry, byte[] bytes) {}

    /** The open segment of a stopped voter, where its valid entries end, and its last index. */
    private static End end(Path current) throws IOException {
        Path open = openSegment(current);
        var entries = read(open);
        long offset = SegmentedRaftLogFormat.getHeaderLength();
        for (var entry : entries) {
            offset += encodedSize(entry);
        }
        long last = entries.isEmpty()
                ? Long.parseLong(open.getFileName().toString().substring("log_inprogress_".length())) - 1
                : entries.getLast().getIndex();
        return new End(open, offset, last);
    }

    /** Waits until the leader's open segment holds the Put with this mutation ID, and returns its encoded bytes. */
    private static Found awaitEntry(Path current, ByteString mutationId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            Path open = openSegment(current);
            long offset = SegmentedRaftLogFormat.getHeaderLength();
            for (var entry : read(open)) {
                int size = encodedSize(entry);
                if (entry.hasStateMachineLogEntry()
                        && RatisPointStateMachine.decodeCommand(entry, null) instanceof PointCommand.Put put
                        && put.mutationId().equals(mutationId)) {
                    byte[] bytes = new byte[size];
                    try (var file = FileChannel.open(open, StandardOpenOption.READ)) {
                        var buffer = ByteBuffer.wrap(bytes);
                        while (buffer.hasRemaining()) {
                            if (file.read(buffer, offset + buffer.position()) < 0) {
                                throw new IOException("The leader's segment ended inside the entry");
                            }
                        }
                    }
                    return new Found(entry, bytes);
                }
                offset += size;
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        return fail("The leader never appended the Put");
    }

    private static Optional<LogEntryProto> entry(Path current, long index) throws IOException {
        try (var files = Files.list(current)) {
            for (Path file : files.filter(f -> f.getFileName().toString().startsWith("log_")).toList()) {
                for (var entry : read(file)) {
                    if (entry.getIndex() == index) {
                        return Optional.of(entry);
                    }
                }
            }
        }
        return Optional.empty();
    }

    private static Path openSegment(Path current) throws IOException {
        try (var files = Files.list(current)) {
            var open = files.filter(f -> f.getFileName().toString().startsWith("log_inprogress_")).toList();
            assertEquals(1, open.size(), "One open segment");
            return open.getFirst();
        }
    }

    private static List<LogEntryProto> read(Path segment) throws IOException {
        var entries = new ArrayList<LogEntryProto>();
        LogSegment.readSegmentFile(segment.toFile(), LogSegmentPath.matchLogSegment(segment).getStartEnd(),
                MAX_ENTRY, CorruptionPolicy.WARN_AND_RETURN, null, entries::add);
        return entries;
    }

    private static int encodedSize(LogEntryProto entry) {
        int size = entry.getSerializedSize();
        return CodedOutputStream.computeUInt32SizeNoTag(size) + size + Integer.BYTES;
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(10, TimeUnit.SECONDS);
    }
}
