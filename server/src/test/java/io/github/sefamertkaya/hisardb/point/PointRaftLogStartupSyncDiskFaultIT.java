package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.sefamertkaya.hisardb.v1.GetResponse;
import io.github.sefamertkaya.hisardb.v1.PointServiceGrpc;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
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

/**
 * M1-19: a voter restarted over Raft log entries that only the page cache holds must make them durable before it
 * acknowledges them. Ratis 3.2.1 starts its log worker with the flush index at the last entry it finds, without a sync.
 *
 * <p>A previous process can leave such entries when it is killed while its log sync is in progress. The test builds
 * that state directly. The victim follower's Raft log lives on a dm-flakey device on which the kernel writes back
 * nothing on its own. While the victim and the other follower are down, the leader appends a Put it cannot commit. The
 * test copies that entry, byte for byte, to the end of the victim's open segment without a sync, then restarts the
 * victim. The victim acknowledges the entry, the leader commits it and answers the client. Then the victim's device
 * loses power, the leader is killed for good, and the victim and the other follower restart. The acknowledged Put must
 * still be in the victim's log and readable from the new majority.
 */
class PointRaftLogStartupSyncDiskFaultIT {
    private static final SizeInBytes MAX_ENTRY = SizeInBytes.valueOf("4MB");

    @Test
    @Timeout(600)
    void aRestartedVoterMakesUnsyncedLogEntriesDurableBeforeItAcknowledgesThem(@TempDir Path directory)
            throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            int victim = (leader + 1) % cluster.size();
            int other = (leader + 2) % cluster.size();
            cluster.moveRaftOntoDevice(victim);
            leader = cluster.awaitLeader(-1);
            if (leader == victim) {
                cluster.lead(other);
                leader = other;
            }
            other = 3 - leader - victim;
            cluster.write(leader, 5);
            cluster.awaitCaughtUp(-1);

            cluster.voter(other).kill();
            cluster.voter(victim).kill();
            int value = cluster.nextValue();
            var request = cluster.put(value);
            Path leaderLog = current(cluster, leader);
            Path victimLog = current(cluster, victim);
            var victimEnd = end(victimLog);

            byte[] copied;
            LogEntryProto target;
            boolean commitIntact;
            try (var hold = cluster.device(victim).holdWriteback()) {
                var pending = cluster.voter(leader).futureStub().withDeadlineAfter(120, TimeUnit.SECONDS)
                        .put(request);
                var found = awaitEntry(leaderLog, request.getMutationId());
                target = found.entry();
                copied = found.bytes();
                assertEquals(victimEnd.lastIndex() + 1, target.getIndex(),
                        "The victim's log ends right before the uncommitted Put");
                try (var file = FileChannel.open(victimEnd.file(), StandardOpenOption.WRITE)) {
                    file.write(ByteBuffer.wrap(copied), victimEnd.offset());
                }
                System.out.printf("Copied entry %d (%d bytes) unsynced to %s at offset %d%n", target.getIndex(),
                        copied.length, victimEnd.file().getFileName(), victimEnd.offset());

                cluster.recover(victim);
                assertEquals(PutResponse.getDefaultInstance(), pending.get(60, TimeUnit.SECONDS),
                        "The leader commits the Put once the restarted victim acknowledges it");
                cluster.acknowledged(value);

                cluster.voter(victim).kill();
                var cut = cluster.device(victim).cut();
                System.out.printf("Power-loss cut of the victim's Raft log: %d sectors dropped%n",
                        cut.droppedSectors());
                commitIntact = entry(victimLog, target.getIndex())
                        .filter(entry -> entry.getTerm() == target.getTerm()).isPresent();
            }
            assertTrue(commitIntact, "An entry the restarted victim acknowledged survives its power loss");

            cluster.voter(leader).kill();
            cluster.recover(other);
            cluster.recover(victim);
            int majority = cluster.awaitLeader(leader);
            GetResponse read = deadline(cluster.voter(majority).stub()).get(get(request.getKey()));
            assertEquals(GetResponse.ResultCase.VALUE, read.getResultCase(),
                    "The acknowledged Put is readable from the majority without the old leader");
            assertEquals(request.getValue(), read.getValue());
        }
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
    private static Found awaitEntry(Path current, com.google.protobuf.ByteString mutationId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            Path open = openSegment(current);
            long offset = SegmentedRaftLogFormat.getHeaderLength();
            for (var entry : read(open)) {
                int size = encodedSize(entry);
                if (entry.hasStateMachineLogEntry()
                        && RatisPointStateMachine.decodeCommand(entry) instanceof PointCommand.Put put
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
