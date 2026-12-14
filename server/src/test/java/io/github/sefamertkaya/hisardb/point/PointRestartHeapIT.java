package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;
import static io.github.sefamertkaya.hisardb.point.PointStoreInspection.readStore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * M1-12: a voter restarts over a retained log larger than its heap. At a restart, Ratis 3.2.1 sets the log cache's
 * safe eviction index to the lower of the last closed segment and the snapshot index, so the replay could evict no
 * segment above the last base until the log worker rolled a new one. Each replayed segment stayed in memory, and a voter
 * whose retained log exceeded its heap failed with {@code OutOfMemoryError} at every restart (research note
 * 2026-12-10-checkpoint-image-limit.md).
 */
class PointRestartHeapIT {
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final int VALUE_BYTES = 1 << 20;
    /** About three times the restarted voter's heap, written as 1 MiB Puts with no checkpoint after the bootstrap. */
    private static final int PUTS = 384;
    // A control run may raise it (research.restart.heap=-Xmx1g), which passes without the fix.
    private static final List<String> SMALL_HEAP = List.of(System.getProperty("research.restart.heap", "-Xmx128m"));
    private static final Duration LONG = Duration.ofMinutes(4);

    @TempDir
    Path directory;

    @Test
    @Timeout(600)
    void aVoterRestartsOverARetainedLogLargerThanItsHeap() throws Exception {
        // The reference install profile with log segments that hold several 1 MiB entries, as outside tests. The cache
        // keeps at most two segments (8 MiB) once it can evict, so that the heap limit separates a bounded cache from
        // one that keeps the whole replayed log. Nothing checkpoints: the Ratis trigger needs 400000 entries.
        var options = PointVoterProcess.Options.INSTALLING
                .with(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY, "4MB")
                .with(RaftServerConfigKeys.Log.SEGMENT_CACHE_NUM_MAX_KEY, 2)
                .with(RaftServerConfigKeys.Log.PREALLOCATED_SIZE_KEY, "4MB")
                .with(RaftServerConfigKeys.Log.WRITE_BUFFER_SIZE_KEY, "8MB")
                .with(RaftServerConfigKeys.Log.Appender.BUFFER_BYTE_LIMIT_KEY, "4MB");
        var peers = PointFaultCluster.newPeers();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var incarnation = PointFaultCluster.newIncarnation();
        var voters = new ArrayList<PointVoterProcess>();
        try {
            for (int slot = 0; slot < peers.size(); slot++) {
                voters.add(PointVoterProcess.start(directory.resolve(peers.get(slot).getId().toString()),
                        directory.resolve("control-" + slot), peers.get(slot).getId(), group, incarnation, false,
                        PointVoterProcess.Cut.NONE, ByteString.EMPTY, options));
            }
            for (var voter : voters) {
                voter.awaitReady();
                voter.requestBootstrap();
            }
            int leader = awaitLeader(voters, -1);
            var random = new SplittableRandom(3);
            byte[] value = new byte[VALUE_BYTES];
            for (int i = 0; i < PUTS; i++) {
                random.nextBytes(value);
                var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i))
                        .setValue(ByteString.copyFrom(value)).setClusterIncarnation(incarnation)
                        .setMutationId(uuidV7(NOW, i)).build();
                leader = SetupWrites.put(voters::get, leader, () -> awaitLeader(voters, -1), request);
            }
            long committed = voters.get(leader).progress().committed();
            int follower = (leader + 1) % voters.size();
            awaitApplied(voters.get(follower), committed);

            voters.get(follower).stopGracefully();
            voters.get(follower).close();
            voters.set(follower, PointVoterProcess.start(directory.resolve(peers.get(follower).getId().toString()),
                    directory.resolve("control-restart"), peers.get(follower).getId(), group, incarnation, true,
                    PointVoterProcess.Cut.NONE, ByteString.EMPTY, options, SMALL_HEAP));
            var restarted = voters.get(follower);
            try {
                restarted.awaitReady(LONG);
            } catch (java.io.IOException exited) {
                throw new AssertionError("the restarted voter did not start; console: "
                        + Files.readString(directory.resolve("control-restart").resolve("console.log")), exited);
            }
            long deadline = System.nanoTime() + LONG.toNanos();
            while (restarted.progress().applied() < committed) {
                assertTrue(restarted.isAlive(), "the restarted voter exited while replaying its log; console: "
                        + Files.readString(directory.resolve("control-restart").resolve("console.log")));
                assertTrue(System.nanoTime() < deadline, "the restarted voter applied the retained log in time");
                TimeUnit.MILLISECONDS.sleep(100);
            }
            assertTrue(restarted.isAlive(), "the restarted voter keeps running after the replay");

            // The replay applied the same values as the leader: compare the stores once every voter has stopped.
            for (var voter : voters) {
                voter.stopGracefully();
            }
            String expected = valuesDigest(directory.resolve(peers.get(leader).getId().toString()));
            assertTrue(expected.startsWith(PUTS + " "), "the leader holds every value: " + expected);
            assertEquals(expected,
                    valuesDigest(directory.resolve(peers.get(follower).getId().toString())),
                    "the restarted voter holds the leader's values");
        } finally {
            for (var voter : voters) {
                if (voter.isAlive()) {
                    voter.stopGracefully();
                }
                voter.close();
            }
        }
    }

    /** SHA-256 over the keys and values of the newest store generation's values family, and their count. */
    private static String valuesDigest(Path voterRoot) throws Exception {
        Path newest;
        try (var entries = Files.list(voterRoot)) {
            newest = entries.filter(path -> path.getFileName().toString().equals("points")
                    || path.getFileName().toString().startsWith("points-replay-"))
                    .max(java.util.Comparator.comparing(path -> {
                        try {
                            return Files.getLastModifiedTime(path);
                        } catch (java.io.IOException failure) {
                            throw new java.io.UncheckedIOException(failure);
                        }
                    })).orElseThrow();
        }
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        int[] count = {0};
        readStore(newest, (db, families) -> {
            try (var iterator = db.newIterator(families.get(1))) {
                for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                    digest.update(iterator.key());
                    digest.update(iterator.value());
                    count[0]++;
                }
                iterator.status();
            }
        });
        return count[0] + " " + java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static void awaitApplied(PointVoterProcess voter, long index) throws Exception {
        long deadline = System.nanoTime() + LONG.toNanos();
        while (voter.progress().applied() < index) {
            assertTrue(System.nanoTime() < deadline, "the voter applies " + index);
            TimeUnit.MILLISECONDS.sleep(100);
        }
    }

    private static int awaitLeader(List<PointVoterProcess> voters, int excluded) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < voters.size(); slot++) {
                if (slot != excluded && voters.get(slot).answersCommittedRead(get(PROBE_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        throw new IllegalStateException("No voter answered a committed read");
    }
}
