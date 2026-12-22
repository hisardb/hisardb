package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.raftlog.segmented.LogSegment;
import org.apache.ratis.server.raftlog.segmented.LogSegmentPath;
import org.apache.ratis.server.storage.RaftStorageDirectory;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * M1-21: a follower truncates a conflicting suffix of its Raft log and appends the leader's entries, then loses power.
 * Ratis 3.2.1 truncates and renames the segment without a sync of the file or the directory; only the sync of the
 * entries appended after it can make the truncation durable. A truncation that a power loss undid next to a durable
 * append, or a durable append whose new segment file vanished, would leave the follower with entries it never
 * acknowledged or without entries it did.
 *
 * <p>The victim leads alone and appends Puts no one else receives. The other two then elect a leader of a newer term,
 * which commits other entries at those indexes. The victim restarts on a device that writes nothing back on its own,
 * truncates, appends and reports the new entries flushed, and its device loses power at once. Its log must then hold
 * the new leader's entries, and none of the old ones, and the victim must restart and converge.
 *
 * <p>On ext4 the journal commits metadata changes in order, so the sync of the next new segment also makes the
 * truncation durable. Without a journal nothing orders them: only the directory and file syncs of the patched log
 * worker (M1-22) keep the truncation.
 */
class PointRaftLogTruncationDiskFaultIT {
    private static final SizeInBytes MAX_ENTRY = SizeInBytes.valueOf("4MB");
    private static final Pattern LAST = Pattern.compile("term=(\\d+) .*last=\\(t:(\\d+), i:(-?\\d+)\\) flushed=(-?\\d+)");

    @ParameterizedTest
    @ValueSource(strings = {"ext4", "ext4-nojournal"})
    @Timeout(600)
    void aFollowerThatTruncatedItsLogKeepsTheTruncationAcrossAPowerLoss(String filesystem, @TempDir Path directory)
            throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int victim = (cluster.awaitLeader(-1) + 1) % cluster.size();
            cluster.moveRaftOntoDevice(victim, filesystem);
            cluster.lead(victim);
            cluster.write(victim, 5);
            cluster.awaitCaughtUp(-1);

            // The victim leads alone: its Puts reach only its own log and never commit.
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != victim) {
                    cluster.voter(slot).kill();
                }
            }
            var leading = cluster.voter(victim);
            long before = state(leading).last();
            for (int i = 0; i < 3; i++) {
                leading.futureStub().withDeadlineAfter(30, TimeUnit.SECONDS).put(cluster.put(cluster.nextValue()));
            }
            awaitState(leading, s -> s.last() >= before + 3 && s.flushed() >= s.last(),
                    "the stranded leader writes its Puts");
            leading.kill();
            Path victimLog = current(cluster, victim);
            // The Raft state file lags, so the log files say what each voter holds.
            var old = terms(victimLog);
            System.out.println("Victim's log before the restart:\n" + DiskFaultCluster.listing(victimLog));

            // The others elect a leader of a newer term and commit other entries at the stranded indexes.
            for (int slot = 0; slot < cluster.size(); slot++) {
                if (slot != victim) {
                    cluster.recover(slot);
                }
            }
            int leader = cluster.awaitLeader(victim);
            cluster.writeAvoiding(victim, 5);
            long strandedLast = old.lastKey();
            var target = awaitState(cluster.voter(leader), s -> s.last() > strandedLast,
                    "the new leader's log passes the stranded indexes");
            var current = terms(current(cluster, leader));
            long conflictFrom = old.keySet().stream().filter(i -> !old.get(i).equals(current.get(i))).findFirst()
                    .orElseThrow(() -> new AssertionError("the stranded leader wrote nothing the others lack"));
            long strandedTerm = old.get(conflictFrom);
            assertTrue(target.lastTerm() > strandedTerm, "the new leader's entries are of a newer term");
            System.out.printf("Stranded entries %d..%d of term %d; the new leader's log ends at %d in term %d%n",
                    conflictFrom, strandedLast, strandedTerm, target.last(), target.lastTerm());

            var device = cluster.device(victim);
            Truncated truncated;
            try (var hold = device.holdWriteback()) {
                var restarted = cluster.recover(victim);
                var caughtUp = awaitState(restarted,
                        s -> s.lastTerm() == target.lastTerm() && s.last() >= target.last() && s.flushed() >= target.last(),
                        "the restarted victim truncates and appends the new leader's entries");
                System.out.println("Restarted victim: " + restarted.raftState());
                restarted.kill();
                System.out.println("Victim's log before the cut:\n" + DiskFaultCluster.listing(victimLog));
                var cut = device.cut();
                System.out.printf("Power-loss cut of the victim's Raft log: %d sectors dropped%n", cut.droppedSectors());
                truncated = new Truncated(caughtUp.last(), terms(victimLog));
            }
            System.out.println("Victim's log after the cut:\n" + DiskFaultCluster.listing(victimLog));

            for (long index = conflictFrom; index <= strandedLast; index++) {
                Long term = truncated.terms().get(index);
                assertTrue(term != null && term.equals(current.get(index)), "index " + index + " holds the new "
                        + "leader's entry of term " + current.get(index) + ", not the stranded term " + strandedTerm
                        + ": " + term);
            }
            for (long index = conflictFrom; index <= truncated.flushed(); index++) {
                assertTrue(truncated.terms().containsKey(index),
                        "entry " + index + ", which the victim reported flushed, survives the cut");
            }
            if (filesystem.equals("ext4-nojournal")) {
                // Without a journal a power loss can leave the inode bitmap behind the files, and creating a file can
                // then fail with EIO. Such a filesystem is checked before it is used again.
                for (int i = 0; i < 4; i++) {
                    Path probe = victimLog.resolve("probe-" + i);
                    try {
                        Files.createFile(probe);
                        Files.delete(probe);
                        System.out.println("Created a file before the check");
                    } catch (java.io.IOException refused) {
                        System.out.println("No new file before the check: " + refused);
                    }
                }
                System.out.println(DiskFaultDevice.ext4Messages());
                System.out.println(device.repair());
                assertEquals(truncated.terms(), terms(victimLog), "the check changes no log entry");
            }
            cluster.recover(victim);
            cluster.writeAvoiding(-1, 5);
            cluster.awaitCaughtUp(-1);
        }
    }

    private record State(long term, long lastTerm, long last, long flushed) {}

    private record Truncated(long flushed, TreeMap<Long, Long> terms) {}

    private static State state(PointVoterProcess voter) {
        String raft = voter.raftState();
        var match = LAST.matcher(raft);
        if (!match.find()) {
            return new State(-1, -1, -1, -1);
        }
        return new State(Long.parseLong(match.group(1)), Long.parseLong(match.group(2)), Long.parseLong(match.group(3)),
                Long.parseLong(match.group(4)));
    }

    private static State awaitState(PointVoterProcess voter, java.util.function.Predicate<State> condition, String what)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            var state = state(voter);
            if (state.last() >= 0 && condition.test(state)) {
                return state;
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
        return fail("Timed out: " + what + ": " + voter.raftState());
    }

    private static Path current(DiskFaultCluster cluster, int slot) {
        return cluster.voterPath(slot).resolve("raft").resolve(cluster.group.getGroupId().getUuid().toString())
                .resolve(RaftStorageDirectory.CURRENT_DIR_NAME);
    }

    /** Every entry's term by index, across the segments in name order; fails on a repeated index. */
    private static TreeMap<Long, Long> terms(Path current) throws IOException {
        var terms = new TreeMap<Long, Long>();
        List<Path> segments;
        try (var files = Files.list(current)) {
            segments = new ArrayList<>(files.filter(f -> f.getFileName().toString().startsWith("log_")).sorted().toList());
        }
        for (Path segment : segments) {
            var entries = new ArrayList<LogEntryProto>();
            LogSegment.readSegmentFile(segment.toFile(), LogSegmentPath.matchLogSegment(segment).getStartEnd(),
                    MAX_ENTRY, CorruptionPolicy.WARN_AND_RETURN, null, entries::add);
            for (var entry : entries) {
                assertEquals(null, terms.put(entry.getIndex(), entry.getTerm()),
                        "index " + entry.getIndex() + " appears in two segments");
            }
        }
        return terms;
    }
}
