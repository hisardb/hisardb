package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.ratis.server.storage.RaftStorageDirectory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * M1-22: a voter keeps the vote it granted across a power loss. Ratis writes {@code raft-meta} (term and vote) as a
 * temporary file, synced, then renamed over the old one, and replies to the vote request right after. Upstream never
 * syncs the directory, so the rename waits for the next journal commit: a power loss before it brings back the old
 * term and vote, and the voter can vote again in a term it already voted in (M1-21). The patched server syncs the
 * directory after the rename.
 *
 * <p>The victim follows with its Raft storage on a device that writes nothing back on its own. It refuses
 * AppendEntries but answers vote requests, and the third voter refuses the victim's own vote requests, so that once
 * the leader is killed the third voter wins the next term with the victim's vote and the victim writes no log entry.
 * A new leader's first entry would roll the victim's log into a new segment file, and that file's sync commits the
 * journal with the rename (M1-21's first voter-level test passed without the patch for that reason). The victim's
 * device then loses power; its {@code raft-meta} must still hold the vote.
 */
class PointRaftMetadataDiskFaultIT {
    private static final Pattern LEADING = Pattern.compile("role=LEADER term=(\\d+)");

    @Test
    @Timeout(600)
    void aVoterKeepsTheVoteItGrantedAcrossAPowerLoss(@TempDir Path directory) throws Exception {
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            int leader = cluster.awaitLeader(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveRaftOntoDevice(victim);
            leader = cluster.awaitLeader(-1);
            if (leader == victim) {
                cluster.lead((victim + 1) % cluster.size());
                leader = (victim + 1) % cluster.size();
            }
            int other = 3 - leader - victim;
            cluster.write(leader, 5);
            cluster.awaitCaughtUp(-1);
            Path meta = current(cluster, victim).resolve("raft-meta");
            var device = cluster.device(victim);
            device.sync();
            var before = metadata(meta);

            long granted;
            try (var hold = device.holdWriteback()) {
                cluster.voter(other).blockSender(cluster.peers.get(victim).getId());
                cluster.voter(victim).blockAppends();
                cluster.voter(leader).kill();
                granted = awaitGrantedVote(cluster.voter(other), meta, Long.parseLong(before.getProperty("term")),
                        cluster.peers.get(other).getId().toString());
                cluster.voter(victim).kill();
                var cut = device.cut();
                System.out.printf("Power-loss cut of the victim's Raft storage: %d sectors dropped%n",
                        cut.droppedSectors());
            }
            var after = metadata(meta);
            System.out.printf("Victim's raft-meta: %s before the election, voted in term %d, after the cut %s%n",
                    before, granted, after);
            assertEquals(Long.toString(granted), after.getProperty("term"),
                    "The victim's persisted term after the power loss is the term it voted in");
            assertEquals(cluster.peers.get(other).getId().toString(), after.getProperty("votedFor"),
                    "The victim's persisted vote after the power loss is the vote it granted");

            cluster.voter(victim).healInbound();
            cluster.voter(other).healInbound();
            cluster.recover(leader);
            cluster.recover(victim);
            cluster.writeAvoiding(-1, 5);
            cluster.awaitCaughtUp(-1);
        }
    }

    /**
     * Waits until the third voter leads a term above {@code before} and the victim's {@code raft-meta}, as the page
     * cache holds it, records its vote for that voter in that term; returns the term. The third voter could win only
     * with the victim's vote, which the victim replies with after writing the file.
     */
    private static long awaitGrantedVote(PointVoterProcess other, Path meta, long before, String otherId)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        String state = "";
        while (System.nanoTime() < deadline) {
            state = other.raftState();
            var leading = LEADING.matcher(state);
            if (leading.find() && Long.parseLong(leading.group(1)) > before) {
                var written = metadata(meta);
                if (written.getProperty("term").equals(leading.group(1))
                        && otherId.equals(written.getProperty("votedFor"))) {
                    System.out.println("New leader: " + state + "; victim's raft-meta before the cut: " + written);
                    return Long.parseLong(leading.group(1));
                }
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        return fail("The third voter never led a newer term with the victim's vote: " + state + ", victim's raft-meta "
                + metadata(meta));
    }

    private static Properties metadata(Path meta) throws IOException {
        var properties = new Properties();
        try (Reader reader = Files.newBufferedReader(meta)) {
            properties.load(reader);
        }
        return properties;
    }

    private static Path current(DiskFaultCluster cluster, int slot) {
        return cluster.voterPath(slot).resolve("raft").resolve(cluster.group.getGroupId().getUuid().toString())
                .resolve(RaftStorageDirectory.CURRENT_DIR_NAME);
    }
}
