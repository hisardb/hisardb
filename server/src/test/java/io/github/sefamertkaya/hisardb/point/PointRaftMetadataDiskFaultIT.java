package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertTrue;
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
 * M1-22: a voter keeps the term and vote it acted on across a power loss. Ratis writes {@code raft-meta} (term and
 * vote) as a temporary file, synced, then renamed over the old one, and votes or accepts a new leader right after.
 * Upstream never syncs the directory, so the rename waits for the next journal commit: a power loss before it brings
 * back the old term and vote, and the voter can vote again in a term it already voted in (M1-21). The patched server
 * syncs the directory after the rename.
 *
 * <p>The victim follows with its Raft storage on a device that writes nothing back on its own. The leader is killed,
 * so the victim and the third voter elect a new leader in a newer term: the victim votes for the other or for itself.
 * Once it follows the new leader, which it does only after persisting that term, its device loses power. Its
 * {@code raft-meta} must then hold that term or a newer one.
 */
class PointRaftMetadataDiskFaultIT {
    private static final Pattern FOLLOWING = Pattern.compile("role=(\\w+) term=(\\d+) leader=(\\S+)");

    @Test
    @Timeout(600)
    void aVoterKeepsTheTermAndVoteItActedOnAcrossAPowerLoss(@TempDir Path directory) throws Exception {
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
            Path meta = current(cluster, victim).resolve("raft-meta");
            var device = cluster.device(victim);
            device.sync();
            long before = term(meta);

            long acted;
            try (var hold = device.holdWriteback()) {
                cluster.voter(leader).kill();
                acted = awaitNewLeader(cluster.voter(victim), before, cluster.peers.get(leader).getId().toString());
                cluster.voter(victim).kill();
                var cut = device.cut();
                System.out.printf("Power-loss cut of the victim's Raft storage: %d sectors dropped%n",
                        cut.droppedSectors());
            }
            var after = metadata(meta);
            System.out.printf("Victim's raft-meta: term %d before the election, term %d acted on, after the cut %s%n",
                    before, acted, after);
            assertTrue(Long.parseLong(after.getProperty("term")) >= acted,
                    "The victim's persisted term after the power loss is at least the term it voted and followed in");

            cluster.recover(leader);
            cluster.recover(victim);
            cluster.writeAvoiding(-1, 5);
            cluster.awaitCaughtUp(-1);
        }
    }

    /**
     * Waits until the victim follows a leader other than {@code old} in a term above {@code before}, and returns that
     * term. A follower adopts and persists a term before it accepts a leader of it.
     */
    private static long awaitNewLeader(PointVoterProcess victim, long before, String old) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        String state = "";
        while (System.nanoTime() < deadline) {
            state = victim.raftState();
            var match = FOLLOWING.matcher(state);
            if (match.find() && Long.parseLong(match.group(2)) > before && !match.group(3).equals("null")
                    && !match.group(3).equals(old)) {
                System.out.println("Victim after the election: " + state);
                return Long.parseLong(match.group(2));
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        return fail("The victim never followed a new leader: " + state);
    }

    private static long term(Path meta) throws IOException {
        return Long.parseLong(metadata(meta).getProperty("term"));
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
