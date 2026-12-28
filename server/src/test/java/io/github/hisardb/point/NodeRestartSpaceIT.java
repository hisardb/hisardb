package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HashSet;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Nodes that ended at Critical start again if they really have the room (ADR 0006, amendment of M2-04). Each host seems to
 * have a volume of its own: what is free on it is its size less the bytes of the files that the host has now.
 */
@Timeout(300)
class NodeRestartSpaceIT {
    private static final long MIB = 1L << 20;
    private static final int GROUPS = 3;
    private static final int LOG_MIB = 24;

    @TempDir
    Path directory;

    private final AtomicLong[] volumes = new AtomicLong[HostCluster.HOSTS];
    private final AtomicLong[] least = new AtomicLong[HostCluster.HOSTS];
    private final List<TreeMap<String, String>> written = List.of(new TreeMap<>(), new TreeMap<>(), new TreeMap<>());
    private HostCluster cluster;

    private void fillLogs(String... bounds) throws Exception {
        cluster = new HostCluster(directory, GROUPS, properties -> {
            properties.setLong(ProcessLimits.MEMTABLES_KEY, GROUPS * 8 * MIB);
            properties.setLong(RatisPointNode.STORAGE_SAMPLE_KEY, 100);
            properties.setLong(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 1000);
        }, bounds);
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            int host = h;
            volumes[h] = new AtomicLong(1L << 40);
            least[h] = new AtomicLong(Long.MAX_VALUE);
            StorageSpace.VOLUMES.put(cluster.hostRoot(h).toAbsolutePath().normalize(), () -> free(host));
        }
        cluster.startAll();
        for (int g = 0; g < GROUPS; g++) {
            for (int i = 0; i < 2 * LOG_MIB; i++) {
                String key = List.of("a", "k", "t").get(g) + i % 30;
                // The tables would hold almost nothing of a value that compresses.
                var random = new byte[256 << 10];
                new java.util.Random(31L * g + i).nextBytes(random);
                String value = i + "-" + java.util.HexFormat.of().formatHex(random);
                cluster.put(g, key, value, 1 + i);
                written.get(g).put(key, value);
            }
        }
        cluster.awaitQuiet();
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            for (int g = 0; g < GROUPS; g++) {
                assertTrue(cluster.node(h, g).publishedBase().isEmpty(), "the log holds everything");
            }
        }
        for (var host : cluster.hosts) {
            if (host != null) {
                host.close();
            }
        }
    }

    @AfterEach
    void stop() throws Exception {
        try {
            assertEquals(List.of(), cluster.processStops);
        } finally {
            cluster.close();
            StorageSpace.VOLUMES.clear();
        }
    }

    private long free(int host) {
        try {
            long bytes = volumes[host].get() - used(cluster.hostRoot(host));
            least[host].accumulateAndGet(bytes, Math::min);
            return bytes;
        } catch (IOException failed) {
            throw new java.io.UncheckedIOException(failed);
        }
    }

    private static long used(Path root) throws IOException {
        var seen = new HashSet<Object>();
        var bytes = new AtomicLong();
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                if (seen.add(attributes.fileKey())) {
                    bytes.addAndGet(attributes.size());
                }
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException gone) {
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path at, IOException gone) {
                return FileVisitResult.CONTINUE;
            }
        });
        return bytes.get();
    }

    /** The bytes that a start of the host leaves in place: its logs, but not the stores that it builds again. */
    private long logs(int host) throws IOException {
        long bytes = 0;
        for (int g = 0; g < GROUPS; g++) {
            bytes += RatisPointNode.logsIn(cluster.rangeRoot(host, g));
        }
        return bytes;
    }

    private long need(int host) throws IOException {
        long most = 0;
        for (int g = 0; g < GROUPS; g++) {
            most = Math.max(most, (long) (ReplayDebt.RESTART_FACTOR * RatisPointNode.logsIn(cluster.rangeRoot(host, g))));
        }
        return most + RocksPointStore.fixedGenerationBytes(new StoreMemory(new org.rocksdb.LRUCache(MIB), 8 * MIB));
    }

    private void allServe() throws Exception {
        for (int g = 0; g < GROUPS; g++) {
            int group = g;
            for (int h = 0; h < HostCluster.HOSTS; h++) {
                int host = h;
                cluster.await(() -> cluster.status(host, group).state() == RatisPointHost.State.SERVING
                        && cluster.node(host, group).health().serving(), "host " + h + " serves group " + g);
            }
        }
    }

    /** The room is enough for one voter after the other, but not for all at once. */
    @Test
    void aNodeBelowItsReserveStartsOneVoterAfterTheOther() throws Exception {
        fillLogs("h", "q");
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            volumes[h].set(logs(h) + 2 * need(h));
        }
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            // The first host has nobody to agree with, and it does not wait for that.
            cluster.recover(h);
            int host = h;
            for (int g = 0; g < GROUPS; g++) {
                int group = g;
                cluster.await(() -> cluster.status(host, group).state() == RatisPointHost.State.SERVING,
                        "the voter " + g + " of host " + h + " has started");
            }
        }
        allServe();
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            System.out.printf("Host %d: least free %d MiB of %d MiB, reserve %d MiB%n", h, least[h].get() / MIB,
                    volumes[h].get() / MIB, cluster.node(h, 0).storage().reserveBytes() / MIB);
            assertTrue(least[h].get() > 0, "the volume of host " + h + " would have been full");
            assertEquals(StorageSpace.Level.CRITICAL, cluster.node(h, 0).storage().sample());
            // The checkpoints after the replay remove the logs, and then there is the room for that too.
            for (int g = 0; g < GROUPS; g++) {
                int host = h;
                int group = g;
                cluster.await(() -> !cluster.node(host, group).machine().compactionHeld(),
                        "host " + h + " compacts group " + g + " below its reserve");
            }
            assertEquals(StorageSpace.Level.CRITICAL, cluster.node(h, 0).storage().sample());
            assertTrue(least[h].get() > 0, "the volume of host " + h + " would have been full");
        }

        for (var volume : volumes) {
            volume.set(1L << 40);
        }
        for (int g = 0; g < GROUPS; g++) {
            cluster.requireAll(g, written.get(g));
            cluster.put(g, List.of("a", "k", "t").get(g) + "-after", "value", 1000);
        }
    }

    /** Without the room for one voter none starts. The node waits, loses nothing and serves once there is room. */
    @Test
    void aNodeWithoutTheRoomForOneVoterStartsOnceItHasIt() throws Exception {
        waitsForRoom("h", "q");
    }

    /** Voters without the directory of a range wait and go on in the same way. */
    @Test
    void votersWithoutARangeDirectoryWaitForRoomToo() throws Exception {
        waitsForRoom();
    }

    private void waitsForRoom(String... bounds) throws Exception {
        fillLogs(bounds);
        // Asked while no host runs: a log changes its files.
        var needs = new long[HostCluster.HOSTS];
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            needs[h] = need(h);
            volumes[h].set(logs(h) + needs[h] / 2);
            cluster.recover(h);
        }
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            for (int g = 0; g < GROUPS; g++) {
                var status = cluster.status(h, g);
                assertInstanceOf(RestartRoom.NoRoom.class, status.failure(), status::toString);
                assertNull(cluster.node(h, g));
            }
        }
        for (int h = 0; h < HostCluster.HOSTS; h++) {
            volumes[h].addAndGet(2 * needs[h]);
        }
        allServe();
        for (var volume : volumes) {
            volume.set(1L << 40);
        }
        for (int g = 0; g < GROUPS; g++) {
            cluster.requireAll(g, written.get(g));
        }
    }
}
