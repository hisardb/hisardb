package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A bad place on the disk under the image of a voter that stays, while the replaced one is gone (M2B-07). The read before
 * the group ends meets a real EIO. The voter goes on and the group does not end. A Get that meets the same place stops the
 * voter as before (ADR 0007). Runs only on Linux with passwordless sudo, through
 * {@code .github/workflows/disk-faults.yml}.
 */
class ReplaceUnreadableImageDiskFaultIT {
    private static final int A = 0;

    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(300)
    void theVoterGoesOnUntilAnotherOperationMeetsTheError(boolean leads) throws Exception {
        DiskFaultDevice.requireAvailable();
        var steps = new ConcurrentLinkedQueue<String>();
        var written = new TreeMap<String, String>();
        int unreadable = leads ? 0 : 1;
        int gone = 2;
        Files.createDirectory(directory.resolve("host-" + unreadable));
        var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            properties.setLong(RatisPointNode.IMAGE_READ_AGE_KEY, 3_000);
        }, "m");
        try (var device = DiskFaultDevice.create(directory.resolve("disk.img"), cluster.hostRoot(unreadable), 8_192);
                cluster) {
            cluster.steps = (host, step) -> steps.add(host + " " + step);
            cluster.startAll();
            var random = new java.util.Random(1);
            for (int i = 1; i <= 200; i++) {
                byte[] noise = new byte[1_500];
                random.nextBytes(noise);
                String value = java.util.Base64.getEncoder().encodeToString(noise);
                cluster.put(A, "a-noise-" + i, value, i);
                written.put("a-noise-" + i, value);
            }
            cluster.awaitQuiet();
            for (int host = 0; host < 3; host++) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            cluster.lead(A, 0);
            cluster.openSpare();
            cluster.hosts[gone].close();
            cluster.hosts[gone] = null;
            assertEquals(0, cluster.awaitLeader(A, -1));

            final Path table;
            try (var files = Files.walk(cluster.voterRoot(unreadable, A).resolve("checkpoints"))) {
                table = files.filter(file -> file.toString().endsWith(".sst"))
                        .max(java.util.Comparator.comparingLong(file -> file.toFile().length())).orElseThrow();
            }
            device.failReadsOf(table);
            DiskFaultDevice.dropCaches();
            Thread.sleep(3_500);
            String said = assertThrows(Replacement.Unfinished.class, () -> replace(cluster, gone, Duration.ofSeconds(20)))
                    .getMessage();
            System.out.println("M2B-07 bad place on the disk: " + said);
            assertTrue(said.contains("Input/output error") && said.contains(table.getFileName().toString())
                    && said.contains("It stays"), said);
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED") || step.endsWith("RECOVERED")),
                    "nothing changed: " + steps);
            cluster.put(A, "a-after", "x", 1_000);
            written.put("a-after", "x");
            assertEquals(leads ? 1 : 0, cluster.awaitLeader(A, -1), "the one with a whole image leads");
            assertEquals(List.of(), cluster.processStops);

            // The next image has the same table, and nobody forgets the error.
            cluster.node(unreadable, A).takeCheckpoint(30).orElseThrow();
            said = assertThrows(Replacement.Unfinished.class, () -> replace(cluster, gone, Duration.ofSeconds(8)))
                    .getMessage();
            // The other voter may just read its image again, so the last obstacle differs.
            assertTrue(said.contains("Input/output error"), said);
            assertEquals(List.of(), cluster.processStops);

            if (leads) {
                // The exception is only for the read of the image. An operator moves the leadership back, and a client reads.
                var division = cluster.node(1, A).division();
                division.getRaftServer().transferLeadership(new org.apache.ratis.protocol.TransferLeadershipRequest(
                        org.apache.ratis.protocol.ClientId.randomId(), division.getId(), cluster.groupId(A), 1,
                        cluster.id(unreadable), 5_000));
                cluster.await(() -> cluster.awaitLeader(A, -1) == unreadable, "the voter leads again");
                var node = cluster.node(unreadable, A);
                for (var key : written.keySet()) {
                    try {
                        node.submit(new PointCommand.Get(ByteString.copyFromUtf8(key))).get(5, TimeUnit.SECONDS);
                    } catch (ExecutionException | java.util.concurrent.TimeoutException stopped) {
                        break;
                    }
                }
                cluster.await(() -> cluster.processStops.stream().anyMatch(stop -> stop.startsWith(unreadable + ": ")
                        && stop.contains("Input/output error")), "a Get that meets the error stops the voter");
                cluster.processStops.clear();
            }
            device.healWrites();
            cluster.hosts[unreadable].close();
            cluster.recover(unreadable);
            cluster.awaitLeader(A, -1);
            replace(cluster, gone, Duration.ofSeconds(60));
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static Succession replace(HostCluster cluster, int gone, Duration limit) throws Exception {
        return cluster.hosts[HostCluster.SPARE].replace(cluster.voter(HostCluster.SPARE, A),
                cluster.groupId(A).getUuid(), cluster.id(gone).toString(), limit);
    }
}
