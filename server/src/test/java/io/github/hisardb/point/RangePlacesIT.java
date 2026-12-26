package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.OpenScanResponse;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Clients, scans and foundings find a range that went on in another group, on other nodes (ADR 0014 decision 9). */
@Timeout(300)
class RangePlacesIT {
    private static final int SPARE = HostCluster.SPARE;
    private static final Duration LIMIT = Duration.ofSeconds(90);

    @TempDir
    Path directory;

    private final Map<String, String> written = new TreeMap<>();
    private final Map<String, String> addresses = new HashMap<>();

    /** Three groups, of which the spare node gets voters later. All nodes know each other. */
    private HostCluster cluster() throws Exception {
        var cluster = new HostCluster(directory, 3, properties -> {
            HostCluster.installing(properties);
            properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
        }, "1", "2");
        cluster.startAll();
        cluster.openSpare();
        for (int host = 0; host <= SPARE; host++) {
            addresses.put(cluster.id(host).toString(), cluster.peer(host).getAddress());
        }
        for (var host : cluster.running()) {
            host.startSnapshots(addresses);
        }
        for (int group = 0; group < 3; group++) {
            for (int row = 0; row < 5; row++) {
                String key = group + "-" + row;
                cluster.put(group, key, "value " + key, 10 * group + row + 1);
                written.put(key, "value " + key);
            }
        }
        cluster.awaitQuiet();
        return cluster;
    }

    private static Succession replace(HostCluster cluster, int group, int gone, int host, UUID now) throws Exception {
        return cluster.hosts[host].replace(cluster.voter(host, group), now, cluster.id(gone).toString(), LIMIT);
    }

    private static GetRequest get(String key) {
        return GetRequest.newBuilder().setKey(ByteString.copyFromUtf8(key)).build();
    }

    /** Starts at {@code first} and goes where the refusals point, as a client that has only the map. */
    private static GetResponse follow(HostCluster cluster, OpenScanIT.Clients clients, int first, String key)
            throws Exception {
        int host = first;
        StatusRuntimeException last = null;
        for (int tries = 0; tries < 100; tries++) {
            try {
                return clients.stub(host).get(get(key));
            } catch (StatusRuntimeException refused) {
                assertEquals(Status.Code.UNAVAILABLE, refused.getStatus().getCode(), refused.toString());
                last = refused;
                String hint = refused.getTrailers() == null ? null
                        : refused.getTrailers().get(PointRpcService.LEADER_HINT);
                if (hint != null) {
                    host = 0;
                    while (!cluster.id(host).toString().equals(hint)) {
                        host++;
                    }
                }
                Thread.sleep(50);
            }
        }
        throw new AssertionError("The client did not find " + key, last);
    }

    private static List<String> rows(OpenScanIT.Clients clients, OpenScanResponse opened) {
        var rows = new ArrayList<String>();
        for (var part : opened.getPartsList()) {
            var page = clients.of(part).scan(ScanRequest.newBuilder().setContinuation(part.getToken()).build());
            assertFalse(page.hasContinuation());
            page.getRowsList().forEach(row -> rows.add(row.getKey().toStringUtf8() + "="
                    + row.getValue().toStringUtf8()));
        }
        return rows;
    }

    /** No snapshot in time, or one that ended with the leader or the group that had it. */
    private static void requireRetryable(StatusRuntimeException refused) {
        String reason = refused.getTrailers() == null ? null
                : refused.getTrailers().get(PointRpcService.REJECTION_REASON);
        assertTrue(refused.getStatus().getCode() == Status.Code.UNAVAILABLE
                || PointRpcService.SCAN_RESTART_REQUIRED.equals(reason), refused.toString());
    }

    private static OpenScanRequest everything() {
        return OpenScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLimit(100)).build();
    }

    /** One scan of all groups, opened by {@code host}, gives everything. */
    private void requireAll(HostCluster cluster, OpenScanIT.Clients clients, int host) throws Exception {
        var rows = new java.util.concurrent.atomic.AtomicReference<List<String>>();
        cluster.await(() -> {
            try {
                rows.set(rows(clients, clients.stub(host).openScan(everything())));
                return true;
            } catch (StatusRuntimeException soon) {
                requireRetryable(soon);
                return false;
            }
        }, "a scan from host " + host);
        assertEquals(written.entrySet().stream().map(row -> row.getKey() + "=" + row.getValue()).toList(), rows.get());
    }

    @Test
    void clientsAndScansFollowARangeToANodeOutsideTheMap() throws Exception {
        try (var cluster = cluster(); var clients = new OpenScanIT.Clients(cluster)) {
            // Nobody has asked these nodes anything yet, so the nodes that give the parts were never asked for their ranges.
            requireAll(cluster, clients, SPARE);
            int gone = cluster.awaitLeader(0, -1);
            var first = replace(cluster, 0, gone, SPARE, cluster.groupId(0).getUuid());
            // It hears of it from the others, also as a node whose voter is not named any more.
            cluster.await(() -> !cluster.hosts[gone].places().at(cluster.groupId(0).getUuid()).nodes()
                    .contains(cluster.id(gone).toString()), "the node knows that it lost the range");
            var refused = assertThrows(StatusRuntimeException.class, () -> clients.stub(gone).get(get("0-1")));
            assertEquals(HostRpcService.GROUP_NOT_ON_NODE, refused.getTrailers().get(PointRpcService.REJECTION_REASON));
            assertEquals(first.preferredLeader(), refused.getTrailers().get(PointRpcService.LEADER_HINT));

            // Whatever node the client begins with, and also if the new one leads.
            for (int leader : new int[] {(gone + 1) % 3, SPARE}) {
                cluster.await(() -> cluster.node(SPARE, 0) != null && cluster.node(SPARE, 0).logProgress().committed() > 0,
                        "the new voter follows");
                cluster.lead(0, leader);
                for (int host = 0; host <= SPARE; host++) {
                    assertEquals("value 0-1", follow(cluster, clients, host, "0-1").getValue().toStringUtf8());
                    requireAll(cluster, clients, host);
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The group of a range ends while scans of all groups are opened one after another, from every node. */
    @Test
    void aScanThatMeetsTheEndOfAGroupIsNotHeldUp() throws Exception {
        try (var cluster = cluster(); var clients = new OpenScanIT.Clients(cluster)) {
            var stop = new AtomicBoolean();
            var expected = written.entrySet().stream().map(row -> row.getKey() + "=" + row.getValue()).toList();
            var opened = new java.util.concurrent.atomic.AtomicInteger();
            var scans = new ArrayList<java.util.concurrent.CompletableFuture<Void>>();
            for (int host = 0; host <= SPARE; host++) {
                int from = host;
                scans.add(java.util.concurrent.CompletableFuture.runAsync(() -> {
                    while (!stop.get()) {
                        try {
                            var scan = clients.stub(from).openScan(everything());
                            opened.incrementAndGet();
                            assertEquals(expected, rows(clients, scan));
                        } catch (StatusRuntimeException refused) {
                            requireRetryable(refused);
                        }
                    }
                }));
            }
            cluster.await(() -> opened.get() > 20, "scans run");
            var now = cluster.groupId(1).getUuid();
            int gone = 0;
            for (int host : new int[] {SPARE, 0}) {
                now = replace(cluster, 1, gone, host, now).successor();
                gone = host == SPARE ? 1 : gone;
                int before = opened.get();
                cluster.await(() -> opened.get() > before + 20, "scans run in the next group");
            }
            stop.set(true);
            for (var scan : scans) {
                scan.get(60, TimeUnit.SECONDS);
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** All that a first voter knew is gone, and the operator founds the range again on its node. */
    @Test
    void aRangeThatWentOnIsNotFoundedAgain() throws Exception {
        try (var cluster = cluster()) {
            var step = replace(cluster, 0, 0, SPARE, cluster.groupId(0).getUuid());
            cluster.put(0, "0-9", "after", 900);
            cluster.await(() -> cluster.status(0, 0).state() == RatisPointHost.State.ENDED, "the replaced voter ended");
            cluster.await(() -> {
                try {
                    cluster.hosts[0].delete(cluster.voter(0, 0));
                    return true;
                } catch (StorageErrors.CheckFailed soon) {
                    return false;
                }
            }, "the replaced voter is deleted");
            assertEquals(step.voters().stream().map(Succession.Voter::node).toList(),
                    cluster.hosts[0].places().at(cluster.groupId(0).getUuid()).nodes());
            // Also a node that has just started, and knows only what the others say.
            cluster.hosts[0].close();
            cluster.openHost(0);
            var refused = assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[0].found(cluster.voter(0, 0)));
            assertTrue(refused.getMessage().contains("not founded again"), refused.getMessage());
            assertEquals(List.of(), cluster.processStops);
        }
    }
}
