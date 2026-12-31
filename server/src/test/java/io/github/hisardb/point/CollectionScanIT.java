package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.client.Bytes;
import io.github.hisardb.client.HisarDbClient;
import io.github.hisardb.client.HisarDbCollection;
import io.github.hisardb.client.HisarDbException;
import io.github.hisardb.client.Key;
import io.github.hisardb.client.Row;
import io.github.hisardb.client.ScanRange;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.v1.CollectionServiceGrpc;
import io.github.hisardb.v1.CreateCollectionRequest;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.OrderedRanges;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Scans of collections through the client library and through the API, over the groups of three nodes (M3-15). */
@Timeout(240)
class CollectionScanIT {
    private static final int GROUPS = 4;
    private static final Duration LONG = Duration.ofSeconds(60);
    /** The lease of the tests that wait for its end. It is longer than the pause between two renewals of the client. */
    private static final long LEASE_MILLIS = 12_000;
    private static final String SHORT_LEASE = "short-lease";

    @TempDir
    Path directory;

    private HostCluster cluster;
    private final List<Server> servers = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private HisarDbClient client;

    @BeforeEach
    void start(TestInfo test) throws Exception {
        cluster = HostCluster.forCollections(directory, GROUPS, properties -> {
            properties.setBoolean(RatisPointHost.SNAPSHOTS_KEY, true);
            if (test.getTags().contains(SHORT_LEASE)) {
                properties.setLong(RatisPointNode.SCAN_LEASE_KEY, LEASE_MILLIS);
            }
        });
        cluster.bootstrapAt = System.currentTimeMillis();
        cluster.startAll();
        serve();
    }

    /** With new ports for clients, so with a new client. */
    private void serve() throws Exception {
        var places = new HashMap<String, String>();
        cluster.peers.forEach(peer -> places.put(peer.getId().toString(), peer.getAddress()));
        for (var host : cluster.running()) {
            host.startSnapshots(places);
        }
        places.clear();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            servers.add(cluster.hosts[host].serveLoopback(Clock.systemUTC()));
            int port = servers.getLast().getPort();
            places.put(cluster.id(host).toString(), "127.0.0.1:" + port);
            channels.add(NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build());
        }
        client = HisarDbClient.open(places, null, Bytes.of(cluster.incarnation.toByteArray()));
    }

    @AfterEach
    void stop() throws Exception {
        try (var all = cluster) {
            client.close();
            channels.forEach(ManagedChannel::shutdownNow);
            for (var server : servers) {
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
            assertEquals(List.of(), all.processStops);
        }
    }

    private static Bytes bytes(String text) {
        return Bytes.utf8(text);
    }

    private static ByteString text(String text) {
        return ByteString.copyFromUtf8(text);
    }

    private static ByteString raw(Bytes bytes) {
        return ByteString.copyFrom(bytes.toByteArray());
    }

    private PointServiceGrpc.PointServiceBlockingStub points(int host) {
        return PointServiceGrpc.newBlockingStub(channels.get(host)).withDeadlineAfter(20, TimeUnit.SECONDS);
    }

    /** With ranges in these groups, in this order. The client library leaves the choice to the cluster. */
    private HisarDbCollection createOrdered(String name, List<String> bounds, Integer... groups) throws Exception {
        CollectionServiceGrpc.newBlockingStub(channels.get(cluster.awaitLeader(0, -1))).withDeadlineAfter(20, TimeUnit.SECONDS)
                .createCollection(CreateCollectionRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setName(name)
                        .setOrdered(OrderedRanges.newBuilder().addAllBounds(bounds.stream().map(CollectionScanIT::text)
                                .toList()).addAllGroups(List.of(groups))).build());
        return client.collection(name, LONG);
    }

    private static CollectionDefinition users(HisarDbCollection users) {
        return CollectionDefinition.hashed(1, raw(users.id()), "users", GROUPS);
    }

    /** A partition whose hash gives it to the group. */
    private static Bytes partitionIn(HisarDbCollection collection, int group) {
        for (int i = 0; ; i++) {
            if (CollectionDefinition.group(users(collection).stored(text("p" + i), ByteString.EMPTY)) == group) {
                return bytes("p" + i);
            }
        }
    }

    private static List<Row> rows(HisarDbCollection collection, ScanRange range) {
        var rows = new ArrayList<Row>();
        try (var scan = collection.scan(range, LONG)) {
            scan.forEachRemaining(rows::add);
        }
        return rows;
    }

    private static String reason(org.junit.jupiter.api.function.Executable call) {
        return assertThrows(HisarDbException.class, call).reason();
    }

    /** Well before the 30 s of a lease are over, so that a view that nobody ended is found. */
    private void clean() throws Exception {
        long begin = System.nanoTime();
        awaitClean();
        assertTrue(System.nanoTime() - begin < TimeUnit.SECONDS.toNanos(15), "views waited for their lease");
    }

    private void awaitClean() throws Exception {
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            for (int group = 0; group < GROUPS; group++) {
                var voter = cluster.node(host, group);
                cluster.await(() -> voter.liveSnapshots() == 0 && voter.scans().size() == 0 && !voter.scans().hold().holds(),
                        "voter " + host + " of group " + group + " keeps nothing");
            }
        }
    }

    /** Two collections with the same keys, against a model of each, through ranges and pages of every size. */
    @Test
    void everyRangeHasExactlyItsRowsInOrder() throws Exception {
        var orders = createOrdered("orders", List.of("g", "p"), 2, 0, 3);
        var single = createOrdered("single", List.of(), 1);
        var users = client.createHashed("users", LONG);
        var random = new Random(15);
        var ordered = new TreeMap<Bytes, Bytes>();
        var partitions = new TreeMap<Bytes, TreeMap<Bytes, Bytes>>();
        var letters = List.of("a", "f", "g", "gz", "h", "o", "p", "pp", "z");
        for (int i = 0; i < 60; i++) {
            var key = bytes(letters.get(random.nextInt(letters.size())) + (random.nextBoolean() ? "" : random.nextInt(9)));
            var value = bytes("order " + i);
            orders.put(Key.of(key), value, LONG);
            single.put(Key.of(key), bytes("single"), LONG);
            ordered.put(key, value);
            var partition = bytes("u" + random.nextInt(8));
            var sort = random.nextInt(6) == 0 ? Bytes.EMPTY : key;
            users.put(Key.of(partition, sort), bytes("user " + i), LONG);
            partitions.computeIfAbsent(partition, any -> new TreeMap<>()).put(sort, bytes("user " + i));
        }
        var bounds = new ArrayList<Bytes>(ordered.keySet());
        letters.forEach(letter -> bounds.add(bytes(letter)));
        bounds.add(null);
        for (int i = 0; i < 60; i++) {
            var from = bounds.get(random.nextInt(bounds.size()));
            var to = bounds.get(random.nextInt(bounds.size()));
            int page = random.nextInt(3) == 0 ? 1_000 : 1 + random.nextInt(5);
            assertEquals(expected(null, ordered, from, to), rows(orders, range(ScanRange.all(), from, to, page)));
            var partition = bytes("u" + random.nextInt(9));
            assertEquals(expected(partition, partitions.getOrDefault(partition, new TreeMap<>()), from, to),
                    rows(users, range(ScanRange.partition(partition), from, to, page)));
        }
        assertEquals(expected(null, ordered, null, null).stream().map(row -> new Row(row.key(), bytes("single"))).toList(),
                rows(single, ScanRange.all().pageRows(7)));
        assertEquals(expected(null, ordered, bytes("g"), bytes("h")), rows(orders, ScanRange.all().prefix(bytes("g"))));

        // All of a hashed collection: each partition in one piece, and its keys in order.
        var all = rows(users, ScanRange.all().pageRows(3));
        var pieces = new ArrayList<Bytes>();
        var seen = new TreeMap<Bytes, List<Row>>();
        for (var row : all) {
            if (pieces.isEmpty() || !pieces.getLast().equals(row.key().partition())) {
                pieces.add(row.key().partition());
            }
            seen.computeIfAbsent(row.key().partition(), any -> new ArrayList<>()).add(row);
        }
        assertEquals(partitions.size(), pieces.size());
        partitions.forEach((partition, rows) -> assertEquals(expected(partition, rows, null, null), seen.get(partition)));
        clean();
    }

    private static ScanRange range(ScanRange range, Bytes from, Bytes to, int page) {
        range = from == null ? range : range.from(from);
        return (to == null ? range : range.to(to)).pageRows(page);
    }

    private static List<Row> expected(Bytes partition, TreeMap<Bytes, Bytes> rows, Bytes from, Bytes to) {
        return rows.entrySet().stream().filter(row -> (from == null || row.getKey().compareTo(from) >= 0)
                && (to == null || row.getKey().compareTo(to) < 0)).sorted(Comparator.comparing(java.util.Map.Entry::getKey))
                .map(row -> new Row(new Key(partition, row.getKey()), row.getValue())).toList();
    }

    @Test
    void aScanStaysAtItsMomentWhileTheCollectionChanges() throws Exception {
        var orders = createOrdered("orders", List.of("g", "p"), 3, 1, 2);
        for (String key : List.of("a", "b", "g", "h", "p", "q")) {
            orders.put(Key.of(bytes(key)), bytes("old"), LONG);
        }
        try (var all = orders.scan(ScanRange.all().pageRows(1), LONG);
                var one = orders.scan(ScanRange.all().from(bytes("g")).to(bytes("p")).pageRows(1), LONG)) {
            assertTrue(all.hasNext() && one.hasNext());
            for (String key : List.of("a", "b", "g", "h", "p", "q")) {
                orders.put(Key.of(bytes(key)), bytes("new"), LONG);
                orders.put(Key.of(bytes(key + "+")), bytes("new"), LONG);
            }
            orders.delete(Key.of(bytes("q")), LONG);
            var seen = new ArrayList<String>();
            all.forEachRemaining(row -> seen.add(row.key().key().toUtf8() + "=" + row.value().toUtf8()));
            one.forEachRemaining(row -> seen.add(row.key().key().toUtf8() + "=" + row.value().toUtf8()));
            assertEquals(List.of("a=old", "b=old", "g=old", "h=old", "p=old", "q=old", "g=old", "h=old"), seen);
        }
        assertEquals(11, rows(orders, ScanRange.all()).size());
        clean();
    }

    /** ADR 0016 decision 5: such a group has no keys of the collection, and OpenScan does not make it learn anything. */
    @Test
    void aGroupThatNeverUsedTheCollectionHasNoRowsOfIt() throws Exception {
        var users = client.createHashed("users", LONG);
        assertEquals(List.of(), rows(users, ScanRange.all()));
        var written = partitionIn(users, 1);
        users.put(Key.of(written, bytes("s")), bytes("v"), LONG);
        assertEquals(List.of(new Row(Key.of(written, bytes("s")), bytes("v"))), rows(users, ScanRange.all()));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            for (int group : new int[] {2, 3}) {
                assertEquals(0, cluster.node(host, group).definitions().all().size(), "group " + group);
            }
        }
        // A scan of one group is a request like the others, and the group learns the collection first.
        var empty = partitionIn(users, 2);
        assertEquals(List.of(), rows(users, ScanRange.partition(empty)));
        assertEquals(1, cluster.node(cluster.awaitLeader(2, -1), 2).definitions().all().size());

        // The first write of a group while a scan is open: the scan began before it.
        var last = partitionIn(users, 3);
        try (var rows = users.scan(ScanRange.all(), LONG)) {
            assertTrue(rows.hasNext());
            users.put(Key.of(last, Bytes.EMPTY), bytes("later"), LONG);
            assertEquals(written, rows.next().key().partition());
            assertFalse(rows.hasNext());
        }
        assertEquals(2, rows(users, ScanRange.all()).size());
        clean();
    }

    /** It lost what group 0 decided, for example after a restore. Its rows belong to nobody knows whom. */
    @Test
    void aGroupThatKnowsAnotherCollectionUnderTheNumberGivesNoView() throws Exception {
        var users = client.createHashed("users", LONG);
        var orders = createOrdered("orders", List.of("m"), 2, 1);
        users.put(Key.of(partitionIn(users, 1), Bytes.EMPTY), bytes("v"), LONG);
        assertEquals(PointResult.Ack.OK, cluster.node(cluster.awaitLeader(2, -1), 2).submit(new PointCommand.Define(
                CollectionDefinition.hashed(1, DefinitionsTest.identity(77), "another", GROUPS))).get(20, TimeUnit.SECONDS));
        assertEquals("SCAN_SNAPSHOT_UNAVAILABLE", reason(() -> users.scan(ScanRange.all(), Duration.ofSeconds(16)).hasNext()));
        assertEquals("COLLECTION_REFUSED", reason(() -> users.scan(ScanRange.partition(partitionIn(users, 2)), LONG).hasNext()));

        // What does not need that part goes on, also in the same group.
        assertEquals(1, rows(users, ScanRange.partition(partitionIn(users, 1))).size());
        orders.put(Key.of(bytes("a")), bytes("1"), LONG);
        orders.put(Key.of(bytes("z")), bytes("2"), LONG);
        assertEquals(List.of("a", "z"), rows(orders, ScanRange.all()).stream().map(row -> row.key().key().toUtf8()).toList());
        clean();
    }

    /**
     * What a group without the definition says about its rows is only as good as the reason for it: it has none, because a
     * write needs the definition before it. Here that is not so. The scan fails, and no caller takes the rows for missing.
     * After the next start the group says nothing at all.
     */
    @Test
    void aGroupThatLostTheDefinitionButHasRowsNeverGivesAnEmptyPart() throws Exception {
        var orders = createOrdered("orders", List.of("g", "p"), 2, 1, 3);
        for (String key : List.of("a", "b", "g", "p")) {
            orders.put(Key.of(bytes(key)), bytes("1"), LONG);
        }
        long written = cluster.node(cluster.awaitLeader(2, -1), 2).machine().getLastAppliedTermIndex().getIndex();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            var machine = cluster.node(host, 2).machine();
            cluster.await(() -> machine.getLastAppliedTermIndex().getIndex() >= written, "every voter has the rows");
            var store = CollectionsIT.field(machine, "store");
            ((org.rocksdb.RocksDB) CollectionsIT.field(store, "db")).delete(
                    (org.rocksdb.ColumnFamilyHandle) CollectionsIT.field(store, "metadata"), Definitions.key(1));
            CollectionsIT.set(store, "definitions", Definitions.NONE);
        }
        long began = System.nanoTime();
        for (var range : List.of(ScanRange.all(), ScanRange.all().pageRows(1), ScanRange.all().from(bytes("b")))) {
            assertEquals("COLLECTION_REFUSED", reason(() -> rows(orders, range)));
        }
        assertTrue(System.nanoTime() - began < LONG.toNanos(), "asking again would not help");
        assertEquals(List.of("g", "p"), keys(rows(orders, ScanRange.all().from(bytes("g")))));
        // Where the group really has no row, the scan is right.
        assertEquals(List.of("g", "p"), keys(rows(orders, ScanRange.all().from(bytes("c")))));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            assertEquals(List.of(), List.copyOf(cluster.node(host, 2).definitions().all()), "the scan taught it nothing");
            cluster.node(host, 2).takeCheckpoint(30).orElseThrow();
        }

        client.close();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            servers.get(host).shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            cluster.hosts[host].close();
        }
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            int at = host;
            cluster.openHost(host);
            cluster.hosts[host].announce(java.util.stream.IntStream.range(0, GROUPS)
                    .mapToObj(group -> cluster.voter(at, group)).toList());
            for (int group = 0; group < GROUPS; group++) {
                var voter = cluster.voter(host, group);
                if (group == 2) {
                    var refused = assertThrows(java.io.IOException.class, () -> cluster.hosts[at].recover(voter));
                    assertTrue(refused.getMessage().contains("does not know the collection with the number 1"),
                            refused.getMessage());
                } else {
                    cluster.hosts[host].recover(voter);
                }
            }
        }
        serve();
        var again = client.collection("orders", LONG);
        assertEquals("SCAN_SNAPSHOT_UNAVAILABLE", reason(() -> again.scan(ScanRange.all(), Duration.ofSeconds(16)).hasNext()));
        assertEquals(List.of("g", "p"), keys(rows(again, ScanRange.all().from(bytes("g")))), "the other groups serve");
    }

    private static List<String> keys(List<Row> rows) {
        return rows.stream().map(row -> row.key().key().toUtf8()).toList();
    }

    @Test
    void aGroupThatChangesItsLeaderEndsItsScans() throws Exception {
        var orders = createOrdered("orders", List.of("g", "p"), 2, 1, 3);
        for (String key : List.of("a", "b", "c", "g", "p")) {
            orders.put(Key.of(bytes(key)), bytes("1"), LONG);
        }
        for (var range : List.of(ScanRange.all().pageRows(1), ScanRange.all().to(bytes("d")).pageRows(1))) {
            try (var rows = orders.scan(range, LONG)) {
                assertEquals("a", rows.next().key().key().toUtf8());
                int leader = cluster.awaitLeader(2, -1);
                cluster.lead(2, (leader + 1) % HostCluster.HOSTS);
                cluster.await(() -> !cluster.node(leader, 2).isLeader(), "the former leader knows");
                assertEquals("SCAN_RESTART_REQUIRED", reason(() -> {
                    while (rows.hasNext()) {
                        rows.next();
                    }
                }));
            }
            assertEquals(range.toString().contains("to") ? 3 : 5, rows(orders, range).size());
        }
        clean();
    }

    /** The reader is slower than the lease, and the client gives signs meanwhile. Nobody does for a scan that is forgotten. */
    @Test
    @Tag(SHORT_LEASE)
    void aSlowReaderKeepsItsScanAndAForgottenOneEnds() throws Exception {
        var orders = createOrdered("orders", List.of("g", "p"), 2, 1, 3);
        for (String key : List.of("a", "b", "g", "p")) {
            orders.put(Key.of(bytes(key)), bytes("old"), LONG);
        }
        try (var rows = orders.scan(ScanRange.all().pageRows(1), LONG)) {
            assertEquals("a", rows.next().key().key().toUtf8());
            orders.put(Key.of(bytes("p")), bytes("new"), LONG);
            Thread.sleep(2 * LEASE_MILLIS + 1_000);
            var left = new ArrayList<String>();
            rows.forEachRemaining(row -> left.add(row.key().key().toUtf8() + "=" + row.value().toUtf8()));
            assertEquals(List.of("b=old", "g=old", "p=old"), left);
        }
        clean();
        orders.scan(ScanRange.all().pageRows(1), LONG).next();
        cluster.await(() -> {
            System.gc();
            return views() == 0;
        }, "the views of the forgotten scan end");
        clean();
    }

    private int views() {
        int views = 0;
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            for (int group = 0; group < GROUPS; group++) {
                views += cluster.node(host, group).scans().size();
            }
        }
        return views;
    }

    @Test
    void whatIsNoScanIsRefusedAndPinsNothing() throws Exception {
        var users = client.createHashed("users", LONG);
        var orders = createOrdered("orders", List.of("m"), 2, 1);
        orders.put(Key.of(bytes("a")), bytes("1"), LONG);
        int leader = cluster.awaitLeader(2, -1);
        var start = ScanStart.newBuilder().setClusterIncarnation(cluster.incarnation).setCollection(raw(orders.id()))
                .setLimit(5);
        refused(Status.Code.FAILED_PRECONDITION, "SCAN_CROSSES_GROUPS", () -> scan(leader, start.clone().setGroup(2)));
        var wrong = refused(Status.Code.FAILED_PRECONDITION, "WRONG_GROUP",
                () -> scan(leader, start.clone().setGroup(2).setLower(text("n"))));
        assertEquals("1", wrong.getTrailers().get(HostRpcService.RIGHT_GROUP));
        refused(Status.Code.INVALID_ARGUMENT, null, () -> scan(leader, start.clone().setGroup(2).setPartition(text("p"))));
        refused(Status.Code.INVALID_ARGUMENT, null, () -> scan(leader, start.clone().setGroup(2).setLimit(0)));
        assertEquals(0, scan(leader, start.clone().setGroup(2).setLower(text("b")).setUpper(text("b"))).getRowsCount());

        for (int host = 0; host < HostCluster.HOSTS; host++) {
            int at = host;
            refused(Status.Code.FAILED_PRECONDITION, "CLUSTER_MISMATCH",
                    () -> open(at, start.clone().setClusterIncarnation(PointFaultCluster.newIncarnation())));
            refused(Status.Code.NOT_FOUND, "COLLECTION_UNKNOWN",
                    () -> open(at, start.clone().setCollection(DefinitionsTest.identity(9))));
            refused(Status.Code.INVALID_ARGUMENT, null, () -> open(at, start.clone().clearCollection()));
            refused(Status.Code.INVALID_ARGUMENT, null, () -> open(at, start.clone().setPartition(text("p"))));
            refused(Status.Code.INVALID_ARGUMENT, null, () -> open(at, start.clone().setCollection(raw(users.id()))
                    .setLower(text("a"))));
            assertEquals(0, open(at, start.clone().setLower(text("a")).setUpper(text("a"))).getPartsCount());
            var parts = open(at, start.clone().setLower(text("b"))).getPartsList();
            assertEquals(List.of("2 b..m", "1 m.."), parts.stream().map(part -> part.getGroup() + " "
                    + part.getLower().toStringUtf8() + ".." + part.getUpper().toStringUtf8()).toList());
            assertFalse(parts.getLast().hasUpper());
            parts.forEach(part -> points(host(part.getNode())).closeScan(io.github.hisardb.v1.CloseScanRequest.newBuilder()
                    .setContinuation(part.getToken()).build()));
        }
        clean();
    }

    private int host(String node) {
        for (int host = 0; ; host++) {
            if (cluster.id(host).toString().equals(node)) {
                return host;
            }
        }
    }

    private io.github.hisardb.v1.ScanResponse scan(int host, ScanStart.Builder start) {
        return points(host).scan(ScanRequest.newBuilder().setStart(start).build());
    }

    private io.github.hisardb.v1.OpenScanResponse open(int host, ScanStart.Builder start) {
        return points(host).openScan(OpenScanRequest.newBuilder().setStart(start).build());
    }

    private static StatusRuntimeException refused(Status.Code code, String reason,
            org.junit.jupiter.api.function.Executable call) {
        var refused = assertThrows(StatusRuntimeException.class, call);
        assertEquals(code + " " + reason, refused.getStatus().getCode() + " " + (refused.getTrailers() == null ? null
                : refused.getTrailers().get(PointRpcService.REJECTION_REASON)), refused::toString);
        return refused;
    }

    /**
     * At any point: while the node looks for the definition, while it searches a snapshot, while its answer goes out. If the
     * answer had left before the client did, only the lease ends its views. The two tests below have the points at which a
     * node has to end them itself.
     */
    @Test
    @Tag(SHORT_LEASE)
    void aClientThatLeavesKeepsNothingForLongerThanALease() throws Exception {
        for (int round = 0; round < 40; round++) {
            // A new one, which the other nodes do not know yet.
            var orders = createOrdered("c" + round, List.of("g", "p"), 2, 1, 3);
            var request = OpenScanRequest.newBuilder().setStart(ScanStart.newBuilder()
                    .setClusterIncarnation(cluster.incarnation).setCollection(raw(orders.id())).setLimit(1)).build();
            var calls = new ArrayList<com.google.common.util.concurrent.ListenableFuture<?>>();
            for (var channel : channels) {
                calls.add(PointServiceGrpc.newFutureStub(channel).openScan(request));
            }
            Thread.sleep(round);
            calls.forEach(call -> call.cancel(true));
        }
        awaitClean();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            cluster.isolate(host, 3);
        }
        var orders = client.collection("c0", LONG);
        assertEquals("SCAN_SNAPSHOT_UNAVAILABLE", reason(() -> orders.scan(ScanRange.all(), Duration.ofSeconds(16)).hasNext()));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            cluster.heal(host, 3);
        }
        assertEquals(Collections.emptyList(), rows(orders, ScanRange.all()));
        clean();
    }

    private OpenScanRequest wholeOf(HisarDbCollection collection) {
        return OpenScanRequest.newBuilder().setStart(ScanStart.newBuilder().setClusterIncarnation(cluster.incarnation)
                .setCollection(raw(collection.id())).setLimit(1)).build();
    }

    /** One group cannot take part when the client leaves. A search that went on would find a snapshot soon after. */
    @Test
    void aClientThatLeavesEndsTheSearch() throws Exception {
        var orders = createOrdered("orders", List.of("g", "p"), 2, 1, 3);
        assertEquals(List.of(), rows(orders, ScanRange.all()));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            cluster.isolate(host, 3);
        }
        var calls = new ArrayList<com.google.common.util.concurrent.ListenableFuture<?>>();
        for (var channel : channels) {
            calls.add(PointServiceGrpc.newFutureStub(channel).openScan(wholeOf(orders)));
        }
        cluster.await(() -> !OpenScanIT.idle(cluster), "a coordinator works on them");
        long before = OpenScanIT.taken(cluster);
        calls.forEach(call -> assertTrue(call.cancel(true)));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            cluster.heal(host, 3);
        }
        Thread.sleep(SnapshotRouter.LONGEST);
        assertEquals(before, OpenScanIT.taken(cluster), "a search went on");
        clean();
        assertEquals(List.of(), rows(orders, ScanRange.all()));
    }

    @Test
    void aClientThatLeavesWhileItsAnswerGoesOutKeepsNothing() throws Exception {
        var orders = createOrdered("orders", List.of("g", "p"), 2, 1, 3);
        var sending = new java.util.concurrent.CompletableFuture<Integer>();
        var server = cluster.hosts[0].serveLoopback(Clock.systemUTC(), new io.grpc.ServerInterceptor() {
            @Override
            public <Q, A> io.grpc.ServerCall.Listener<Q> interceptCall(io.grpc.ServerCall<Q, A> call,
                    io.grpc.Metadata headers, io.grpc.ServerCallHandler<Q, A> next) {
                return next.startCall(new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<>(call) {
                    @Override
                    public void sendMessage(A message) {
                        sending.complete(views());
                        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                        while (!isCancelled() && System.nanoTime() < until) {
                            Thread.onSpinWait();
                        }
                        super.sendMessage(message);
                    }
                }, headers);
            }
        });
        var channel = NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build();
        try {
            var call = PointServiceGrpc.newFutureStub(channel).openScan(wholeOf(orders));
            assertEquals(3, sending.get(20, TimeUnit.SECONDS), "a view in each group");
            assertTrue(call.cancel(true));
            clean();
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }
}
