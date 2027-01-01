package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.client.Bytes;
import io.github.hisardb.client.HisarDbClient;
import io.github.hisardb.client.HisarDbCollection;
import io.github.hisardb.client.HisarDbException;
import io.github.hisardb.client.Key;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.v1.CollectionServiceGrpc;
import io.github.hisardb.v1.CreateCollectionRequest;
import io.github.hisardb.v1.DescribeCollectionRequest;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.ListCollectionsRequest;
import io.github.hisardb.v1.OrderedRanges;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Collections through the API and the client library, also while copies cannot be reached (ADR 0016 decisions 4 and 5). */
@Timeout(240)
class CollectionApiIT {
    private static final int GROUPS = 3;
    private static final int FIRST = CollectionCatalog.FIRST;
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final Duration SHORT = Duration.ofSeconds(4);

    @TempDir
    Path directory;

    private HostCluster cluster;
    private final Server[] servers = new Server[HostCluster.HOSTS];
    private final io.grpc.ManagedChannel[] channels = new io.grpc.ManagedChannel[HostCluster.HOSTS];
    private final NodeStatus[] statuses = new NodeStatus[HostCluster.HOSTS];
    private HisarDbClient client;

    @BeforeEach
    void start() throws Exception {
        cluster = HostCluster.forCollections(directory, GROUPS, properties -> {});
        cluster.bootstrapAt = System.currentTimeMillis();
        cluster.startAll();
        var places = new TreeMap<String, String>();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            servers[host] = cluster.hosts[host].serveLoopback(Clock.systemUTC());
            places.put(cluster.id(host).toString(), "127.0.0.1:" + servers[host].getPort());
            channels[host] = NettyChannelBuilder.forAddress("127.0.0.1", servers[host].getPort()).usePlaintext().build();
        }
        client = HisarDbClient.open(places, null, Bytes.of(cluster.incarnation.toByteArray()));
    }

    @AfterEach
    void stop() throws Exception {
        SoftwareVersion.pretended = null;
        try (var all = cluster) {
            client.close();
            for (var status : statuses) {
                if (status != null) {
                    status.close();
                }
            }
            for (var channel : channels) {
                channel.shutdownNow();
            }
            for (var server : servers) {
                server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
            }
            assertEquals(List.of(), all.processStops);
        }
    }

    /** For the client library, whose API has nothing of Protobuf. */
    private static Bytes bytes(String text) {
        return Bytes.utf8(text);
    }

    private static ByteString raw(Bytes bytes) {
        return ByteString.copyFrom(bytes.toByteArray());
    }

    private static ByteString text(String text) {
        return ByteString.copyFromUtf8(text);
    }

    private CollectionServiceGrpc.CollectionServiceBlockingStub collections(int host) {
        return CollectionServiceGrpc.newBlockingStub(channels[host])
                .withDeadlineAfter(20, TimeUnit.SECONDS);
    }

    private PointServiceGrpc.PointServiceBlockingStub points(int host) {
        return PointServiceGrpc.newBlockingStub(channels[host])
                .withDeadlineAfter(20, TimeUnit.SECONDS);
    }

    private static void assertRefused(Status.Code code, String reason, org.junit.jupiter.api.function.Executable call) {
        var refused = assertThrows(StatusRuntimeException.class, call);
        assertEquals(code + " " + reason, refused.getStatus().getCode() + " " + (refused.getTrailers() == null ? null
                : refused.getTrailers().get(PointRpcService.REJECTION_REASON)), refused::toString);
    }

    private static HisarDbException assertFails(String reason, org.junit.jupiter.api.function.Executable call) {
        var failed = assertThrows(HisarDbException.class, call);
        assertEquals(reason, failed.reason(), failed::toString);
        return failed;
    }

    /** The groups of an ordered collection, which the client library does not show. */
    private List<Integer> groups(HisarDbCollection collection) throws Exception {
        return collections(cluster.awaitLeader(FIRST, -1)).describeCollection(DescribeCollectionRequest.newBuilder()
                .setClusterIncarnation(cluster.incarnation).setId(raw(collection.id())).build()).getCollection().getOrdered()
                .getGroupsList();
    }

    /** A partition whose hash gives it to the group. */
    private static Key partitionIn(HisarDbCollection collection, int group) {
        for (int i = 0; ; i++) {
            var stored = CollectionDefinition.hashed(1, raw(collection.id()), "any", GROUPS)
                    .stored(text("p" + i), ByteString.EMPTY);
            if (CollectionDefinition.group(stored) == group) {
                return Key.of(bytes("p" + i), bytes("sort"));
            }
        }
    }

    private int known(int host, int group) {
        return cluster.node(host, group).definitions().all().size();
    }

    /** The voters of the group on these hosts stop for good, and the rest of their nodes goes on. */
    private void stopVoters(int group, int... hosts) throws Exception {
        for (int host : hosts) {
            cluster.onApply(host, group, (term, index, command) -> {
                if (command != null) {
                    throw new Definitions.Mismatch("A test says so.");
                }
            });
        }
        long until = System.nanoTime() + LONG.toNanos();
        for (int host : hosts) {
            while (cluster.status(host, group).state() != RatisPointHost.State.STOPPED) {
                assertTrue(System.nanoTime() < until, "the voters stop");
                for (int any = 0; any < HostCluster.HOSTS; any++) {
                    var node = cluster.node(any, group);
                    if (node != null) {
                        node.confirm();
                    }
                }
                Thread.sleep(50);
            }
        }
    }

    @Test
    void createdDescribedListedAndUsed() throws Exception {
        var orders = client.createOrdered("orders", List.of(bytes("g"), bytes("p")), LONG);
        var users = client.createHashed("users", LONG);
        assertEquals(List.of("orders", "users"), client.collections(LONG));
        assertEquals(orders.id(), client.collection("orders", LONG).id());
        assertTrue(users.isHashed() && !orders.isHashed());
        assertEquals(List.of(bytes("g"), bytes("p")), orders.bounds());
        assertEquals(16, users.id().size());

        // The same again, also with the groups that the cluster chose.
        assertEquals(orders.id(), client.createOrdered("orders", List.of(bytes("g"), bytes("p")), LONG).id());
        assertEquals(users.id(), client.createHashed("users", LONG).id());
        assertFalse(assertFails("COLLECTION_EXISTS", () -> client.createHashed("orders", LONG)).outcomeUnknown());
        assertFails("COLLECTION_EXISTS", () -> client.createOrdered("orders", List.of(bytes("h"), bytes("p")), LONG));

        // One key in all groups and in both collections, and in the partitions that begin alike.
        var written = new TreeMap<String, Bytes>();
        for (String key : List.of("a", "g", "m", "p", "z")) {
            orders.put(Key.of(bytes(key)), bytes("order " + key), LONG);
            users.put(Key.of(bytes(key), Bytes.EMPTY), bytes("user " + key), LONG);
            users.put(Key.of(bytes(key), bytes("x")), bytes("user x " + key), LONG);
            users.put(Key.of(bytes(key + "x"), Bytes.EMPTY), Bytes.EMPTY, LONG);
        }
        for (String key : List.of("a", "g", "m", "p", "z")) {
            assertEquals(Optional.of(bytes("order " + key)), orders.get(Key.of(bytes(key)), LONG));
            assertEquals(Optional.of(bytes("user " + key)), users.get(Key.of(bytes(key), Bytes.EMPTY), LONG));
            assertEquals(Optional.of(bytes("user x " + key)), users.get(Key.of(bytes(key), bytes("x")), LONG));
            assertEquals(Optional.of(Bytes.EMPTY), users.get(Key.of(bytes(key + "x"), Bytes.EMPTY), LONG));
        }
        orders.delete(Key.of(bytes("g")), LONG);
        assertEquals(Optional.empty(), orders.get(Key.of(bytes("g")), LONG));
        assertEquals(Optional.of(bytes("user g")), users.get(Key.of(bytes("g"), Bytes.EMPTY), LONG));
        assertThrows(IllegalArgumentException.class, () -> orders.get(Key.of(bytes("g"), bytes("h")), LONG));
        assertThrows(IllegalArgumentException.class, () -> users.get(Key.of(bytes("g")), LONG));

        // A write that is sent again happens once.
        var first = orders.newPut(Key.of(bytes("k")), bytes("1"));
        orders.send(first, LONG);
        orders.put(Key.of(bytes("k")), bytes("2"), LONG);
        orders.send(first, LONG);
        assertEquals(Optional.of(bytes("2")), orders.get(Key.of(bytes("k")), LONG));
    }

    /** A node that comes back elsewhere is found again, although nothing ended the connections to its old machine (M3-01). */
    @Test
    void aConnectionThatFallsSilentIsGivenUp() throws Exception {
        var relays = new ArrayList<FreezingRelay>();
        try {
            var places = new TreeMap<String, String>();
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                relays.add(new FreezingRelay("127.0.0.1:" + servers[host].getPort()));
                places.put(cluster.id(host).toString(), relays.get(host).address());
            }
            try (var far = HisarDbClient.open(places, null, Bytes.of(cluster.incarnation.toByteArray()))) {
                var users = far.createHashed("far", LONG);
                for (int i = 0; i < 20; i++) {
                    users.put(Key.of(bytes("p" + i), Bytes.EMPTY), bytes("1"), LONG);
                }
                relays.forEach(FreezingRelay::freezeOpen);
                long began = System.nanoTime();
                users.put(Key.of(bytes("p0"), Bytes.EMPTY), bytes("2"), LONG);
                long seconds = Duration.ofNanos(System.nanoTime() - began).toSeconds();
                assertTrue(seconds < 30, "the calls took the new connection after " + seconds + " s");
                assertEquals(Optional.of(bytes("2")), users.get(Key.of(bytes("p0"), Bytes.EMPTY), LONG));
            }
        } finally {
            for (var relay : relays) {
                relay.close();
            }
        }
    }

    /**
     * What a node reports of its voter is what requests meet there (M3-01): while it is fenced, and until the next
     * instance serves, both say no. Only answers between two equal reports count, because the state changes in between.
     */
    @Test
    void theReportedStateIsWhatRequestsMeet() throws Exception {
        var orders = client.createOrdered("gate", List.of(bytes("g"), bytes("p")), LONG);
        orders.put(Key.of(bytes("a")), bytes("1"), LONG);
        int group = groups(orders).getFirst();
        int host = cluster.awaitLeader(group, -1);
        var range = cluster.groupId(group);
        // What /ready shows. It looks at the voters twice a second.
        var addresses = new TreeMap<String, String>();
        for (int other = 0; other < HostCluster.HOSTS; other++) {
            addresses.put(cluster.id(other).toString(), cluster.peer(other).getAddress());
        }
        for (int other = 0; other < HostCluster.HOSTS; other++) {
            cluster.hosts[other].introduce(addresses);
            statuses[other] = new NodeStatus(cluster.hosts[other], cluster.mapOf(other), () -> null, () -> null);
            cluster.hosts[other].tells(statuses[other]);
            statuses[other].start();
        }
        var status = statuses[host];
        cluster.await(() -> status.missing().isEmpty(), "the node is ready");
        var get = GetRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setCollection(raw(orders.id()))
                .setGroup(group).setKey(text("a")).build();
        var serves = reported(host, range);
        assertTrue(serves.voter().serving() && serves.voter().leads(), serves::toString);
        assertEquals("1", points(host).get(get).getValue().toStringUtf8());

        var fenced = new java.util.concurrent.CountDownLatch(1);
        var goOn = new java.util.concurrent.CountDownLatch(1);
        cluster.hosts[host].onStep((at, step) -> {
            if (at.equals(range) && step == RatisPointHost.Step.FENCED) {
                fenced.countDown();
                goOn.await();
            }
        });
        var failing = Thread.ofPlatform().daemon().start(
                () -> cluster.node(host, group).machine().failStopDivision("test", null));
        int refused = 0;
        boolean again = false;
        try {
            assertTrue(fenced.await(20, TimeUnit.SECONDS));
            for (long until = System.nanoTime() + LONG.toNanos(); !again; ) {
                assertTrue(System.nanoTime() < until, () -> "the voter serves again: " + reported(host, range));
                var before = reported(host, range);
                Status.Code answer = Status.Code.OK;
                try {
                    points(host).get(get);
                } catch (StatusRuntimeException failed) {
                    answer = failed.getStatus().getCode();
                }
                var after = reported(host, range);
                if (!before.voter().serving() && !after.voter().serving()) {
                    assertEquals(Status.Code.UNAVAILABLE, answer, before + " and " + after);
                    if (++refused == 5) {
                        cluster.await(() -> status.missing().toString().contains("does not serve in group 1: retiring"),
                                "the node is not ready any more");
                        goOn.countDown();
                    }
                }
                again = before.voter().serving() && after.voter().serving();
                if (again && before.instance() == after.instance() && before.voter().leads() && after.voter().leads()) {
                    assertEquals(Status.Code.OK, answer, before + " and " + after);
                }
                Thread.sleep(5);
            }
        } finally {
            goOn.countDown();
            failing.join();
        }
        assertTrue(refused >= 5, "requests met the fenced voter: " + refused);
        cluster.await(() -> status.missing().isEmpty(), "the node is ready again");
        assertEquals(Optional.of(bytes("1")), orders.get(Key.of(bytes("a")), LONG));
    }

    private Readiness.Own reported(int host, org.apache.ratis.protocol.RaftGroupId range) {
        return cluster.hosts[host].voters().stream().filter(own -> own.voter().range().equals(range.getUuid())).findFirst()
                .orElseThrow();
    }

    @Test
    void whatCannotBeACollectionIsRefusedBeforeItIsProposed() throws Exception {
        int leader = cluster.awaitLeader(FIRST, -1);
        var create = CreateCollectionRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setName("c");
        for (var ranges : List.of(
                OrderedRanges.newBuilder().addGroups(GROUPS),
                OrderedRanges.newBuilder().addBounds(text("b")).addGroups(0),
                OrderedRanges.newBuilder().addBounds(text("b")).addGroups(1).addGroups(1),
                OrderedRanges.newBuilder().addBounds(text("b")).addBounds(text("a")),
                OrderedRanges.newBuilder().addBounds(ByteString.EMPTY),
                OrderedRanges.newBuilder().addBounds(text("b")).addBounds(text("c")).addBounds(text("d")))) {
            assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> collections(leader).createCollection(
                    create.clone().setOrdered(ranges).build()));
        }
        for (String name : List.of("", "a/b", ".a", "ä", "x".repeat(129))) {
            assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> collections(leader).createCollection(
                    create.clone().setName(name).setHashed(HashedPartitions.getDefaultInstance()).build()));
        }
        assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> collections(leader).createCollection(create.build()));
        assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> collections(leader).createCollection(
                create.clone().setHashed(HashedPartitions.newBuilder().setGroups(GROUPS + 1)).build()));
        assertRefused(Status.Code.FAILED_PRECONDITION, "CLUSTER_MISMATCH", () -> collections(leader).createCollection(
                create.clone().setClusterIncarnation(PointFaultCluster.newIncarnation())
                        .setHashed(HashedPartitions.getDefaultInstance()).build()));
        assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> collections(leader).describeCollection(
                DescribeCollectionRequest.newBuilder().setClusterIncarnation(cluster.incarnation).build()));
        assertRefused(Status.Code.NOT_FOUND, "COLLECTION_UNKNOWN", () -> collections(leader).describeCollection(
                DescribeCollectionRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setName("c").build()));
        assertEquals(List.of(), client.collections(LONG));

        // With all groups named by the client, in an order of its own.
        var named = collections(leader).createCollection(create.clone().setOrdered(OrderedRanges.newBuilder()
                .addBounds(text("b")).addGroups(2).addGroups(0)).build()).getCollection();
        assertEquals(List.of(2, 0), named.getOrdered().getGroupsList());
        // The next ones go to the groups with the fewest ranges.
        assertEquals(List.of(1), groups(client.createOrdered("d", List.of(), LONG)));
        assertEquals(List.of(0), groups(client.createOrdered("e", List.of(), LONG)));
    }

    @Test
    void aWrongRequestIsRefusedAndTeachesAGroupNothing() throws Exception {
        var orders = client.createOrdered("orders", List.of(bytes("m")), LONG);
        int home = groups(orders).get(0);
        int second = groups(orders).get(1);
        int none = 3 - home - second;
        int leader = cluster.awaitLeader(second, -1);
        var get = GetRequest.newBuilder().setClusterIncarnation(cluster.incarnation)
                .setCollection(raw(orders.id())).setKey(text("z")).setGroup(second);
        var put = PutRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setValue(text("v"))
                .setMutationId(PointFaultCluster.uuidV7(System.currentTimeMillis(), 1))
                .setCollection(raw(orders.id())).setKey(text("z")).setGroup(second);

        assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> points(leader).get(get.clone().clearGroup().build()));
        assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> points(leader).get(get.clone().clearCollection().build()));
        assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> points(leader).get(get.clone().setGroup(-1).build()));
        assertRefused(Status.Code.FAILED_PRECONDITION, "WRONG_GROUP",
                () -> points(leader).get(get.clone().setGroup(GROUPS).build()));
        assertRefused(Status.Code.FAILED_PRECONDITION, "CLUSTER_MISMATCH",
                () -> points(leader).get(get.clone().setClusterIncarnation(PointFaultCluster.newIncarnation()).build()));
        assertRefused(Status.Code.FAILED_PRECONDITION, "MUTATION_INCARNATION_MISMATCH",
                () -> points(leader).put(put.clone().setClusterIncarnation(PointFaultCluster.newIncarnation()).build()));
        assertRefused(Status.Code.NOT_FOUND, "COLLECTION_UNKNOWN",
                () -> points(leader).get(get.clone().setCollection(DefinitionsTest.identity(9)).build()));
        var start = ScanStart.newBuilder().setLimit(1).setClusterIncarnation(cluster.incarnation)
                .setCollection(raw(orders.id())).setLower(text("n")).setGroup(second);
        assertRefused(Status.Code.FAILED_PRECONDITION, "CLUSTER_MISMATCH", () -> points(leader).scan(ScanRequest.newBuilder()
                .setStart(start.clone().clearClusterIncarnation()).build()));
        assertRefused(Status.Code.NOT_FOUND, "COLLECTION_UNKNOWN", () -> points(leader).scan(ScanRequest.newBuilder()
                .setStart(start.clone().setCollection(DefinitionsTest.identity(9))).build()));
        assertRefused(Status.Code.INVALID_ARGUMENT, null, () -> points(leader).scan(ScanRequest.newBuilder()
                .setStart(start.clone().clearGroup()).build()));
        // The nodes of this cluster take no snapshots of several groups.
        assertRefused(Status.Code.UNIMPLEMENTED, "SNAPSHOTS_DISABLED", () -> points(leader).openScan(
                io.github.hisardb.v1.OpenScanRequest.newBuilder().setStart(start.clone().clearGroup().clearLower()).build()));
        assertFails("SNAPSHOTS_DISABLED", () -> orders.scan(io.github.hisardb.client.ScanRange.all(), LONG).hasNext());
        int leaderOfNone = cluster.awaitLeader(none, -1);
        assertRefused(Status.Code.FAILED_PRECONDITION, "WRONG_GROUP",
                () -> points(leaderOfNone).get(get.clone().setGroup(none).build()));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            for (int group = 1; group < GROUPS; group++) {
                assertEquals(0, known(host, group), "group " + group + " has learned nothing");
            }
        }

        // The key is in the other range.
        var wrong = assertThrows(StatusRuntimeException.class,
                () -> points(leader).get(get.clone().setKey(text("a")).build()));
        assertEquals("WRONG_GROUP", wrong.getTrailers().get(PointRpcService.REJECTION_REASON));
        assertEquals(Integer.toString(home), wrong.getTrailers().get(HostRpcService.RIGHT_GROUP));
        assertRefused(Status.Code.INVALID_ARGUMENT, null,
                () -> points(leader).get(get.clone().setPartition(text("p")).build()));
        assertRefused(Status.Code.INVALID_ARGUMENT, null,
                () -> points(leader).get(get.clone().setKey(ByteString.EMPTY).build()));
        assertRefused(Status.Code.INVALID_ARGUMENT, null,
                () -> points(leader).put(put.clone().clearValue().build()));
        assertTrue(points(leader).get(get.build()).hasMissing());
    }

    /** One entry in the log of the group, however many ask at the same time. */
    @Test
    void allThatWaitForACollectionShareOneLookup() throws Exception {
        var users = client.createHashed("users", LONG);
        var key = partitionIn(users, 1);
        var defined = new AtomicInteger();
        int leader = cluster.awaitLeader(1, -1);
        cluster.onApply(leader, 1, (term, index, command) -> {
            if (command instanceof PointCommand.Define) {
                defined.incrementAndGet();
                pause(500);
            }
        });
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var answers = new ArrayList<Future<Optional<Bytes>>>();
            for (int i = 0; i < 100; i++) {
                answers.add(threads.submit(() -> users.get(key, LONG)));
            }
            for (var answer : answers) {
                assertEquals(Optional.empty(), answer.get());
            }
        }
        assertEquals(1, defined.get());
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** The second and the fourth row of the table about copies that cannot be reached (ADR 0016). */
    @Test
    void withoutAMajorityOfTheFirstGroupTheOthersGoOnAndLearnFromAnyCopyLeft() throws Exception {
        var used = client.createHashed("used", LONG);
        var never = client.createHashed("never", LONG);
        used.put(partitionIn(used, 1), bytes("v"), LONG);
        cluster.awaitQuiet();
        int left = 2;
        stopVoters(FIRST, 0, 1);
        assertTrue(cluster.node(left, FIRST) != null);

        // The one copy that is left is enough for a group that never heard of the collection.
        cluster.lead(2, 0);
        assertEquals(Optional.empty(), never.get(partitionIn(never, 2), LONG));
        used.put(partitionIn(used, 2), bytes("w"), LONG);
        assertEquals(Optional.of(bytes("v")), used.get(partitionIn(used, 1), LONG));

        // Nobody can say what does not exist, and nothing can be created.
        assertTrue(assertThrows(HisarDbException.class, () -> client.createHashed("new", SHORT)).outcomeUnknown());
        assertNotEquals("COLLECTION_UNKNOWN",
                assertThrows(HisarDbException.class, () -> client.collection("nobody", SHORT)).reason());
        assertThrows(HisarDbException.class, () -> client.collections(SHORT));
        int leader = cluster.awaitLeader(1, -1);
        assertRefused(Status.Code.UNAVAILABLE, "COLLECTION_NOT_REACHED", () -> points(leader).get(GetRequest.newBuilder()
                .setClusterIncarnation(cluster.incarnation).setCollection(DefinitionsTest.identity(9)).setKey(text("k"))
                .setPartition(text("k")).setGroup(1).build()));
        assertThrows(HisarDbException.class, () -> used.get(partitionIn(used, FIRST), SHORT));
    }

    /** The fifth row. The first group is gone, and one of the others has used one of the collections. */
    @Test
    void withoutAnyCopyOnlyGroupsThatHaveUsedACollectionGoOn() throws Exception {
        var used = client.createHashed("used", LONG);
        var never = client.createHashed("never", LONG);
        used.put(partitionIn(used, 1), bytes("v"), LONG);
        cluster.awaitQuiet();
        stopVoters(FIRST, 0, 1);
        // The last one leads nobody, so it applies nothing more. Its node hides it from the others and from itself.
        cluster.isolate(2, FIRST);

        assertEquals(Optional.of(bytes("v")), used.get(partitionIn(used, 1), LONG));
        // The copy of another group than the first one is as good.
        assertEquals(Optional.empty(), used.get(partitionIn(used, 2), LONG));
        var key = partitionIn(never, 2);
        assertRefused(Status.Code.UNAVAILABLE, "COLLECTION_NOT_REACHED", () -> points(cluster.awaitLeader(2, -1)).put(
                PutRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setGroup(2).setKey(raw(key.key()))
                        .setCollection(raw(never.id())).setPartition(raw(key.partition())).setValue(text("v"))
                        .setMutationId(PointFaultCluster.uuidV7(System.currentTimeMillis(), 1)).build()));
        cluster.heal(2, FIRST);
        assertEquals(Optional.empty(), never.get(partitionIn(never, 2), LONG));
    }

    /** The third row. */
    @Test
    void withoutAMajorityOfAnotherGroupCreatingGoesOn() throws Exception {
        stopVoters(2, 0, 1);
        var created = client.createHashed("created", LONG);
        for (int group : new int[] {FIRST, 1}) {
            created.put(partitionIn(created, group), bytes("v"), LONG);
            assertEquals(Optional.of(bytes("v")), created.get(partitionIn(created, group), LONG));
        }
        assertThrows(HisarDbException.class, () -> created.get(partitionIn(created, 2), SHORT));
    }

    /** The row about space: a definition counts like a new value. */
    @Test
    void aGroupShortOfSpaceTakesNoNewCollection() throws Exception {
        var used = client.createHashed("used", LONG);
        var never = client.createHashed("never", LONG);
        used.put(partitionIn(used, 1), bytes("v"), LONG);
        int leader = cluster.awaitLeader(1, -1);
        var space = cluster.node(leader, 1).storage();
        space.useProbe(() -> space.reserveBytes() + 1);
        cluster.await(() -> space.level() == StorageSpace.Level.LOW, "the space is low");

        assertEquals(Optional.of(bytes("v")), used.get(partitionIn(used, 1), LONG));
        assertFalse(assertFails("STORAGE_SPACE_LOW", () -> never.get(partitionIn(never, 1), SHORT)).outcomeUnknown());
        assertFails("STORAGE_SPACE_LOW", () -> never.delete(partitionIn(never, 1), SHORT));
        client.createHashed("other", LONG);
        never.put(partitionIn(never, 2), bytes("v"), LONG);

        space.useProbe(() -> 1L << 50);
        assertEquals(Optional.empty(), never.get(partitionIn(never, 1), LONG));

        // The first group cannot take a new one either, and what exists goes on.
        var first = cluster.node(cluster.awaitLeader(FIRST, -1), FIRST).storage();
        first.useProbe(() -> first.reserveBytes() + 1);
        cluster.await(() -> first.level() == StorageSpace.Level.LOW, "the space of the first group is low");
        assertFalse(assertFails("STORAGE_SPACE_LOW", () -> client.createHashed("late", SHORT)).outcomeUnknown());
        assertEquals(never.id(), client.createHashed("never", LONG).id());
        assertEquals(List.of("never", "other", "used"), client.collections(LONG));
        never.put(partitionIn(never, 2), bytes("w"), LONG);
        first.useProbe(() -> 1L << 50);
        client.createHashed("late", LONG);
    }

    /** A leader that has a creation in its log and has not applied it yet must not say that there is no such collection. */
    @Test
    void aNewLeaderThatIsBehindDoesNotDenyWhatExists() throws Exception {
        int behind = (cluster.awaitLeader(FIRST, -1) + 1) % HostCluster.HOSTS;
        var release = new java.util.concurrent.CountDownLatch(1);
        cluster.onApply(behind, FIRST, (term, index, command) -> {
            if (command instanceof PointCommand.Define) {
                try {
                    release.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        try {
            var created = client.createHashed("created", LONG).id();
            long until = System.nanoTime() + LONG.toNanos();
            while (!cluster.node(behind, FIRST).leads()) {
                assertTrue(System.nanoTime() < until, "the voter that is behind leads");
                for (int other = 0; other < HostCluster.HOSTS; other++) {
                    if (other != behind && cluster.node(other, FIRST).leads()) {
                        cluster.isolate(other, FIRST);
                        Thread.sleep(1_500);
                        cluster.heal(other, FIRST);
                    }
                }
                Thread.sleep(20);
            }
            assertEquals(0, known(behind, FIRST));
            // It may wait or refuse. What it may not say is that there is nothing.
            for (int i = 0; i < 5; i++) {
                for (org.junit.jupiter.api.function.Executable ask : List.<org.junit.jupiter.api.function.Executable>of(
                        () -> collections(behind).withDeadlineAfter(300, TimeUnit.MILLISECONDS).describeCollection(
                                DescribeCollectionRequest.newBuilder().setClusterIncarnation(cluster.incarnation)
                                        .setName("created").build()),
                        () -> collections(behind).withDeadlineAfter(300, TimeUnit.MILLISECONDS).listCollections(
                                ListCollectionsRequest.newBuilder().setClusterIncarnation(cluster.incarnation).build()))) {
                    var code = assertThrows(StatusRuntimeException.class, ask).getStatus().getCode();
                    assertTrue(code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED, code::toString);
                }
            }
            assertTrue(cluster.node(behind, FIRST).leads(), "it led all the time");
            assertEquals(0, known(behind, FIRST));
            release.countDown();
            assertEquals(created, client.collection("created", LONG).id());
            assertEquals(List.of("created"), client.collections(LONG));
        } finally {
            release.countDown();
        }
    }

    /** A group that hangs keeps its own places only. */
    @Test
    void aGroupThatHangsDoesNotHoldUpTheFirstRequestsOfOthers() throws Exception {
        var users = client.createHashed("users", LONG);
        int host = cluster.awaitLeader(1, -1);
        cluster.lead(2, host);
        var release = new java.util.concurrent.CountDownLatch(1);
        cluster.onApply(host, 1, (term, index, command) -> {
            try {
                release.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var hanging = new ArrayList<Future<String>>();
            for (int i = 0; i < 200; i++) {
                var identity = PointFaultCluster.newIncarnation();
                hanging.add(threads.submit(() -> {
                    var refused = assertThrows(StatusRuntimeException.class, () -> points(host).get(GetRequest.newBuilder()
                            .setClusterIncarnation(cluster.incarnation).setCollection(identity).setKey(text("k"))
                            .setPartition(text("k")).setGroup(1).build()));
                    return refused.getTrailers() == null ? null : refused.getTrailers().get(PointRpcService.REJECTION_REASON);
                }));
            }
            Thread.sleep(500);
            assertTrue(hanging.stream().noneMatch(Future::isDone));
            var key = partitionIn(users, 2);
            assertTrue(points(host).withDeadlineAfter(3, TimeUnit.SECONDS).get(GetRequest.newBuilder()
                    .setClusterIncarnation(cluster.incarnation).setCollection(raw(users.id()))
                    .setPartition(raw(key.partition())).setKey(raw(key.key())).setGroup(2).build()).hasMissing());
            assertTrue(hanging.stream().noneMatch(Future::isDone), "group 1 still hangs");
            int busy = 0;
            for (var each : hanging) {
                busy += "COLLECTION_LOOKUPS_BUSY".equals(each.get()) ? 1 : 0;
            }
            assertTrue(busy > 100, "those without a place are told so: " + busy);
        } finally {
            release.countDown();
            cluster.onApply(host, 1, null);
        }
        assertEquals(Optional.empty(), users.get(partitionIn(users, 1), LONG));
    }

    @Test
    void aClusterTakesNoMoreThanItsLimitOfCollections() throws Exception {
        var node = cluster.node(cluster.awaitLeader(FIRST, -1), FIRST);
        var defined = new ArrayList<java.util.concurrent.CompletableFuture<PointResult>>();
        for (int number = 1; number <= Definitions.MAX; number++) {
            defined.add(node.submit(new PointCommand.Define(CollectionDefinition.hashed(number,
                    PointFaultCluster.newIncarnation(), "c" + number, GROUPS))));
            if (number % 100 == 0) {
                for (var each : defined) {
                    assertEquals(PointResult.Ack.OK, each.get());
                }
                defined.clear();
            }
        }
        assertFalse(assertFails("COLLECTION_LIMIT_REACHED", () -> client.createHashed("more", LONG)).outcomeUnknown());
        assertEquals(Definitions.MAX, client.collections(LONG).size());
        assertEquals("c1000", client.createHashed("c1000", LONG).name());
    }

    /** An ID counts together with the stored key. Otherwise the second write would get the first one's answer and be lost. */
    @Test
    void oneMutationIdForTheSameKeyOfTwoCollectionsIsNoRepetition() throws Exception {
        var one = client.createHashed("one", LONG);
        var two = client.createHashed("two", LONG);
        var key = partitionIn(one, 1);
        long now = System.currentTimeMillis();
        int suffix = 0;
        for (var write : List.of("put", "delete")) {
            var id = PointFaultCluster.uuidV7(now, ++suffix);
            java.util.function.Consumer<HisarDbCollection> send = to -> {
                try {
                    var points = points(cluster.awaitLeader(1, -1));
                    if (write.equals("put")) {
                        points.put(PutRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setMutationId(id)
                                .setCollection(raw(to.id())).setGroup(1).setPartition(raw(key.partition()))
                                .setKey(raw(key.key())).setValue(text("v")).build());
                    } else {
                        points.delete(io.github.hisardb.v1.DeleteRequest.newBuilder().setMutationId(id).setGroup(1)
                                .setClusterIncarnation(cluster.incarnation).setCollection(raw(to.id()))
                                .setPartition(raw(key.partition())).setKey(raw(key.key())).build());
                    }
                } catch (StatusRuntimeException refused) {
                    throw refused;
                } catch (Exception failed) {
                    throw new AssertionError(failed);
                }
            };
            two.put(key, bytes("of two"), LONG);
            send.accept(one);
            send.accept(one);
            assertEquals(Optional.of(bytes("of two")), two.get(key, LONG));
            send.accept(two);
            var after = write.equals("put") ? Optional.of(bytes("v")) : Optional.<Bytes>empty();
            assertEquals(after, one.get(key, LONG));
            assertEquals(after, two.get(key, LONG));
        }
    }

    /** Only a mistake or a wrong restore can leave this behind. */
    @Test
    void aDefinitionForAnotherNumberOfGroupsIsNotTaken() throws Exception {
        var odd = CollectionDefinition.hashed(1, DefinitionsTest.identity(8), "odd", GROUPS + 1);
        cluster.commit(1, new PointCommand.Define(odd));
        cluster.awaitQuiet();
        assertRefused(Status.Code.FAILED_PRECONDITION, "COLLECTION_REFUSED", () -> points(cluster.awaitLeader(2, -1)).get(
                GetRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setCollection(odd.identity())
                        .setPartition(text("p")).setKey(text("k")).setGroup(2).build()));
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            assertEquals(0, known(host, 2));
        }
    }

    /** The last row: what a wrong restore of the first group leaves behind. */
    @Test
    void anOlderFirstGroupNeverReachesAnotherCollection() throws Exception {
        // Group 1 knows a collection with the number 1 that the first group has forgotten.
        var forgotten = CollectionDefinition.hashed(1, DefinitionsTest.identity(7), "forgotten", GROUPS);
        cluster.commit(1, new PointCommand.Define(forgotten));
        var created = client.createHashed("created", LONG);
        assertEquals(1, cluster.node(cluster.awaitLeader(FIRST, -1), FIRST).definitions().get(raw(created.id()))
                .number());

        assertFails("COLLECTION_REFUSED", () -> created.put(partitionIn(created, 1), bytes("v"), LONG));
        created.put(partitionIn(created, 2), bytes("v"), LONG);
        var get = GetRequest.newBuilder().setClusterIncarnation(cluster.incarnation).setCollection(forgotten.identity())
                .setPartition(raw(partitionIn(created, 1).partition())).setKey(text("sort"));
        assertTrue(points(cluster.awaitLeader(1, -1)).get(get.clone().setGroup(1).build()).hasMissing());
        // The first group learns from nobody, although a copy is there.
        assertRefused(Status.Code.NOT_FOUND, "COLLECTION_UNKNOWN", () -> points(cluster.awaitLeader(FIRST, -1))
                .get(get.clone().setPartition(raw(partitionIn(created, FIRST).partition())).setGroup(FIRST).build()));
    }

    /** Where a leader is lost while a definition gets into its group. */
    enum Step {
        /** The marker of the look is applied, and the definition is not proposed yet. */
        LOOKED,
        /** The definition is committed, and the leader is about to apply it. */
        COMMITTED,
        /** The leader has applied it, and its answer is on the way. */
        APPLIED
    }

    /** Runs {@code lose} once, on another thread, when the leader of the group comes to the step. */
    private void at(Step step, int group, int leader, Runnable lose) {
        var done = new AtomicBoolean();
        var defined = new AtomicBoolean();
        cluster.onApply(leader, group, (term, index, command) -> {
            boolean now = switch (step) {
                case LOOKED -> command instanceof PointCommand.ScanMarker;
                case COMMITTED -> command instanceof PointCommand.Define;
                case APPLIED -> defined.get();
            };
            if (command instanceof PointCommand.Define) {
                defined.set(true);
            }
            if (now && done.compareAndSet(false, true)) {
                Thread.ofVirtual().start(lose);
                // The rest of the apply comes after the loss has begun.
                pause(200);
            }
        });
    }

    private void loseAndGoOn(Step step, boolean kill, int group, org.junit.jupiter.api.function.Executable request)
            throws Exception {
        int leader = cluster.awaitLeader(group, -1);
        var lost = new java.util.concurrent.CountDownLatch(1);
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        Runnable lose = () -> {
            try {
                if (kill) {
                    int port = servers[leader].getPort();
                    servers[leader].shutdownNow();
                    cluster.hosts[leader].close();
                    cluster.recover(leader);
                    servers[leader] = cluster.hosts[leader].serve(Clock.systemUTC(),
                            new InetSocketAddress(InetAddress.getLoopbackAddress(), port), null, null);
                } else {
                    cluster.isolate(leader, group);
                    cluster.awaitLeader(group, leader);
                    cluster.heal(leader, group);
                }
            } catch (Throwable failed) {
                failure.set(failed);
            } finally {
                lost.countDown();
            }
        };
        at(step, group, leader, lose);
        try {
            request.execute();
            if (step == Step.APPLIED) {
                // It needs an entry after the definition, which the request itself may not have brought.
                var node = cluster.node(leader, group);
                if (node != null) {
                    node.confirm();
                }
            }
        } catch (Throwable failed) {
            throw new AssertionError("The request fails although the group goes on", failed);
        }
        assertTrue(lost.await(60, TimeUnit.SECONDS), "the leader was lost");
        assertEquals(null, failure.get());
        cluster.onApply(leader, group, null);
    }

    @ParameterizedTest
    @EnumSource(Step.class)
    void aCreationSurvivesTheLossOfTheLeader(Step step) throws Exception {
        for (boolean kill : new boolean[] {false, true}) {
            var created = new ArrayList<HisarDbCollection>();
            String name = "created-" + kill;
            loseAndGoOn(step, kill, FIRST, () -> created.add(client.createHashed(name, LONG)));
            assertEquals(created.getFirst().id(), client.createHashed(name, LONG).id());
        }
        assertEquals(List.of("created-false", "created-true"), client.collections(LONG));
        cluster.awaitQuiet();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            assertEquals(2, known(host, FIRST));
        }
    }

    @ParameterizedTest
    @EnumSource(Step.class)
    void aFirstRequestSurvivesTheLossOfTheLeader(Step step) throws Exception {
        for (boolean kill : new boolean[] {false, true}) {
            var used = client.createHashed("used-" + kill, LONG);
            var key = partitionIn(used, 1);
            loseAndGoOn(step, kill, 1, () -> used.put(key, bytes("v"), LONG));
            assertEquals(Optional.of(bytes("v")), used.get(key, LONG));
        }
        cluster.awaitQuiet();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            assertEquals(2, known(host, 1));
        }
    }

    /** Creators that race for a few names while the leadership of the first group moves. */
    @Test
    void racingCreatorsGetOneCollectionForEachName() throws Exception {
        var over = new AtomicBoolean();
        var seen = new ConcurrentHashMap<String, TreeSet<String>>();
        var kinds = new ConcurrentHashMap<String, TreeSet<Boolean>>();
        // The first row of the table: the other groups go on meanwhile.
        var used = client.createHashed("c0", LONG);
        var key = partitionIn(used, 1);
        used.put(key, bytes("v"), LONG);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var mover = threads.submit(() -> {
                int moves = 0;
                while (!over.get()) {
                    int leader = cluster.awaitLeader(FIRST, -1);
                    cluster.isolate(leader, FIRST);
                    cluster.awaitLeader(FIRST, leader);
                    cluster.heal(leader, FIRST);
                    moves++;
                    // Time for some creations.
                    Thread.sleep(1_000);
                }
                return moves;
            });
            var user = threads.submit(() -> {
                int requests = 0;
                while (!over.get()) {
                    // Less than a change of the leader of the first group takes.
                    assertEquals(Optional.of(bytes("v")), used.get(key, Duration.ofMillis(900)));
                    requests++;
                    Thread.sleep(20);
                }
                return requests;
            });
            var creators = new ArrayList<Future<?>>();
            for (int c = 0; c < 6; c++) {
                boolean hashed = c % 2 == 0;
                creators.add(threads.submit(() -> {
                    for (int i = 0; i < 25; i++) {
                        String name = "c" + i;
                        try {
                            var got = hashed ? client.createHashed(name, LONG) : client.createOrdered(name, List.of(), LONG);
                            assertEquals(hashed, got.isHashed());
                            seen.computeIfAbsent(name, any -> new TreeSet<>());
                            kinds.computeIfAbsent(name, any -> new TreeSet<>());
                            synchronized (seen) {
                                seen.get(name).add(java.util.HexFormat.of().formatHex(got.id().toByteArray()));
                                kinds.get(name).add(hashed);
                            }
                        } catch (HisarDbException refused) {
                            assertEquals("COLLECTION_EXISTS", refused.reason(), refused::toString);
                        }
                    }
                    return null;
                }));
            }
            for (var creator : creators) {
                creator.get(200, TimeUnit.SECONDS);
            }
            over.set(true);
            assertNotEquals(0, mover.get(60, TimeUnit.SECONDS));
            assertNotEquals(0, user.get(60, TimeUnit.SECONDS));
        }
        assertEquals(25, seen.size());
        seen.forEach((name, identities) -> assertEquals(1, identities.size(), name));
        kinds.forEach((name, strategies) -> assertEquals(1, strategies.size(), name));
        cluster.awaitQuiet();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            var all = cluster.node(host, FIRST).definitions().all();
            assertEquals(25, all.size());
            assertEquals(java.util.stream.IntStream.rangeClosed(1, 25).boxed().toList(),
                    all.stream().map(CollectionDefinition::number).toList(), "no number is left out or used twice");
            assertEquals(25, all.stream().map(CollectionDefinition::name).distinct().count());
        }
    }
}
