package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.Collection;
import io.github.hisardb.v1.CollectionServiceGrpc;
import io.github.hisardb.v1.DescribeCollectionRequest;
import io.github.hisardb.v1.DescribeCollectionResponse;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What the client makes of the answers of a node. The node here says what the test tells it. */
@Timeout(60)
class HisarDbClientTest {
    private static final Bytes ID = Bytes.of(new byte[16]);
    private static final Key KEY = Key.of(Bytes.utf8("p"), Bytes.utf8("s"));
    private static final Duration LONG = Duration.ofSeconds(30);
    private static final Duration SHORT = Duration.ofMillis(400);
    private static final Status OK = Status.OK;

    /** What the node says to each put, in this order. The last one stays. Null is no answer at all. */
    private final BlockingQueue<CompletableFuture<StatusRuntimeException>> says = new LinkedBlockingQueue<>();
    private final List<PutRequest> puts = new CopyOnWriteArrayList<>();
    private final AtomicInteger looks = new AtomicInteger();
    private volatile boolean exists = true;
    private Server server;
    private HisarDbClient client;
    private HisarDbCollection collection;

    @BeforeEach
    void start() throws Exception {
        server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .addService(new PointServiceGrpc.PointServiceImplBase() {
                    @Override
                    public void put(PutRequest request, StreamObserver<PutResponse> response) {
                        puts.add(request);
                        var next = says.size() > 1 ? says.remove() : says.element();
                        next.thenAccept(refusal -> {
                            if (refusal == null) {
                                response.onNext(PutResponse.getDefaultInstance());
                                response.onCompleted();
                            } else {
                                response.onError(refusal);
                            }
                        });
                    }
                }).addService(new CollectionServiceGrpc.CollectionServiceImplBase() {
                    @Override
                    public void describeCollection(DescribeCollectionRequest request,
                            StreamObserver<DescribeCollectionResponse> response) {
                        looks.incrementAndGet();
                        if (exists) {
                            response.onNext(DescribeCollectionResponse.newBuilder().setCollection(Collection.newBuilder()
                                    .setId(ByteString.copyFrom(new byte[16])).setName("c").setHashed(HashedPartitions.newBuilder().setGroups(3))).build());
                            response.onCompleted();
                        } else {
                            response.onError(refusal(Status.NOT_FOUND, "COLLECTION_UNKNOWN"));
                        }
                    }
                }).build().start();
        client = HisarDbClient.open(Map.of("a", "127.0.0.1:" + server.getPort()), null, ID);
        collection = client.collection("c", LONG);
        looks.set(0);
    }

    @AfterEach
    void stop() throws Exception {
        client.close();
        server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
    }

    private static StatusRuntimeException refusal(Status status, String reason) {
        var trailers = new Metadata();
        if (reason != null) {
            trailers.put(Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER), reason);
        }
        return status.asRuntimeException(trailers);
    }

    private void say(Status status, String reason) {
        says.add(CompletableFuture.completedFuture(status.isOk() ? null : refusal(status, reason)));
    }

    /** Only from now on. */
    private void now(Status status, String reason) {
        says.clear();
        say(status, reason);
    }

    private HisarDbException fails(Mutation write, Duration within) {
        return assertThrows(HisarDbException.class, () -> collection.send(write, within));
    }

    /** Each group but the first one may be behind, so its word is not the last one. */
    @Test
    void aGroupThatDoesNotKnowTheCollectionIsAskedAgainIfItExists() {
        say(Status.NOT_FOUND, "COLLECTION_UNKNOWN");
        say(Status.NOT_FOUND, "COLLECTION_UNKNOWN");
        say(OK, null);
        collection.put(KEY, ID, LONG);
        assertEquals(3, puts.size());
        assertEquals(2, looks.get());
        assertEquals(1, puts.stream().distinct().count(), "the same write each time");

        now(Status.NOT_FOUND, "COLLECTION_UNKNOWN");
        exists = false;
        var gone = fails(collection.newPut(KEY, ID), LONG);
        assertEquals("COLLECTION_UNKNOWN", gone.reason());
        assertFalse(gone.outcomeUnknown());
    }

    @Test
    void aRefusalOfANodeMeansThatNothingHappened() {
        for (var refused : List.of(refusal(Status.RESOURCE_EXHAUSTED, "STORAGE_SPACE_LOW"),
                refusal(Status.UNAVAILABLE, "NOT_LEADER"), refusal(Status.FAILED_PRECONDITION, "COLLECTION_REFUSED"),
                refusal(Status.INVALID_ARGUMENT, null))) {
            says.clear();
            says.add(CompletableFuture.completedFuture(refused));
            assertFalse(fails(collection.newPut(KEY, ID), SHORT).outcomeUnknown(), refused::toString);
        }
    }

    /** A proxy or gRPC itself can say so after the request has arrived. */
    @Test
    void aRefusalWithoutAReasonSaysNothingAboutTheOutcome() {
        for (var status : List.of(Status.UNAVAILABLE, Status.RESOURCE_EXHAUSTED, Status.PERMISSION_DENIED,
                Status.FAILED_PRECONDITION, Status.NOT_FOUND)) {
            now(status, null);
            assertTrue(fails(collection.newPut(KEY, ID), SHORT).outcomeUnknown(), status::toString);
        }
    }

    /** What was once in doubt stays so, whatever is said to the same write later. */
    @Test
    void aLaterRefusalDoesNotTakeTheDoubtAway() {
        for (boolean another : new boolean[] {false, true}) {
            now(Status.DEADLINE_EXCEEDED, null);
            var write = collection.newPut(KEY, ID);
            if (another) {
                // In one call: the first attempt is lost, and the next one is refused.
                say(Status.FAILED_PRECONDITION, "MUTATION_EXPIRED");
            } else {
                assertTrue(fails(write, SHORT).outcomeUnknown());
                now(Status.FAILED_PRECONDITION, "MUTATION_EXPIRED");
            }
            var refused = fails(write, LONG);
            assertEquals("MUTATION_EXPIRED", refused.reason());
            assertTrue(refused.outcomeUnknown());
        }
        // It happened, and is sent once more.
        now(OK, null);
        var write = collection.newPut(KEY, ID);
        collection.send(write, LONG);
        now(Status.RESOURCE_EXHAUSTED, "STORAGE_SPACE_LOW");
        assertTrue(fails(write, SHORT).outcomeUnknown());
        assertFalse(fails(collection.newPut(KEY, ID), SHORT).outcomeUnknown(), "another write has no part in it");
    }

    /** Two threads send one write, and one of them has no answer yet. */
    @Test
    void anAttemptWithoutAnAnswerCountsForAllWhoSendTheWrite() throws Exception {
        var open = new CompletableFuture<StatusRuntimeException>();
        says.add(open);
        say(Status.FAILED_PRECONDITION, "COLLECTION_REFUSED");
        var write = collection.newPut(KEY, ID);
        var first = CompletableFuture.supplyAsync(() -> fails(write, LONG));
        while (puts.isEmpty()) {
            Thread.sleep(5);
        }
        assertTrue(fails(write, LONG).outcomeUnknown());
        open.complete(refusal(Status.FAILED_PRECONDITION, "COLLECTION_REFUSED"));
        assertFalse(first.get(20, TimeUnit.SECONDS).outcomeUnknown());
        assertFalse(fails(write, LONG).outcomeUnknown(), "all attempts were refused");
    }

    /** The other thread waits before its next attempt, and that one may succeed. */
    @Test
    void aCallThatWaitsBetweenTwoAttemptsCountsToo() throws Exception {
        say(Status.RESOURCE_EXHAUSTED, "STORAGE_SPACE_LOW");
        var write = collection.newPut(KEY, ID);
        var waits = CompletableFuture.runAsync(() -> collection.send(write, LONG));
        // Its pauses are the longest by then.
        while (puts.size() < 10) {
            Thread.sleep(5);
        }
        assertTrue(fails(write, SHORT).outcomeUnknown());
        now(OK, null);
        waits.get(20, TimeUnit.SECONDS);
    }

    @Test
    void theEndOfTheClientEndsAWriteWhoseOutcomeIsUnknown() throws Exception {
        now(Status.UNAVAILABLE, null);
        var write = collection.newPut(KEY, ID);
        var waits = CompletableFuture.supplyAsync(() -> fails(write, LONG));
        while (puts.size() < 3) {
            Thread.sleep(5);
        }
        client.close();
        var ended = waits.get(5, TimeUnit.SECONDS);
        assertEquals("CLIENT_CLOSED", ended.reason());
        assertTrue(ended.outcomeUnknown());
        assertFalse(fails(collection.newPut(KEY, ID), LONG).outcomeUnknown(), "this one was never sent");
    }

    /** The last attempt often has little time left, and then only that is said about it. */
    @Test
    void theReasonOfANodeIsNotLostWhenTheTimeIsOver() {
        say(Status.UNAVAILABLE, "NOT_LEADER");
        says.add(new CompletableFuture<>());
        var failed = fails(collection.newPut(KEY, ID), Duration.ofSeconds(1));
        assertEquals("NOT_LEADER", failed.reason());
        assertTrue(failed.outcomeUnknown(), "the last attempt may have come through");
    }

    /** The group is only behind. A program that hears that there is no such collection could make it again. */
    @Test
    void aCollectionThatExistsIsNotReportedAsUnknown() {
        say(Status.NOT_FOUND, "COLLECTION_UNKNOWN");
        says.add(new CompletableFuture<>());
        var failed = fails(collection.newPut(KEY, ID), Duration.ofSeconds(1));
        assertEquals(1, looks.get());
        assertEquals("DEADLINE_EXCEEDED", failed.reason());
        now(Status.NOT_FOUND, "COLLECTION_UNKNOWN");
        assertEquals("DEADLINE_EXCEEDED", fails(collection.newPut(KEY, ID), Duration.ofSeconds(1)).reason());
    }

    /** Many programs set one for the web. It would not even know the names of the nodes. */
    @Test
    void aProxyOfTheProgramIsNotUsed() {
        var before = java.net.ProxySelector.getDefault();
        java.net.ProxySelector.setDefault(java.net.ProxySelector.of(new InetSocketAddress(InetAddress.getLoopbackAddress(), 9)));
        try (var another = HisarDbClient.open(Map.of("a", "127.0.0.1:" + server.getPort()), null, ID)) {
            assertEquals("c", another.collection("c", Duration.ofSeconds(10)).name());
        } finally {
            java.net.ProxySelector.setDefault(before);
        }
    }

    @Test
    void aValueThatIsTooLargeIsNotSent() {
        say(OK, null);
        collection.put(KEY, Bytes.of(new byte[1 << 20]), LONG);
        assertThrows(IllegalArgumentException.class, () -> collection.newPut(KEY, Bytes.of(new byte[(1 << 20) + 1])));
        assertEquals(1, puts.size());
    }
}
