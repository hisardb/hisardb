package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.CloseScanResponse;
import io.github.hisardb.v1.Collection;
import io.github.hisardb.v1.CollectionServiceGrpc;
import io.github.hisardb.v1.DescribeCollectionRequest;
import io.github.hisardb.v1.DescribeCollectionResponse;
import io.github.hisardb.v1.HashedPartitions;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.OpenScanResponse;
import io.github.hisardb.v1.OrderedRanges;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.RenewScanRequest;
import io.github.hisardb.v1.RenewScanResponse;
import io.github.hisardb.v1.RenewedScan;
import io.github.hisardb.v1.ScanPart;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
import io.github.hisardb.v1.ScanRow;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a scan makes of the answers of two nodes, which say what the test tells them. */
@Timeout(60)
class HisarDbScanTest {
    private static final Bytes INCARNATION = Bytes.of(new byte[16]);
    private static final Duration LONG = Duration.ofSeconds(30);

    private final Map<String, Server> servers = new TreeMap<>();
    /** What was asked, as {@code node:token}, with an empty token for a new scan. */
    private final List<String> pages = new CopyOnWriteArrayList<>();
    private final List<ScanRequest> starts = new CopyOnWriteArrayList<>();
    private final List<OpenScanRequest> opens = new CopyOnWriteArrayList<>();
    private final List<String> closes = new CopyOnWriteArrayList<>();
    private final List<String> renewals = new CopyOnWriteArrayList<>();
    /** By the token. Null as a result is no answer at all. */
    private volatile Function<String, ScanResponse> scan;
    private volatile Function<Integer, OpenScanResponse> open;
    private volatile Function<String, RenewedScan> renew = token -> RenewedScan.newBuilder()
            .setLive(RenewedScan.Live.getDefaultInstance()).build();
    private HisarDbClient client;
    private HisarDbCollection hashed;
    private HisarDbCollection ordered;

    @BeforeEach
    void start() throws Exception {
        var places = new TreeMap<String, String>();
        for (String name : List.of("a", "b")) {
            var server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                    .addService(new Points(name)).addService(new Collections()).build().start();
            servers.put(name, server);
            places.put(name, "127.0.0.1:" + server.getPort());
        }
        client = HisarDbClient.open(places, null, INCARNATION);
        hashed = client.collection("hashed", LONG);
        ordered = client.collection("ordered", LONG);
    }

    @AfterEach
    void stop() throws Exception {
        client.close();
        for (var server : servers.values()) {
            server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private static final class Collections extends CollectionServiceGrpc.CollectionServiceImplBase {
        @Override
        public void describeCollection(DescribeCollectionRequest request, StreamObserver<DescribeCollectionResponse> response) {
            var answer = Collection.newBuilder().setName(request.getName());
            if (request.getName().equals("hashed")) {
                answer.setId(id(1)).setHashed(HashedPartitions.newBuilder().setGroups(3));
            } else {
                answer.setId(id(2)).setOrdered(OrderedRanges.newBuilder().addBounds(text("m")).addGroups(4).addGroups(1));
            }
            response.onNext(DescribeCollectionResponse.newBuilder().setCollection(answer).build());
            response.onCompleted();
        }
    }

    private final class Points extends PointServiceGrpc.PointServiceImplBase {
        private final String name;

        Points(String name) {
            this.name = name;
        }

        private <T> void answer(StreamObserver<T> response, java.util.function.Supplier<T> says) {
            try {
                var answer = says.get();
                if (answer != null) {
                    response.onNext(answer);
                    response.onCompleted();
                }
            } catch (StatusRuntimeException refusal) {
                response.onError(refusal);
            }
        }

        @Override
        public void scan(ScanRequest request, StreamObserver<ScanResponse> response) {
            if (request.hasStart()) {
                starts.add(request);
            }
            String token = request.getContinuation().toStringUtf8();
            pages.add(name + ":" + token);
            answer(response, () -> scan.apply(token));
        }

        @Override
        public void openScan(OpenScanRequest request, StreamObserver<OpenScanResponse> response) {
            opens.add(request);
            answer(response, () -> open.apply(opens.size()));
        }

        @Override
        public void renewScan(RenewScanRequest request, StreamObserver<RenewScanResponse> response) {
            var answer = RenewScanResponse.newBuilder();
            for (var token : request.getContinuationsList()) {
                renewals.add(name + ":" + token.toStringUtf8());
                answer.addScans(renew.apply(token.toStringUtf8()));
            }
            answer(response, answer::build);
        }

        @Override
        public void closeScan(CloseScanRequest request, StreamObserver<CloseScanResponse> response) {
            closes.add(name + ":" + request.getContinuation().toStringUtf8());
            answer(response, CloseScanResponse::getDefaultInstance);
        }
    }

    private static ByteString id(int number) {
        byte[] id = new byte[16];
        id[15] = (byte) number;
        return ByteString.copyFrom(id);
    }

    private static ByteString text(String text) {
        return ByteString.copyFromUtf8(text);
    }

    /** A page with these keys, whose values are the same, and the token of the next one or null. */
    private static ScanResponse page(String next, String... keys) {
        var page = ScanResponse.newBuilder();
        for (String key : keys) {
            page.addRows(ScanRow.newBuilder().setKey(text(key)).setValue(text(key)));
        }
        if (next != null) {
            page.setContinuation(text(next));
        }
        return page.build();
    }

    private static OpenScanResponse parts(String... parts) {
        var answer = OpenScanResponse.newBuilder();
        for (String part : parts) {
            answer.addParts(ScanPart.newBuilder().setNode(part.substring(0, 1)).setToken(text(part.substring(2))));
        }
        return answer.build();
    }

    private static StatusRuntimeException refusal(Status status, String reason) {
        var trailers = new Metadata();
        trailers.put(Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER), reason);
        return status.asRuntimeException(trailers);
    }

    private static StatusRuntimeException lost() {
        return refusal(Status.FAILED_PRECONDITION, "SCAN_RESTART_REQUIRED");
    }

    private static List<String> keys(HisarDbScan rows) {
        var keys = new ArrayList<String>();
        rows.forEachRemaining(row -> keys.add(row.key().key().toUtf8()));
        return keys;
    }

    private static void await(java.util.function.BooleanSupplier met, String what) throws InterruptedException {
        for (long until = System.nanoTime() + LONG.toNanos(); !met.getAsBoolean(); Thread.sleep(5)) {
            assertTrue(System.nanoTime() < until, what);
        }
    }

    @Test
    void aRangeInOneGroupNeedsNoSnapshotOfSeveral() {
        scan = token -> token.isEmpty() ? page("next", "n", "o") : page(null, "p");
        try (var rows = ordered.scan(ScanRange.all().from(Bytes.utf8("n")).to(Bytes.utf8("q")).pageRows(2), LONG)) {
            assertEquals(List.of("n", "o", "p"), keys(rows));
            assertFalse(rows.hasNext());
            assertThrows(java.util.NoSuchElementException.class, rows::next);
        }
        var start = starts.get(0).getStart();
        assertEquals(1, starts.size());
        assertEquals(1, start.getGroup());
        assertEquals(id(2), start.getCollection());
        assertEquals(16, start.getClusterIncarnation().size());
        assertEquals(2, start.getLimit());
        assertEquals("n q", start.getLower().toStringUtf8() + " " + start.getUpper().toStringUtf8());
        assertFalse(start.hasPartition());
        assertEquals(pages.get(0).charAt(0), pages.get(1).charAt(0), "the node that has the view");

        // The rows of a partition say which one it is, although the node does not.
        scan = token -> page(null, "", "s");
        try (var rows = hashed.scan(ScanRange.partition(Bytes.utf8("p")), LONG)) {
            assertEquals(Key.of(Bytes.utf8("p"), Bytes.EMPTY), rows.next().key());
            assertEquals(new Row(Key.of(Bytes.utf8("p"), Bytes.utf8("s")), Bytes.utf8("s")), rows.next());
            assertFalse(rows.hasNext());
        }
        assertEquals(text("p"), starts.get(starts.size() - 1).getStart().getPartition());
        assertFalse(starts.get(starts.size() - 1).getStart().hasLower() || starts.get(starts.size() - 1).getStart().hasUpper());
        assertEquals(0, opens.size());
    }

    @Test
    void thePartsOfSeveralGroupsAreReadOneAfterTheOther() {
        open = turn -> parts("b=1", "a=2", "b=3");
        scan = token -> switch (token) {
            case "1" -> page("1+", "a");
            case "1+" -> page(null);
            case "2" -> page(null);
            default -> page(null, "x", "z");
        };
        try (var rows = ordered.scan(ScanRange.all(), LONG)) {
            assertEquals(List.of("a", "x", "z"), keys(rows));
        }
        assertEquals(List.of("b:1", "b:1+", "a:2", "b:3"), pages);
        var start = opens.get(0).getStart();
        assertFalse(start.hasGroup() || start.hasLower() || start.hasUpper() || start.hasPartition());

        // In a whole hashed collection the node says the partition of each row.
        open = turn -> parts("a=1");
        scan = token -> ScanResponse.newBuilder().addRows(ScanRow.newBuilder().setPartition(text("p")).setKey(text("s"))
                .setValue(text("v"))).build();
        try (var rows = hashed.scan(ScanRange.all(), LONG)) {
            assertEquals(new Row(Key.of(Bytes.utf8("p"), Bytes.utf8("s")), Bytes.utf8("v")), rows.next());
        }
    }

    @Test
    void aViewThatIsLostBeforeTheFirstRowCostsOnlyTime() throws Exception {
        open = turn -> parts("a=" + turn, "b=" + turn + "x");
        scan = token -> switch (token) {
            case "1" -> page(null);
            case "1x", "2" -> throw lost();
            case "3" -> page("3+", "a");
            case "3+" -> page(null);
            default -> page(null, "z");
        };
        try (var rows = ordered.scan(ScanRange.all(), LONG)) {
            assertEquals(List.of("a", "z"), keys(rows));
        }
        assertEquals(3, opens.size());
        // What was left of the lost ones is given back.
        await(() -> closes.containsAll(List.of("b:1x", "a:2", "b:2x")), "the parts are closed");
    }

    /** Rows of two moments must never meet, so what is lost later is said. */
    @Test
    void aViewThatIsLostAfterARowEndsTheScan() throws Exception {
        open = turn -> parts("a=1", "b=2");
        scan = token -> {
            if (token.equals("1")) {
                return page(null, "a");
            }
            throw lost();
        };
        try (var rows = ordered.scan(ScanRange.all(), LONG)) {
            assertEquals("a", rows.next().key().key().toUtf8());
            assertEquals("SCAN_RESTART_REQUIRED", assertThrows(HisarDbException.class, rows::hasNext).reason());
            assertEquals("SCAN_RESTART_REQUIRED", assertThrows(HisarDbException.class, rows::next).reason());
        }
        assertEquals(1, opens.size());
        await(() -> closes.contains("b:2"), "the rest is given back");
    }

    @Test
    void aPageWithoutAnAnswerIsAskedForAgainAtTheSameNode() {
        open = turn -> parts("a=1", "b=2");
        scan = token -> {
            if (pages.size() < 3) {
                throw pages.size() == 1 ? Status.UNAVAILABLE.asRuntimeException()
                        : refusal(Status.RESOURCE_EXHAUSTED, "SCAN_PAGE_CAPACITY_EXHAUSTED");
            }
            return token.equals("1") ? page(null, "a") : page(null, "z");
        };
        try (var rows = ordered.scan(ScanRange.all(), LONG)) {
            assertEquals(List.of("a", "z"), keys(rows));
        }
        assertEquals(List.of("a:1", "a:1", "a:1", "b:2"), pages);

        // Something that asking again cannot change.
        scan = token -> {
            throw refusal(Status.FAILED_PRECONDITION, "CLUSTER_MISMATCH");
        };
        assertEquals("CLUSTER_MISMATCH", assertThrows(HisarDbException.class,
                () -> ordered.scan(ScanRange.all(), LONG).hasNext()).reason());
    }

    @Test
    void anAnswerThatDoesNotComeEndsTheWait() {
        open = turn -> parts("a=1");
        scan = token -> null;
        long began = System.nanoTime();
        assertThrows(HisarDbException.class, () -> ordered.scan(ScanRange.all(), Duration.ofMillis(500)).hasNext());
        long took = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - began);
        assertTrue(took >= 300 && took < 5_000, "it took " + took + " ms");
    }

    /** The node with the rest of the rows is gone, as after a crash. What a program has to do is the same. */
    @Test
    void aNodeThatDiesAfterARowEndsTheScan() {
        open = turn -> parts("a=1", "b=2");
        scan = token -> {
            if (token.equals("1")) {
                return page(null, "a");
            }
            throw Status.UNAVAILABLE.asRuntimeException();
        };
        try (var rows = ordered.scan(ScanRange.all(), Duration.ofSeconds(1))) {
            rows.next();
            var lost = assertThrows(HisarDbException.class, rows::hasNext);
            assertEquals("SCAN_RESTART_REQUIRED", lost.reason());
            assertTrue(lost.getMessage().contains("node b"), lost.getMessage());
        }
    }

    /** Before the first row nothing is lost, so the scan does not wait for a node that says nothing. */
    @Test
    void aNodeThatSaysNothingIsLeftBeforeTheFirstRow() {
        open = turn -> turn == 1 ? parts("a=1") : parts("b=2");
        scan = token -> token.equals("1") ? null : page(null, "a");
        long began = System.nanoTime();
        try (var rows = ordered.scan(ScanRange.all(), LONG)) {
            assertEquals(List.of("a"), keys(rows));
        }
        assertEquals(2, opens.size());
        long took = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - began);
        assertTrue(took >= 4 && took < 15, "it took " + took + " s");
    }

    /** A page and the word that its view has ended can cross. Only what is said about an unread view counts. */
    @Test
    void theEndOfAViewThatWasReadIsNoLoss() throws Exception {
        var renewed = new java.util.concurrent.CountDownLatch(1);
        open = turn -> parts("a=1", "b=2");
        renew = token -> token.equals("1") ? RenewedScan.newBuilder().setEnded(RenewedScan.Ended.newBuilder()
                .setReason("NO_SIGN")).build() : RenewedScan.newBuilder().setLive(RenewedScan.Live.getDefaultInstance()).build();
        scan = token -> {
            if (token.equals("1")) {
                // The answer to the renewal overtakes this page.
                client.renewals().renew();
                try {
                    Thread.sleep(500);
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
                renewed.countDown();
                return page(null, "a");
            }
            return page(null, "z");
        };
        try (var rows = ordered.scan(ScanRange.all(), LONG)) {
            assertEquals("a", rows.next().key().key().toUtf8());
            assertTrue(renewed.await(0, TimeUnit.SECONDS));
            // The token of a page that has been read since says nothing either.
            renew = token -> RenewedScan.newBuilder().setLive(RenewedScan.Live.getDefaultInstance()).build();
            assertEquals(List.of("z"), keys(rows));
        }
        assertEquals(1, opens.size());
    }

    /** The answer to a renewal comes when the scan has gone on to the next page of the same view. */
    @Test
    void aLateWordAboutAnEarlierPageIsNoLoss() throws Exception {
        var go = new java.util.concurrent.CountDownLatch(1);
        open = turn -> parts("a=1");
        scan = token -> token.equals("1") ? page("2", "a") : token.equals("2") ? page("3", "b") : page(null, "c");
        renew = token -> {
            try {
                assertTrue(go.await(20, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                throw new AssertionError(interrupted);
            }
            return RenewedScan.newBuilder().setEnded(RenewedScan.Ended.newBuilder().setReason("NO_SIGN")).build();
        };
        try (var rows = ordered.scan(ScanRange.all(), LONG)) {
            rows.next();
            client.renewals().renew();
            await(() -> renewals.size() == 1, "the renewal arrives");
            // Another page of the view is fetched before its answer.
            assertTrue(rows.hasNext());
            go.countDown();
            Thread.sleep(300);
            assertEquals(List.of("b", "c"), keys(rows));
        }
    }

    @Test
    void theEndOfTheClientEndsWhoeverWaits() throws Exception {
        open = turn -> parts("a=1");
        scan = token -> token.equals("1") ? page("2", "a") : null;
        var rows = ordered.scan(ScanRange.all(), LONG);
        rows.next();
        var waits = java.util.concurrent.CompletableFuture.supplyAsync(() -> assertThrows(HisarDbException.class, rows::hasNext));
        await(() -> pages.contains("a:2"), "it waits for the next page");
        long began = System.nanoTime();
        client.close();
        assertEquals("CLIENT_CLOSED", waits.get(20, TimeUnit.SECONDS).reason());
        assertEquals("CLIENT_CLOSED", assertThrows(HisarDbException.class,
                () -> ordered.scan(ScanRange.all(), LONG).hasNext()).reason());
        assertEquals("CLIENT_CLOSED", assertThrows(HisarDbException.class,
                () -> client.collection("hashed", LONG)).reason());
        assertTrue(System.nanoTime() - began < TimeUnit.SECONDS.toNanos(5));
    }

    @Test
    void whoeverMayNotReadSeveralGroupsHearsWhy() {
        open = turn -> {
            throw refusal(Status.UNIMPLEMENTED, "SNAPSHOTS_DISABLED");
        };
        var failed = assertThrows(HisarDbException.class, () -> hashed.scan(ScanRange.all(), LONG).hasNext());
        assertEquals("SNAPSHOTS_DISABLED", failed.reason());
        assertTrue(failed.getMessage().contains("collection hashed"), failed.getMessage());
        assertEquals(1, opens.size());
        assertEquals(0, starts.size(), "no weaker scan in its place");
    }

    @Test
    void theViewsThatWaitAreRenewedUntilTheScanEnds() throws Exception {
        open = turn -> parts("a=1", "b=2", "b=3");
        scan = token -> token.equals("1") ? page("1+", "a") : page(null, "z");
        var rows = ordered.scan(ScanRange.all(), LONG);
        client.renewals().renew();
        assertEquals(List.of(), renewals, "nothing is open before the first row is asked for");
        assertTrue(rows.hasNext());
        client.renewals().renew();
        await(() -> renewals.size() == 3, "each view");
        assertEquals(List.of("a:1+", "b:2", "b:3"), renewals.stream().sorted().toList());

        // A node says that one of them has ended. The scan hears it before it gives another row.
        renew = token -> token.equals("3") ? RenewedScan.newBuilder().setEnded(RenewedScan.Ended.newBuilder().setReason("MAX_AGE"))
                .build() : RenewedScan.newBuilder().setLive(RenewedScan.Live.getDefaultInstance()).build();
        rows.next();
        client.renewals().renew();
        await(() -> renewals.size() == 6, "each view again");
        await(() -> {
            try {
                return !rows.hasNext();
            } catch (HisarDbException ended) {
                assertEquals("SCAN_RESTART_REQUIRED", ended.reason());
                assertTrue(ended.getMessage().contains("MAX_AGE"), ended.getMessage());
                return true;
            }
        }, "it ends");
        renewals.clear();
        client.renewals().renew();
        Thread.sleep(200);
        assertEquals(List.of(), renewals);
    }

    @Test
    void aScanThatIsClosedOrForgottenKeepsNothing() throws Exception {
        open = turn -> parts("a=" + turn, "b=" + turn);
        scan = token -> page(token + "+", "a");
        var rows = ordered.scan(ScanRange.all(), LONG);
        rows.next();
        rows.close();
        rows.close();
        await(() -> closes.size() == 2, "both views are closed");
        assertEquals(List.of("a:1+", "b:1"), closes.stream().sorted().toList());
        assertThrows(IllegalStateException.class, rows::hasNext);

        // Nobody closes this one. The nodes end it when no more signs come.
        ordered.scan(ScanRange.all(), LONG).next();
        await(() -> {
            System.gc();
            renewals.clear();
            client.renewals().renew();
            try {
                Thread.sleep(50);
            } catch (InterruptedException interrupted) {
                throw new AssertionError(interrupted);
            }
            return renewals.isEmpty();
        }, "a scan that nobody has is not renewed");
    }

    @Test
    void aRangeWithoutKeysAsksNobody() {
        for (var range : List.of(ScanRange.all().from(Bytes.utf8("b")).to(Bytes.utf8("b")),
                ScanRange.all().from(Bytes.utf8("b")).to(Bytes.utf8("a")), ScanRange.all().to(Bytes.EMPTY))) {
            assertFalse(ordered.scan(range, LONG).hasNext());
        }
        assertEquals(0, starts.size() + opens.size());
        assertThrows(IllegalArgumentException.class, () -> hashed.scan(ScanRange.all().prefix(Bytes.utf8("a")), LONG));
        assertThrows(IllegalArgumentException.class, () -> ordered.scan(ScanRange.partition(Bytes.utf8("a")), LONG));
    }

    @Test
    void aPrefixEndsBeforeTheNextOne() {
        var ends = new TreeMap<String, String>(Map.of("61", "62", "61ff", "62", "61ffff", "62", "00", "01", "7f", "80",
                "fe", "ff", "ff", "none", "ffff", "none", "", "none", "ff00", "ff01"));
        ends.forEach((prefix, end) -> {
            var range = ScanRange.all().prefix(Bytes.of(java.util.HexFormat.of().parseHex(prefix)));
            assertEquals(end, range.to() == null ? "none" : java.util.HexFormat.of().formatHex(range.to().toByteArray()),
                    prefix);
            assertEquals(prefix, range.from() == null ? "" : java.util.HexFormat.of().formatHex(range.from().toByteArray()));
        });
        for (int rows : new int[] {0, -1, 16_385}) {
            assertThrows(IllegalArgumentException.class, () -> ScanRange.all().pageRows(rows));
        }
    }
}
