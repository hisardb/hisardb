package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.CloseScanRequest;
import io.github.hisardb.v1.CloseScanResponse;
import io.github.hisardb.v1.OpenScanRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanResponse;
import io.github.hisardb.v1.ScanRow;
import io.github.hisardb.v1.ScanStart;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * The rows of a scan, in the order of their keys. It fetches them page by page, so a range can be larger than the memory.
 * One thread uses it at a time, and closes it if it does not read to the end:
 *
 * <pre>{@code
 * try (var rows = collection.scan(ScanRange.all().prefix(Bytes.utf8("order-")), Duration.ofSeconds(10))) {
 *     while (rows.hasNext()) {
 *         Row row = rows.next();
 *     }
 * }
 * }</pre>
 *
 * <p>All rows are from one moment. The nodes keep that state for the scan, for 10 minutes at most, and give it up earlier if a
 * group changes its leader or a node is short of room. If that happens before the program has got a row, the scan begins again
 * by itself. Afterwards it cannot go on without mixing two moments, so it fails with the reason
 * {@code SCAN_RESTART_REQUIRED}, also if the node with the next rows does not answer in time. The program then drops the
 * rows that it has and scans again.
 */
public final class HisarDbScan implements Iterator<Row>, AutoCloseable {
    private static final String RESTART = "SCAN_RESTART_REQUIRED";
    /** Said by a node that does not take snapshots of several groups. */
    private static final String DISABLED = "SNAPSHOTS_DISABLED";
    private static final Metadata.Key<String> ENDED = Metadata.Key.of("hisardb-scan-ended", Metadata.ASCII_STRING_MARSHALLER);
    /** The same request may be sent to the same node again. */
    private static final Set<String> BUSY = Set.of("SCAN_PAGE_CAPACITY_EXHAUSTED", "STORAGE_SPACE_LOW");
    private static final long ATTEMPT_NANOS = TimeUnit.SECONDS.toNanos(5);
    /** A node that does not give a page for so long is left if the scan can begin again elsewhere. */
    private static final long PATIENCE_NANOS = TimeUnit.SECONDS.toNanos(5);
    private static final long PAUSE_MILLIS = 10;
    private static final long MAX_PAUSE_MILLIS = 500;
    private static final long CLOSE_MILLIS = 1_000;

    /** One group: where to read it, and the token of its next page. */
    private record View(String node, ByteString token) {}

    /** What the renewals see, on their own thread. Only the scan holds it, so both can be collected together. */
    private static final class Views implements Renewals.Reader {
        /** In key order. The first one is read, and the others wait. */
        private final Deque<View> open = new ArrayDeque<>();
        private String ended;
        private ByteString endedToken;

        @Override
        public synchronized Map<String, List<ByteString>> views() {
            var tokens = new HashMap<String, List<ByteString>>();
            open.forEach(view -> tokens.computeIfAbsent(view.node(), any -> new java.util.ArrayList<>()).add(view.token()));
            return tokens;
        }

        @Override
        public synchronized void ended(ByteString token, String why) {
            // A page may have come in between. Then the view has another token or was read to its end.
            if (open.stream().anyMatch(view -> view.token().equals(token))) {
                ended = why;
                endedToken = token;
            }
        }

        synchronized String ended() {
            return ended;
        }

        synchronized View first() {
            return open.peekFirst();
        }

        /** Replaces the first one, or takes it away if there is no next page. */
        synchronized void next(View next) {
            var read = open.removeFirst();
            if (read.token().equals(endedToken)) {
                // Its page has come all the same. If there is another one, its node says whether it has it.
                ended = null;
                endedToken = null;
            }
            if (next != null) {
                open.addFirst(next);
            }
        }

        synchronized void add(View view) {
            open.addLast(view);
        }

        synchronized List<View> clear() {
            var all = List.copyOf(open);
            open.clear();
            ended = null;
            endedToken = null;
            return all;
        }
    }

    private final HisarDbClient cluster;
    private final Description collection;
    private final ScanRange range;
    private final Duration within;
    /** The group that has the whole range, or -1. */
    private final int group;
    private final Views views = new Views();
    private WeakReference<Renewals.Reader> renewed;
    private Iterator<ScanRow> page = java.util.Collections.emptyIterator();
    private boolean opened;
    /** The program has a row, so the moment is fixed. */
    private boolean given;
    private boolean closed;
    private HisarDbException failure;

    HisarDbScan(HisarDbClient cluster, Description collection, ScanRange range, Duration within) {
        this.cluster = cluster;
        this.collection = collection;
        this.range = range;
        this.within = within;
        this.group = Groups.of(collection, range);
        // There is nothing to ask.
        this.opened = range.empty();
    }

    /**
     * Whether there is another row. Waits for it if necessary.
     *
     * @throws HisarDbException if the rows did not come in time or the scan cannot go on. Then it is over
     */
    @Override
    public boolean hasNext() {
        if (page.hasNext()) {
            return true;
        }
        if (failure != null) {
            throw new HisarDbException(failure.getMessage(), failure.reason(), false, failure);
        }
        if (closed) {
            throw new IllegalStateException("The scan is closed");
        }
        try {
            return fetch(HisarDbClient.until(within));
        } catch (HisarDbException failed) {
            failure = failed;
            giveUp();
            throw failed;
        } catch (RuntimeException | Error failed) {
            close();
            throw failed;
        }
    }

    @Override
    public Row next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        given = true;
        var row = page.next();
        return new Row(new Key(range.partition() != null ? range.partition()
                : row.hasPartition() ? Wire.of(row.getPartition()) : null, Wire.of(row.getKey())), Wire.of(row.getValue()));
    }

    /** Lets the nodes give up what they keep for the scan. Without this they do it some time later. */
    @Override
    public void close() {
        if (!closed) {
            closed = true;
            page = java.util.Collections.emptyIterator();
            giveUp();
        }
    }

    private void giveUp() {
        if (renewed != null) {
            cluster.renewals().remove(renewed);
            renewed = null;
        }
        // All at once and without waiting. What this does not reach ends without renewals.
        for (var view : views.clear()) {
            cluster.nodes().to(view.node()).ifPresent(node -> PointServiceGrpc.newStub(node)
                    .withDeadlineAfter(CLOSE_MILLIS, TimeUnit.MILLISECONDS).closeScan(
                            CloseScanRequest.newBuilder().setContinuation(view.token()).build(), NOBODY));
        }
    }

    private static final StreamObserver<CloseScanResponse> NOBODY = new StreamObserver<>() {
        @Override
        public void onNext(CloseScanResponse closed) {}

        @Override
        public void onError(Throwable lost) {}

        @Override
        public void onCompleted() {}
    };

    /** Gets a page with a row, or finds that there is none. */
    private boolean fetch(long until) {
        long pause = PAUSE_MILLIS;
        while (true) {
            try {
                if (!opened) {
                    open(until);
                    opened = true;
                }
                while (!page.hasNext()) {
                    var view = views.first();
                    if (view == null) {
                        giveUp();
                        return false;
                    }
                    if (views.ended() != null) {
                        throw restart(views.ended(), null);
                    }
                    take(view.node(), next(view, until));
                }
                return true;
            } catch (HisarDbException lost) {
                if (!lost.reason().equals(RESTART) || given || until - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(pause)) {
                    throw lost;
                }
            }
            giveUp();
            opened = false;
            HisarDbClient.pause(pause, null);
            pause = Math.min(2 * pause, MAX_PAUSE_MILLIS);
        }
    }

    private void take(String node, ScanResponse answer) {
        views.next(answer.hasContinuation() ? new View(node, answer.getContinuation()) : null);
        page = answer.getRowsList().iterator();
    }

    private void open(long until) {
        var start = ScanStart.newBuilder().setClusterIncarnation(cluster.incarnation()).setCollection(Wire.of(collection.id()))
                .setLimit(range.pageRows());
        if (range.partition() != null) {
            start.setPartition(Wire.of(range.partition()));
        }
        if (range.from() != null && !range.from().isEmpty()) {
            start.setLower(Wire.of(range.from()));
        }
        if (range.to() != null) {
            start.setUpper(Wire.of(range.to()));
        }
        if (group >= 0) {
            var request = ScanRequest.newBuilder().setStart(start.setGroup(group)).build();
            record First(String node, ScanResponse page) {}
            var first = cluster.ask(group, start.getCollection(), until, null, (node, nanos) -> new First(node.id(),
                    PointServiceGrpc.newBlockingStub(node).withDeadlineAfter(nanos, TimeUnit.NANOSECONDS).scan(request)));
            if (first.page().hasContinuation()) {
                views.add(new View(first.node(), first.page().getContinuation()));
            }
            page = first.page().getRowsList().iterator();
        } else {
            var request = OpenScanRequest.newBuilder().setStart(start).build();
            try {
                cluster.ask(HisarDbClient.ANY, start.getCollection(), until, null, (node, nanos) ->
                        PointServiceGrpc.newBlockingStub(node).withDeadlineAfter(nanos, TimeUnit.NANOSECONDS)
                                .openScan(request)).getPartsList()
                        .forEach(part -> views.add(new View(part.getNode(), part.getToken())));
            } catch (HisarDbException failed) {
                throw !failed.reason().equals("UNIMPLEMENTED") && !failed.reason().equals(DISABLED) ? failed
                        : new HisarDbException("The range " + range + " of the collection " + collection.name() + " lies in"
                                + " several groups, and the nodes take no snapshots of several groups: their operator has not"
                                + " turned that on", DISABLED, false, failed);
            }
        }
        if (views.first() != null) {
            cluster.requireOpen(null, null);
            renewed = cluster.renewals().add(views);
        }
    }

    /** Only the node that has the view can go on with it. The same request gives the same rows again. */
    private ScanResponse next(View view, long until) {
        var node = cluster.nodes().to(view.node()).orElseThrow(() -> new HisarDbException("The node " + view.node()
                + " has a part of the scan, and the client was not told where it is", "NODE_UNKNOWN", false, null));
        var request = ScanRequest.newBuilder().setContinuation(view.token()).build();
        long patient = given ? until : Math.min(until, System.nanoTime() + PATIENCE_NANOS);
        long pause = PAUSE_MILLIS;
        while (true) {
            cluster.requireOpen(null, null);
            try {
                return PointServiceGrpc.newBlockingStub(node).withDeadlineAfter(
                        Math.max(1, Math.min(ATTEMPT_NANOS, patient - System.nanoTime())), TimeUnit.NANOSECONDS).scan(request);
            } catch (StatusRuntimeException failed) {
                String reason = HisarDbClient.reason(failed);
                if (Thread.currentThread().isInterrupted()) {
                    throw HisarDbClient.ended("The thread was interrupted", reason, null, failed);
                }
                boolean again = switch (failed.getStatus().getCode()) {
                    case UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, INTERNAL, UNKNOWN, ABORTED -> true;
                    case RESOURCE_EXHAUSTED -> BUSY.contains(reason);
                    default -> false;
                };
                if (reason.equals(RESTART)) {
                    String why = failed.getTrailers().get(ENDED);
                    throw restart(why == null ? "" : why, failed);
                }
                if (!again) {
                    throw HisarDbClient.ended("Refused with " + HisarDbClient.said(failed), reason, null, failed);
                }
                if (patient - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(pause)) {
                    if (given || patient != until) {
                        throw restart("the node " + view.node() + " gave no page in time: " + HisarDbClient.said(failed),
                                failed);
                    }
                    throw HisarDbClient.ended("No page in time. The node " + view.node() + " said "
                            + HisarDbClient.said(failed), reason, null, failed);
                }
            }
            HisarDbClient.pause(pause, null);
            pause = Math.min(2 * pause, MAX_PAUSE_MILLIS);
        }
    }

    private static HisarDbException restart(String why, Throwable cause) {
        return new HisarDbException("The state that the scan reads is lost" + (why.isEmpty() ? "" : ": " + why)
                + ". Drop its rows and scan again", RESTART, false, cause);
    }
}
