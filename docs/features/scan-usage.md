# Scanning with the generated Java bindings

> **For callers of the generated stubs.** Java programs use [the library](collections.md#scans), which does all of this. The examples here run against a group without collections, which only tests have. On a node, `ScanStart` also has the incarnation of the cluster, the ID of the collection and, for `Scan`, the group. The bounds are then keys of the collection. All other rules are the same.

A scan reads the keys of an interval in unsigned byte order, one page per call, from one point group (ADR 0004). Since M1-03e4 every voter serves Scan and CloseScan by default; the leader answers them. This guide uses only the Java messages and stubs that Maven generates from [point.proto](../../protocol/src/main/proto/hisardb/v1/point.proto) ([build](../development/java-build.md)) and gRPC. The contract is in the [point API](../specifications/point-api.md), and the behavior and its evidence in the [reference profile](point-reference.md#scan-rpc).

Every example below is copied from [`ScanUsageExampleIT`](../../server/src/test/java/io/github/hisardb/point/ScanUsageExampleIT.java), which runs them against three voters and checks that this page shows them exactly. The examples talk to one endpoint, the leader. A client of a real group retargets on `UNAVAILABLE`, which a follower answers; this release has no SDK that does it.

## What a scan guarantees

- A start of a non-empty interval commits a marker and pins a view: the committed state of the group at that marker. An empty interval (equal bounds) is answered at once with an empty final page. Every page of the scan reads that view, so later writes do not appear in it.
- Each page has at most the `limit` rows of the start and at most 2 MiB. The absence of a `continuation` token ends the scan. A page with a token can hold fewer rows, or none: a page can end by time, usually in less than half a second but without a guaranteed limit, before it knows whether another row follows. This happens mostly over many deleted values or many values written after the start of the scan. Never take an empty page for the end.
- A token is opaque, works only on the process that issued it, and only while its view lives. A view ends 30 seconds after the last sign of its client, which is a page or a `RenewScan` (its lease), but no later than 10 minutes after its start. It ends on CloseScan, at once when the first page is the last, 10 seconds after a later terminal page (within the lease), or earlier when the leader changes, a limit of its node is reached, or the process restarts. A token whose view has ended is rejected with `SCAN_RESTART_REQUIRED`.
- A scan changes no data. Its retries need no identity, and the same request may be sent again.

## Reasons

A rejection carries a machine-readable reason in the `hisardb-reason` trailer.

```java
static final Metadata.Key<String> REASON = Metadata.Key.of("hisardb-reason", Metadata.ASCII_STRING_MARSHALLER);

/** The machine-readable reason of a rejection, or an empty string if it has none. */
static String reason(StatusRuntimeException failure) {
    Metadata trailers = failure.getTrailers();
    String reason = trailers == null ? null : trailers.get(REASON);
    return reason == null ? "" : reason;
}
```

## One page, with retries

`UNAVAILABLE` and `DEADLINE_EXCEEDED` may hide a lost response, and three reasons say that nothing was proposed: `SCAN_PAGE_CAPACITY_EXHAUSTED` (the process serves 16 scan requests at once), `SCAN_CAPACITY_EXHAUSTED` (all 64 views of the process are in use; for a start only) and `STORAGE_SPACE_LOW`. After any of them the same request can be sent again after a backoff. After `UNAVAILABLE`, `DEADLINE_EXCEEDED` and `SCAN_PAGE_CAPACITY_EXHAUSTED` a continuation keeps its view while the leader keeps its term and the lease lasts, and a replayed continuation reads the same view from the same place. It returns the same page unless one of the two ended by time. Always use the rows and the token of one response together. At `STORAGE_SPACE_LOW` the leader soon releases its views, so a retried continuation then gets `SCAN_RESTART_REQUIRED`. Each attempt waits at most 5 seconds and never past the deadline, which bounds the retries and restarts of a page, not the whole scan. Every other failure is final for the request. A start retried after a lost response pins a second view; the first one has no owner and ends with its lease.

```java
/**
 * Reasons after which nothing was proposed and the same request may be sent again after a backoff. A continuation
 * keeps its view after SCAN_PAGE_CAPACITY_EXHAUSTED; at STORAGE_SPACE_LOW the leader soon releases its views, and
 * the retried continuation then requires a restart.
 */
static final Set<String> RETRY_SAME_REQUEST = Set.of("SCAN_PAGE_CAPACITY_EXHAUSTED", "SCAN_CAPACITY_EXHAUSTED",
        "STORAGE_SPACE_LOW");

/**
 * Sends one Scan request, and the same request again after a transient failure, until {@code deadline}. A scan
 * changes no data, so its retries need no identity.
 */
static ScanResponse page(PointServiceGrpc.PointServiceBlockingStub stub, ScanRequest request, Instant deadline)
        throws InterruptedException {
    long backoffMillis = 20;
    while (true) {
        try {
            long left = Math.max(1, Duration.between(Instant.now(), deadline).toMillis());
            return stub.withDeadlineAfter(Math.min(left, 5_000), TimeUnit.MILLISECONDS).scan(request);
        } catch (StatusRuntimeException failure) {
            Status.Code code = failure.getStatus().getCode();
            boolean retry = code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED
                    || (code == Status.Code.RESOURCE_EXHAUSTED && RETRY_SAME_REQUEST.contains(reason(failure)));
            if (!retry || Instant.now().plusMillis(backoffMillis).isAfter(deadline)) {
                throw failure;
            }
            Thread.sleep(backoffMillis);
            backoffMillis = Math.min(2 * backoffMillis, 1_000);
        }
    }
}
```

## A whole range

The rows of one view come from one committed state. When the view is lost, the example starts a new scan at the last key it returned; the rest of the rows then come from a later state. A caller that needs one state for the whole range starts again from its lower bound instead. A lost terminal continuation response can still be replayed for 10 seconds; after that, the same token requires a restart.

```java
/**
 * Reads the keys in [lower, upper) in unsigned byte order, pageRows rows per page; a null bound is unbounded.
 * The pages of one view show one committed state. If the view is lost, the scan continues on a new view from the
 * last key it returned, so the rows before and after that point come from different states.
 */
static void readRange(PointServiceGrpc.PointServiceBlockingStub stub, ByteString lower, ByteString upper,
        int pageRows, Instant deadline, Consumer<ScanRow> rows) throws InterruptedException {
    ByteString last = null;
    ScanRequest request = start(lower, upper, pageRows);
    while (request != null) {
        ScanResponse response;
        try {
            response = page(stub, request, deadline);
        } catch (StatusRuntimeException failure) {
            if (!"SCAN_RESTART_REQUIRED".equals(reason(failure)) || Instant.now().isAfter(deadline)) {
                throw failure;
            }
            // The new view starts at the last key returned, inclusive; the loop below skips that row.
            request = start(last == null ? lower : last, upper, pageRows);
            continue;
        }
        for (ScanRow row : response.getRowsList()) {
            if (!row.getKey().equals(last)) {
                rows.accept(row);
                last = row.getKey();
            }
        }
        request = response.hasContinuation()
                ? ScanRequest.newBuilder().setContinuation(response.getContinuation()).build()
                : null;
    }
}

static ScanRequest start(ByteString lower, ByteString upper, int pageRows) {
    ScanStart.Builder start = ScanStart.newBuilder().setLimit(pageRows);
    if (lower != null) {
        start.setLower(lower);
    }
    if (upper != null) {
        start.setUpper(upper);
    }
    return ScanRequest.newBuilder().setStart(start).build();
}
```

## Abandoning a scan

A view holds a RocksDB snapshot, which keeps every version that later writes replace until the view ends, and a pin of its process. A caller that stops before the last page should close the scan. A scan read to its terminal page needs no CloseScan: a one-page scan releases its view at once, and a longer one 10 seconds after its last page, or as soon as a new scan needs its pin. A failed CloseScan can be ignored, since the lease ends the view anyway.

```java
/**
 * Returns the first rows from lower on and abandons the scan. CloseScan releases its view at once; without it
 * the view would hold its snapshot until its lease ends.
 */
static List<ScanRow> firstRows(PointServiceGrpc.PointServiceBlockingStub stub, ByteString lower, int rows,
        Instant deadline) throws InterruptedException {
    // The first pages can be empty, or hold fewer rows, although more rows follow.
    var first = new ArrayList<ScanRow>();
    ScanRequest request = start(lower, null, rows);
    while (true) {
        ScanResponse response = page(stub, request, deadline);
        for (ScanRow row : response.getRowsList()) {
            if (first.size() < rows) {
                first.add(row);
            }
        }
        if (!response.hasContinuation()) {
            return first;
        }
        request = ScanRequest.newBuilder().setContinuation(response.getContinuation()).build();
        if (first.size() == rows) {
            break;
        }
    }
    try {
        stub.withDeadlineAfter(5, TimeUnit.SECONDS).closeScan(
                CloseScanRequest.newBuilder().setContinuation(request.getContinuation()).build());
    } catch (StatusRuntimeException ignored) {
        // The rows are already read, and the view ends with its lease anyway.
    }
    return first;
}
```

## One moment over several groups

`OpenScan` takes one snapshot of an interval that can reach over several groups. It is off until the measurement on real machines (M3-06) has passed: the nodes offer it only with `hisardb.point.snapshots.enabled`, and answer `UNIMPLEMENTED` otherwise ([behavior](point-reference.md#scans-over-several-groups)).

- Any node takes the call. The answer has one part for each group, in key order. A part names the node that holds its view, and only this node can read it.
- All parts show the same moment, which lies between the request and the answer.
- A view ends 30 seconds after the last page or renewal of its part. A client that reads the parts one after another sends `RenewScan` with the token of each part that waits. Any token of a part will do.
- No renewal keeps a view longer than 10 minutes. It ends earlier if 4% of the volume of its node are written meanwhile, or if the node is short of space. After its first 30 seconds it can also give way to a new scan, if all 64 snapshots of the group are in use; the 32 oldest never do. The `hisardb-scan-ended` trailer of `SCAN_RESTART_REQUIRED` then says `NO_SIGN`, `MAX_AGE`, `WRITTEN_BYTES`, `LOW_SPACE` or `SNAPSHOT_LIMIT`. After `MAX_AGE` and `WRITTEN_BYTES` the same scan would probably end the same way: read a smaller interval, or read the parts at the same time.
- If a part is lost, start the whole scan again and drop the rows that were read. The example therefore returns the rows only at the end. A client that hands them on earlier must be able to take them back.
- `SCAN_SNAPSHOT_UNAVAILABLE` means that the groups had no common moment in time, for example because one has no leader. Nothing is pinned. Try again after a pause.

```java
static final Metadata.Key<String> ENDED = Metadata.Key.of("hisardb-scan-ended", Metadata.ASCII_STRING_MARSHALLER);

/**
 * Reads the keys in [lower, upper) of all groups as they were at one moment. {@code nodes} has a stub for each node
 * ID. If a part is lost, the whole scan starts again, because a new view of one part would show another moment.
 */
static List<ScanRow> readSnapshot(Map<String, PointServiceGrpc.PointServiceBlockingStub> nodes, ByteString lower,
        ByteString upper, int pageRows, Instant deadline) throws InterruptedException {
    var any = List.copyOf(nodes.values());
    var request = OpenScanRequest.newBuilder().setStart(start(lower, upper, pageRows).getStart()).build();
    for (int attempt = 0;; attempt++) {
        try {
            // Any node takes the request, so another one is asked after a failure.
            var opened = any.get(attempt % any.size()).withDeadlineAfter(
                    Math.max(1, Math.min(6_000, Duration.between(Instant.now(), deadline).toMillis())),
                    TimeUnit.MILLISECONDS).openScan(request);
            return readParts(nodes, opened.getPartsList(), deadline);
        } catch (StatusRuntimeException failure) {
            boolean retry = switch (failure.getStatus().getCode()) {
                case UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED -> true;
                default -> "SCAN_RESTART_REQUIRED".equals(reason(failure));
            };
            var trailers = failure.getTrailers();
            String ended = trailers == null ? null : trailers.get(ENDED);
            // The same scan would meet these limits again. Read a smaller range, or its parts side by side.
            boolean tooLong = "MAX_AGE".equals(ended) || "WRITTEN_BYTES".equals(ended);
            if (!retry || tooLong || Instant.now().plusMillis(200).isAfter(deadline)) {
                throw failure;
            }
            Thread.sleep(200);
        }
    }
}

/** Reads one part after the other and renews all that are not finished. */
private static List<ScanRow> readParts(Map<String, PointServiceGrpc.PointServiceBlockingStub> nodes,
        List<ScanPart> parts, Instant deadline) throws InterruptedException {
    var unread = new ConcurrentLinkedQueue<>(parts);
    var rows = new ArrayList<ScanRow>();
    // Set when a part that waits has lost its view. What was read so far is then of no use.
    var lost = new AtomicReference<String>();
    try (var renewals = Executors.newSingleThreadScheduledExecutor()) {
        // A view ends 30 seconds after the last page or renewal.
        var renewal = renewals.scheduleWithFixedDelay(() -> renew(nodes, unread, lost), 8, 8, TimeUnit.SECONDS);
        try {
            for (ScanPart part : parts) {
                var token = part.getToken();
                while (token != null) {
                    if (lost.get() != null) {
                        var why = new Metadata();
                        why.put(REASON, "SCAN_RESTART_REQUIRED");
                        why.put(ENDED, lost.get());
                        throw Status.FAILED_PRECONDITION.withDescription("A part that waited has ended")
                                .asRuntimeException(why);
                    }
                    // A node that does not answer for so long may have lost the view.
                    var patience = Instant.now().plusSeconds(10);
                    var page = page(nodes.get(part.getNode()), ScanRequest.newBuilder().setContinuation(token).build(),
                            patience.isBefore(deadline) ? patience : deadline);
                    rows.addAll(page.getRowsList());
                    token = page.hasContinuation() ? page.getContinuation() : null;
                }
                unread.remove(part);
            }
            return rows;
        } finally {
            renewal.cancel(false);
            // All at once and without waiting, because a node that does not answer may be the reason why the scan
            // ended. A view that this does not reach ends without renewals.
            for (ScanPart part : unread) {
                PointServiceGrpc.newFutureStub(nodes.get(part.getNode()).getChannel())
                        .withDeadlineAfter(1, TimeUnit.SECONDS)
                        .closeScan(CloseScanRequest.newBuilder().setContinuation(part.getToken()).build());
            }
        }
    }
}

private static void renew(Map<String, PointServiceGrpc.PointServiceBlockingStub> nodes, Queue<ScanPart> unread,
        AtomicReference<String> lost) {
    unread.stream().collect(Collectors.groupingBy(ScanPart::getNode)).forEach((node, parts) -> {
        var request = RenewScanRequest.newBuilder();
        parts.forEach(part -> request.addContinuations(part.getToken()));
        try {
            var answer = nodes.get(node).withDeadlineAfter(2, TimeUnit.SECONDS).renewScan(request.build());
            for (int i = 0; i < parts.size(); i++) {
                // The reader may have finished a part meanwhile. Its view may end.
                if (answer.getScans(i).hasEnded() && unread.contains(parts.get(i))) {
                    lost.set(answer.getScans(i).getEnded().getReason());
                }
            }
        } catch (RuntimeException ignored) {
            // The next renewal tries again. An exception that leaves this method would stop them all.
        }
    });
}
```
