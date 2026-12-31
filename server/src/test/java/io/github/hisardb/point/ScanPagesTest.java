package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.github.hisardb.v1.ScanResponse;
import io.github.hisardb.v1.ScanRow;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;

/** Pages and continuation tokens over pinned views, checked against a reference sorted map (M1-03c). */
@Timeout(300)
class ScanPagesTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[16]);
    private static final long TERM = 3;
    private static final HexFormat HEX = HexFormat.of();
    private static final List<ByteString> NOTABLE = List.of(hex("00"), hex("00ff"), hex("7f"), hex("80"), hex("ff"),
            hex("ff00"));
    private static final byte[] SECRET = new byte[ScanToken.KEY_BYTES];

    @TempDir
    Path directory;

    private final AtomicLong now = new AtomicLong();
    private final List<String> fences = new ArrayList<>();
    private final List<Integer> borrowersAtFence = new ArrayList<>();
    private PinnedSnapshots watched;
    private int stores;
    private long index;

    @Test
    void pagesMatchTheReferenceForEveryBoundCombinationWithMutationsAfterThePin() throws Exception {
        for (long seed = 1; seed <= 48; seed++) {
            var random = new Random(seed);
            try (var store = bootstrapped()) {
                var reference = new TreeMap<ByteString, ByteString>(ScanQuery.ORDER);
                int keys = random.nextInt(25);
                for (int i = 0; i < keys; i++) {
                    var key = key(random);
                    var value = value(random);
                    put(store, key, value);
                    reference.put(key, value);
                }
                var query = query(random);
                var registry = registry(64);
                var pages = pages(registry, Plain::new);
                var view = capture(registry, store, query);
                var expected = new ArrayList<>(slice(reference, query).entrySet());

                // Mutations land after the pin, before the first page and between every two pages.
                Between mutate = () -> {
                    for (int i = random.nextInt(4); i > 0; i--) {
                        var key = random.nextBoolean() && !reference.isEmpty() ? randomExisting(random, reference)
                                : key(random);
                        if (random.nextInt(3) == 0) {
                            delete(store, key);
                        } else {
                            put(store, key, value(random));
                        }
                    }
                };

                var context = "seed " + seed + ", " + describe(query) + ", keys " + reference.keySet().stream()
                        .map(k -> HEX.formatHex(k.toByteArray())).toList();
                var read = readAll(pages, registry, view, context, mutate);
                assertEquals(expected.size(), read.size(), context);
                for (int i = 0; i < expected.size(); i++) {
                    assertEquals(expected.get(i).getKey(), read.get(i).getKey(), context + ", row " + i);
                    assertEquals(expected.get(i).getValue(), read.get(i).getValue(), context + ", row " + i);
                }
                assertEquals(List.of(), fences, context);
            }
        }
    }

    /**
     * M1-46: rows among long runs of deleted keys, with the runs before the first row, between rows, after the last one
     * and around the bounds. Every row comes once and in order, and empty pages move on.
     */
    @Test
    void pagesOverDeletedRangesReturnEveryRowAndEndWithinTheirLimit() throws Exception {
        int empty = 0;
        for (int seed = 0; seed < 40; seed++) {
            var random = new Random(seed);
            try (var store = bootstrapped()) {
                var reference = new TreeMap<ByteString, ByteString>(ScanQuery.ORDER);
                int keys = 400;
                for (int i = 0; i < keys; i++) {
                    put(store, number(i), value(random));
                }
                if (random.nextBoolean()) {
                    // A checkpoint flushes, so the values and their deletions lie in a table and in the memtable.
                    store.checkpointTo(directory.resolve("flushed-" + seed));
                }
                int kept = random.nextInt(8);
                var live = new java.util.HashSet<Integer>();
                for (int i = 0; i < kept; i++) {
                    live.add(random.nextInt(keys));
                }
                for (int i = 0; i < keys; i++) {
                    if (live.contains(i)) {
                        var value = value(random);
                        put(store, number(i), value);
                        reference.put(number(i), value);
                    } else {
                        delete(store, number(i));
                    }
                }
                int from = random.nextInt(keys);
                var query = switch (random.nextInt(4)) {
                    case 0 -> new ScanQuery(null, null, 1 + random.nextInt(4));
                    case 1 -> new ScanQuery(number(from), null, 1 + random.nextInt(4));
                    case 2 -> new ScanQuery(null, number(from), ScanQuery.MAX_ROWS);
                    default -> new ScanQuery(number(from / 2), number(from), 2);
                };
                var registry = registry(64);
                int limit = 20 + random.nextInt(60);
                // The page's time ends at its first to fourth look at the clock, and at the same one in a replay.
                long tick = ScanPages.MAX_PAGE_TIME.toNanos() / (1 + random.nextInt(4)) + 1;
                var clock = new AtomicLong();
                var pages = pages(registry, Plain::new);
                pages.useLimits(limit, () -> clock.getAndAdd(tick));
                var view = capture(registry, store, query);
                var context = "seed " + seed + ", " + describe(query) + ", limit " + limit + ", tick " + tick
                        + ", live " + live;
                // A key deleted before the pin and written after it must not appear, and must not end the proof.
                put(store, number(random.nextInt(keys)), hex("ee"));
                var rows = new ArrayList<ScanRow>();
                var page = pages.first(view);
                int count = 1;
                while (true) {
                    rows.addAll(page.rows());
                    if (page.terminal()) {
                        break;
                    }
                    empty += page.rows().isEmpty() ? 1 : 0;
                    var token = page.continuation();
                    page = pages.next(pages.resolve(token));
                    assertEquals(page.rows(), pages.next(pages.resolve(token)).rows(), context + ": a replay");
                    assertTrue(++count <= 2 * keys, context + ": the scan moves on");
                }
                var expected = slice(reference, query);
                assertEquals(new ArrayList<>(expected.keySet()), rows.stream().map(ScanRow::getKey).toList(), context);
                assertEquals(new ArrayList<>(expected.values()), rows.stream().map(ScanRow::getValue).toList(), context);
                assertEquals(List.of(), fences, context);
                registry.release(view.scanId());
                assertEquals(0, store.pins().borrowers(), context);
            }
        }
        assertTrue(empty > 100, "only " + empty + " pages ended without a row");
    }

    /**
     * A page goes on while it has time, and otherwise ends after one step. The row behind the deleted range comes in both
     * cases.
     */
    @Test
    void anEmptyPageIsNotTheLastOne() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 300; i++) {
                put(store, number(i), hex("01"));
            }
            for (int i = 0; i < 299; i++) {
                delete(store, number(i));
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            pages.useLimits(100, () -> 0);
            var whole = pages.first(capture(registry, store, new ScanQuery(null, null, 10)));
            assertEquals(List.of(number(299)), whole.rows().stream().map(ScanRow::getKey).toList());
            assertTrue(whole.terminal(), "a page with time passes the whole range");

            var clock = new AtomicLong();
            pages.useLimits(100, () -> clock.getAndAdd(ScanPages.MAX_PAGE_TIME.toNanos()));
            var page = pages.first(capture(registry, store, new ScanQuery(null, null, 10)));
            int empty = 0;
            while (page.rows().isEmpty()) {
                assertFalse(page.terminal());
                var next = pages.resolve(page.continuation());
                page = pages.next(next);
                empty++;
            }
            // Each deleted key is two entries: its value and its deletion.
            assertTrue(empty >= 5 && empty <= 7, "empty pages: " + empty);
            assertEquals(List.of(number(299)), page.rows().stream().map(ScanRow::getKey).toList());
            assertTrue(page.terminal());
        }
    }

    /** What RocksDB names as the place where it stopped is not trusted: a wrong key costs time, never a row. */
    @Test
    void aWrongPlaceNeverHidesARow() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 300; i++) {
                put(store, number(i), hex("01"));
            }
            for (int i = 0; i < 300; i++) {
                if (i != 200) {
                    delete(store, number(i));
                }
            }
            var places = List.of(number(250), number(200), number(0), ByteString.EMPTY, hex("ffff"),
                    ByteString.copyFrom(new byte[PointCommand.MAX_STORED_KEY_BYTES + 1]));
            for (int i = 0; i < 2 * places.size(); i++) {
                var wrong = places.get(i / 2);
                // Every page has all the time it needs, or time for one step.
                long tick = i % 2 == 0 ? 0 : ScanPages.MAX_PAGE_TIME.toNanos();
                var clock = new AtomicLong();
                var registry = registry(64);
                var pages = pages(registry, iterator -> new Plain(iterator) {
                    @Override
                    public byte[] key() {
                        return isValid() ? super.key() : wrong.toByteArray();
                    }
                });
                pages.useLimits(100, () -> clock.getAndAdd(tick));
                var view = capture(registry, store, new ScanQuery(number(1), number(290), 10));
                var rows = new ArrayList<ScanRow>();
                var page = pages.first(view);
                while (true) {
                    rows.addAll(page.rows());
                    if (page.terminal()) {
                        break;
                    }
                    page = pages.next(pages.resolve(page.continuation()));
                }
                assertEquals(List.of(number(200)), rows.stream().map(ScanRow::getKey).toList());
                registry.release(view.scanId());
            }
            assertEquals(List.of(), fences);
        }
    }

    /** A page may need a proof for each of its rows, but holds only one of them open at a time. */
    @Test
    void theProofsOfAPageAreClosedAtOnce() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 600; i++) {
                put(store, number(i), hex("01"));
            }
            for (int i = 0; i < 600; i++) {
                if (i % 60 != 59) {
                    delete(store, number(i));
                }
            }
            var registry = registry(64);
            var opened = new ArrayList<RocksIterator>();
            var most = new AtomicLong();
            var pages = pages(registry, iterator -> {
                opened.add(iterator);
                most.accumulateAndGet(opened.stream().filter(RocksIterator::isOwningHandle).count(), Math::max);
                return new Plain(iterator);
            });
            pages.useLimits(20, () -> 0);
            var page = pages.first(capture(registry, store, new ScanQuery(null, null, 100)));
            assertEquals(10, page.rows().size());
            assertTrue(page.terminal());
            assertTrue(opened.size() > 10, "iterators: " + opened.size());
            assertEquals(2, most.get(), "the page's own iterator and one proof");
        }
    }

    /** A page that takes long ends at its last row, and only if another one follows. */
    @Test
    void aSlowPageEndsAfterARow() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 3; i++) {
                put(store, number(i), hex("01"));
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var clock = new AtomicLong();
            pages.useLimits(100, () -> clock.getAndAdd(ScanPages.MAX_PAGE_TIME.toNanos()));
            var page = pages.first(capture(registry, store, new ScanQuery(null, null, 10)));
            for (int i = 0; i < 3; i++) {
                assertEquals(List.of(number(i)), page.rows().stream().map(ScanRow::getKey).toList());
                assertEquals(i == 2, page.terminal());
                page = page.terminal() ? null : pages.next(pages.resolve(page.continuation()));
            }
        }
    }

    private static ByteString number(int i) {
        return ByteString.copyFromUtf8(String.format("k%05d", i));
    }

    @Test
    void theNotableKeysPageOneAtATimeInUnsignedOrder() throws Exception {
        try (var store = bootstrapped()) {
            for (var key : NOTABLE.reversed()) {
                put(store, key, key);
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var view = capture(registry, store, new ScanQuery(null, null, 1));
            var read = readAll(pages, registry, view, "notable keys", () -> {});
            assertEquals(NOTABLE, read.stream().map(ScanRow::getKey).toList());
        }
    }

    @Test
    void maximumSizeRowsFillOnePageEachAndStayUnderTheCap() throws Exception {
        try (var store = bootstrapped()) {
            var value = ByteString.copyFrom(new byte[PointCommand.MAX_VALUE_BYTES]);
            for (int i = 0; i < 3; i++) {
                var key = new byte[PointCommand.MAX_STORED_KEY_BYTES];
                java.util.Arrays.fill(key, (byte) (0xfd + i));
                put(store, ByteString.copyFrom(key), value);
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var view = capture(registry, store, new ScanQuery(null, null, ScanQuery.MAX_ROWS));
            var page = pages.first(view);
            int count = 1;
            while (true) {
                assertEquals(1, page.rows().size(), "two maximum rows exceed 2 MiB");
                assertTrue(page.toResponse().getSerializedSize() <= ScanPages.MAX_PAGE_BYTES);
                if (page.terminal()) {
                    break;
                }
                page = pages.next(pages.resolve(page.continuation()));
                count++;
            }
            assertEquals(3, count);
        }
    }

    @Test
    void thePageStopsAtTheLastRowThatFitsWithItsToken() throws Exception {
        try (var store = bootstrapped()) {
            var value = ByteString.copyFrom(new byte[300 * 1_024]);
            for (int i = 0; i < 20; i++) {
                put(store, ByteString.copyFrom(new byte[] {(byte) i}), value);
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var view = capture(registry, store, new ScanQuery(null, null, ScanQuery.MAX_ROWS));
            var page = pages.first(view);
            int total = 0;
            while (true) {
                var response = page.toResponse();
                int size = response.getSerializedSize();
                assertTrue(size <= ScanPages.MAX_PAGE_BYTES, "page of " + size + " bytes");
                total += page.rows().size();
                if (page.terminal()) {
                    break;
                }
                var nextRow = ScanRow.newBuilder().setKey(ByteString.copyFrom(new byte[] {(byte) total}))
                        .setValue(value).build();
                int withoutToken = size - ScanPages.tokenFieldBytes(page.rows().getLast().getKey());
                assertTrue(withoutToken + CodedOutputStream.computeMessageSize(ScanResponse.ROWS_FIELD_NUMBER, nextRow)
                        + ScanPages.tokenFieldBytes(nextRow.getKey()) > ScanPages.MAX_PAGE_BYTES,
                        "the next row would have fitted after " + total + " rows");
                page = pages.next(pages.resolve(page.continuation()));
            }
            assertEquals(20, total);
        }
    }

    @Test
    void theTokenCountsTowardTheCap() throws Exception {
        try (var store = bootstrapped()) {
            var first = row(hex("01"), PointCommand.MAX_VALUE_BYTES);
            long firstBytes = rowBytes(first);
            // The second row brings two rows to 10 bytes under the cap: they fit without a token, not with one.
            int value = (int) (ScanPages.MAX_PAGE_BYTES - firstBytes - 64);
            while (firstBytes + rowBytes(row(hex("02"), value)) < ScanPages.MAX_PAGE_BYTES - 10) {
                value++;
            }
            var second = row(hex("02"), value);
            assertEquals(ScanPages.MAX_PAGE_BYTES - 10, firstBytes + rowBytes(second));
            assertTrue(ScanPages.tokenFieldBytes(second.getKey()) > 10);
            put(store, first.getKey(), first.getValue());
            put(store, second.getKey(), second.getValue());
            put(store, hex("03"), hex("aa"));
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var view = capture(registry, store, new ScanQuery(null, null, ScanQuery.MAX_ROWS));
            var page = pages.first(view);
            assertEquals(1, page.rows().size(), "the second row does not fit with the token");
            var rest = pages.next(pages.resolve(page.continuation()));
            assertEquals(List.of(hex("02"), hex("03")), rest.rows().stream().map(ScanRow::getKey).toList());
            assertTrue(rest.terminal());
        }
    }

    @Test
    void smallRowsFillAPageUpToTheRowLimitOrTheCap() throws Exception {
        try (var store = bootstrapped()) {
            int count = ScanQuery.MAX_ROWS + 100;
            var small = ByteString.copyFrom(new byte[100]);
            for (int i = 0; i < count; i++) {
                put(store, number(i), small);
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            // A client that still asks for the earlier limit gets it.
            for (int limit : new int[] {ScanQuery.MAX_ROWS, 1_024}) {
                var page = pages.first(capture(registry, store, new ScanQuery(null, null, limit)));
                int total = 0;
                while (true) {
                    assertTrue(page.toResponse().getSerializedSize() <= ScanPages.MAX_PAGE_BYTES);
                    for (var row : page.rows()) {
                        assertEquals(number(total++), row.getKey());
                    }
                    if (page.terminal()) {
                        break;
                    }
                    assertEquals(limit, page.rows().size());
                    page = pages.next(pages.resolve(page.continuation()));
                }
                assertEquals(count, total);
            }
        }
        try (var store = bootstrapped()) {
            // 200 bytes a row: the cap comes first.
            var larger = ByteString.copyFrom(new byte[200]);
            for (int i = 0; i < ScanQuery.MAX_ROWS; i++) {
                put(store, number(i), larger);
            }
            var registry = registry(64);
            var page = pages(registry, Plain::new)
                    .first(capture(registry, store, new ScanQuery(null, null, ScanQuery.MAX_ROWS)));
            assertTrue(page.rows().size() > 9_000 && page.rows().size() < ScanQuery.MAX_ROWS, page.rows().size() + " rows");
            assertTrue(page.toResponse().getSerializedSize() <= ScanPages.MAX_PAGE_BYTES);
        }
    }

    private static ScanRow row(ByteString key, int valueBytes) {
        return ScanRow.newBuilder().setKey(key).setValue(ByteString.copyFrom(new byte[valueBytes])).build();
    }

    private static long rowBytes(ScanRow row) {
        return CodedOutputStream.computeMessageSize(ScanResponse.ROWS_FIELD_NUMBER, row);
    }

    @Test
    void aTerminalFirstPageReleasesTheViewAndATerminalContinuationReplays() throws Exception {
        try (var store = bootstrapped()) {
            put(store, hex("01"), hex("aa"));
            put(store, hex("02"), hex("bb"));
            var registry = registry(64);
            var pages = pages(registry, Plain::new);

            var whole = capture(registry, store, new ScanQuery(null, null, 2));
            var only = pages.first(whole);
            assertTrue(only.terminal(), "the lookahead found no third row");
            assertEquals(2, only.rows().size());
            assertEquals(0, registry.size(), "a terminal first page releases its view");
            assertEquals(0, store.liveSnapshots());

            var empty = capture(registry, store, new ScanQuery(hex("05"), null, 2));
            var none = pages.first(empty);
            assertTrue(none.terminal());
            assertEquals(List.of(), none.rows());
            assertEquals(0, registry.size(), "an empty first page releases its view");

            var split = capture(registry, store, new ScanQuery(null, null, 1));
            var first = pages.first(split);
            assertFalse(first.terminal());
            var last = pages.next(pages.resolve(first.continuation()));
            assertTrue(last.terminal());
            assertEquals(1, registry.size(), "a terminal continuation keeps the view for a replay");
            put(store, hex("03"), hex("cc"));
            assertEquals(last, pages.next(pages.resolve(first.continuation())), "the replay returns the same page");
            assertEquals(1, store.liveSnapshots());

            // The view stays only for the terminal hold, counted from the first terminal read: a replay does not
            // extend it.
            now.addAndGet(ScanRegistry.TERMINAL_HOLD.toNanos() - 1);
            assertEquals(last, pages.next(pages.resolve(first.continuation())), "a replay within the hold");
            now.addAndGet(1);
            assertThrows(RatisPointNode.ScanRestartRequired.class, () -> pages.resolve(first.continuation()));
            assertEquals(0, registry.size(), "the hold ended long before the lease");
            assertEquals(0, store.liveSnapshots());
        }
    }

    @Test
    void aReplayedContinuationReturnsTheSamePageAndToken() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 6; i++) {
                put(store, ByteString.copyFrom(new byte[] {(byte) i}), hex("0" + i));
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var view = capture(registry, store, new ScanQuery(null, null, 2));
            var first = pages.first(view);
            var second = pages.next(pages.resolve(first.continuation()));
            delete(store, ByteString.copyFrom(new byte[] {2}));
            var replay = pages.next(pages.resolve(first.continuation()));
            assertEquals(second, replay);
            assertArrayEquals(second.continuation().toByteArray(), replay.continuation().toByteArray());
        }
    }

    @Test
    void tokensFromAnotherProcessOrAReleasedViewRequireARestartAndAlteredOnesAreInvalid() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 4; i++) {
                put(store, ByteString.copyFrom(new byte[] {(byte) i}), hex("aa"));
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var view = capture(registry, store, new ScanQuery(null, null, 1));
            var token = pages.first(view).continuation();
            assertNotNull(token);

            var restartedRegistry = registry(64);
            var restarted = new ScanPages(restartedRegistry, INCARNATION, this::fence, otherSecret(),
                    Plain::new);
            assertThrows(RatisPointNode.ScanRestartRequired.class, () -> restarted.resolve(token),
                    "a restarted process does not know the scan ID");

            var forged = new ScanPages(registry, INCARNATION, this::fence, otherSecret(), Plain::new);
            assertThrows(IllegalArgumentException.class, () -> forged.resolve(token),
                    "a token whose MAC fails while its scan is live is invalid");
            var altered = token.toByteArray();
            altered[altered.length - 1] ^= 1;
            assertThrows(IllegalArgumentException.class, () -> pages.resolve(ByteString.copyFrom(altered)));
            assertThrows(IllegalArgumentException.class, () -> pages.resolve(token.substring(0, 10)));
            var unknownVersion = token.toByteArray();
            unknownVersion[0] = 2;
            assertThrows(RatisPointNode.ScanRestartRequired.class,
                    () -> pages.resolve(ByteString.copyFrom(unknownVersion)));

            assertEquals(1, pages.next(pages.resolve(token)).rows().size(), "the real token still works");

            now.addAndGet(ScanRegistry.LEASE.toNanos());
            assertThrows(RatisPointNode.ScanRestartRequired.class, () -> pages.resolve(token),
                    "an expired view requires a restart");
            assertEquals(0, store.liveSnapshots());

            var again = capture(registry, store, new ScanQuery(null, null, 1));
            var next = pages.first(again).continuation();
            var resolved = pages.resolve(next);
            registry.release(again.scanId());
            assertThrows(RatisPointNode.ScanRestartRequired.class, () -> pages.resolve(next));
            assertThrows(RatisPointNode.ScanRestartRequired.class, () -> pages.next(resolved),
                    "a view released between the token check and the read requires a restart");
            assertEquals(List.of(), fences);
        }
    }

    @Test
    void anIteratorFailureDiscardsThePageReleasesTheViewAndFences() throws Exception {
        // Status checks of a first page with limit 2 over five rows: 1 the seek, 2 the next to the second row, 3 the
        // lookahead. Of the continuation after it: 1 the seek to the last key, 2 the skip past it, 3 the next, 4 the
        // lookahead.
        for (int failAt : new int[] {1, 2, 3, 4}) {
            for (boolean continuation : new boolean[] {false, true}) {
                if (failAt == 4 && !continuation) {
                    continue;
                }
                for (boolean invalidate : new boolean[] {false, true}) {
                  for (boolean lowerBound : new boolean[] {false, true}) {
                    fences.clear();
                    borrowersAtFence.clear();
                    var context = "failure at status " + failAt + (continuation ? " of a continuation" : "")
                            + (invalidate ? ", iterator invalid" : "") + (lowerBound ? ", seek to the lower bound" : "");
                    try (var store = bootstrapped()) {
                        for (int i = 0; i < 5; i++) {
                            put(store, ByteString.copyFrom(new byte[] {(byte) i}), hex("aa"));
                        }
                        var registry = registry(64);
                        var calls = new AtomicInteger();
                        var armed = new java.util.concurrent.atomic.AtomicBoolean(!continuation);
                        var pages = pages(registry, iterator -> new Failing(iterator, calls, failAt, armed,
                                invalidate));
                        watched = store.pins();
                        var view = capture(registry, store, new ScanQuery(lowerBound ? hex("00") : null, null, 2));
                        ScanPages.Continuation next = null;
                        if (continuation) {
                            var first = pages.first(view);
                            assertEquals(2, first.rows().size(), context);
                            next = pages.resolve(first.continuation());
                            calls.set(0);
                            armed.set(true);
                        }
                        var resolved = next;
                        var failure = assertThrows(ScanPages.StorageFailure.class,
                                () -> {
                                    if (resolved == null) {
                                        pages.first(view);
                                    } else {
                                        pages.next(resolved);
                                    }
                                }, context);
                        assertTrue(failure.getCause() instanceof RocksDBException, context);
                        assertEquals(List.of("A scan page read failed"), fences, context);
                        assertEquals(List.of(0), borrowersAtFence, context + ": the borrow closes before the fence");
                        assertEquals(0, registry.size(), context + ": the view is released");
                        assertEquals(0, store.liveSnapshots(), context);
                    }
                  }
                }
            }
        }
        watched = null;
    }

    @Test
    void anInvariantOrIteratorCreationFailureFencesToo() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 4; i++) {
                put(store, ByteString.copyFrom(new byte[] {(byte) i}), hex("aa"));
            }
            watched = store.pins();
            var registry = registry(64);
            // The cursor reports a key below the lower bound, as a wrong comparator or a corrupt iterator would.
            var reordered = new ScanPages(registry, INCARNATION, this::fence, SECRET, iterator -> new Plain(iterator) {
                @Override
                public byte[] key() {
                    return new byte[] {0};
                }
            });
            var view = capture(registry, store, new ScanQuery(hex("02"), null, 2));
            var failure = assertThrows(ScanPages.StorageFailure.class, () -> reordered.first(view));
            assertTrue(failure.getCause() instanceof IllegalStateException);
            assertEquals(List.of("A scan page read failed"), fences);
            assertEquals(0, registry.size());

            var throwing = new ScanPages(registry, INCARNATION, this::fence, SECRET, iterator -> {
                throw new IllegalStateException("injected iterator creation failure");
            });
            var other = capture(registry, store, new ScanQuery(null, null, 2));
            assertThrows(ScanPages.StorageFailure.class, () -> throwing.first(other));
            assertEquals(2, fences.size());
            assertEquals(List.of(0, 0), borrowersAtFence);
            assertEquals(0, registry.size());
            assertEquals(0, store.liveSnapshots());
        }
        watched = null;
    }

    @Test
    void everyBoundPairOfTheNotableKeysMatchesTheReference() throws Exception {
        try (var store = bootstrapped()) {
            var reference = new TreeMap<ByteString, ByteString>(ScanQuery.ORDER);
            for (var key : List.of(hex("00"), hex("0000"), hex("00ff"), hex("01"), hex("7f"), hex("7fff"), hex("80"),
                    hex("8000"), hex("fe"), hex("ff"), hex("ff00"), hex("ffff"))) {
                put(store, key, key.concat(key));
                reference.put(key, key.concat(key));
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var bounds = new ArrayList<ByteString>();
            bounds.add(null);
            bounds.addAll(NOTABLE);
            for (var lower : bounds) {
                for (var upper : bounds) {
                    if (lower != null && upper != null && ScanQuery.ORDER.compare(lower, upper) > 0) {
                        continue;
                    }
                    for (int limit : new int[] {1, 2, ScanQuery.MAX_ROWS}) {
                        var query = new ScanQuery(lower, upper, limit);
                        var context = describe(query);
                        var read = readAll(pages, registry, capture(registry, store, query), context, () -> {});
                        assertEquals(List.copyOf(slice(reference, query).keySet()),
                                read.stream().map(ScanRow::getKey).toList(), context);
                        assertEquals(0, registry.size(), context);
                    }
                }
            }
            assertEquals(List.of(), fences);
            assertEquals(0, store.liveSnapshots());
        }
    }

    @Test
    void concurrentContinuationsOfOneScanReturnTheSamePage() throws Exception {
        try (var store = bootstrapped()) {
            for (int i = 0; i < 40; i++) {
                put(store, ByteString.copyFrom(new byte[] {(byte) i}), ByteString.copyFrom(new byte[1_000]));
            }
            var registry = registry(64);
            var pages = pages(registry, Plain::new);
            var view = capture(registry, store, new ScanQuery(null, null, 10));
            var token = pages.first(view).continuation();
            var expected = pages.next(pages.resolve(token));
            var threads = java.util.concurrent.Executors.newFixedThreadPool(8);
            try {
                var results = new ArrayList<java.util.concurrent.Future<ScanPages.Page>>();
                for (int i = 0; i < 64; i++) {
                    results.add(threads.submit(() -> pages.next(pages.resolve(token))));
                }
                for (int i = 0; i < 8; i++) {
                    put(store, ByteString.copyFrom(new byte[] {(byte) (0x80 + i)}), hex("aa"));
                }
                for (var result : results) {
                    assertEquals(expected, result.get(60, java.util.concurrent.TimeUnit.SECONDS));
                }
            } finally {
                threads.shutdownNow();
            }
            assertEquals(0, store.pins().borrowers());
            assertEquals(1, store.liveSnapshots());
        }
    }

    @Test
    void theReservedTokenSizeIsTheIssuedTokenSize() {
        for (int length : new int[] {1, 2, 127, 128, PointCommand.MAX_STORED_KEY_BYTES}) {
            var lastKey = ByteString.copyFrom(new byte[length]);
            var token = ScanToken.issue(SECRET, INCARNATION, ByteString.copyFrom(new byte[16]),
                    ByteString.copyFrom(new byte[16]), lastKey);
            assertEquals(CodedOutputStream.computeBytesSize(ScanResponse.CONTINUATION_FIELD_NUMBER, token),
                    ScanPages.tokenFieldBytes(lastKey), "last key of " + length + " bytes");
        }
    }

    /** Reads every page of a view, replaying each continuation once, and checks the shape of every page. */
    private static List<ScanRow> readAll(ScanPages pages, ScanRegistry registry, ScanRegistry.Captured view,
            String context, Between between) throws IOException {
        var rows = new ArrayList<ScanRow>();
        between.run();
        var page = pages.first(view);
        while (true) {
            assertTrue(page.rows().size() <= view.query().limit(), context);
            assertTrue(page.toResponse().getSerializedSize() <= ScanPages.MAX_PAGE_BYTES, context);
            rows.addAll(page.rows());
            if (page.terminal()) {
                break;
            }
            assertFalse(page.rows().isEmpty(), context + ": a page with a token holds a row");
            between.run();
            var next = pages.next(pages.resolve(page.continuation()));
            assertEquals(next, pages.next(pages.resolve(page.continuation())), context + ": replay");
            assertFalse(next.rows().isEmpty(), context + ": a token promises another row");
            if (next.terminal()) {
                assertEquals(1, registry.size(), context + ": the view outlives a terminal continuation");
                registry.release(view.scanId());
            }
            page = next;
        }
        return rows;
    }

    private void fence(String reason, Throwable cause) {
        fences.add(reason);
        if (watched != null) {
            borrowersAtFence.add(watched.borrowers());
        }
    }

    /** A mutation step run after the pin, before the first page and between pages. */
    @FunctionalInterface
    private interface Between {
        void run() throws IOException;
    }

    private ScanPages pages(ScanRegistry registry, Function<RocksIterator, ScanPages.Cursor> cursors) {
        return new ScanPages(registry, INCARNATION, this::fence, SECRET, cursors);
    }

    private ScanRegistry registry(int pins) {
        return new ScanRegistry(now::get, pins, ScanRegistry.LEASE);
    }

    private ScanRegistry.Captured capture(ScanRegistry registry, RocksPointStore store, ScanQuery query)
            throws IOException {
        var scanId = registry.reserve(query, TERM, store.generation());
        store.apply(TERM, ++index, new PointCommand.ScanMarker(scanId),
                (term, marker) -> registry.capture(marker.scanId(), term, 0, true, store.generation(), store.pins()));
        return registry.captured(scanId).orElseThrow();
    }

    private RocksPointStore bootstrapped() throws IOException {
        var store = RocksPointStore.create(directory.resolve("points-" + stores++), INCARNATION);
        store.advance(1, 0);
        store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, 100));
        index = 1;
        return store;
    }

    private void put(RocksPointStore store, ByteString key, ByteString value) throws IOException {
        index++;
        assertEquals(PointResult.Ack.OK, store.apply(TERM, index, new PointCommand.Put(key, value, INCARNATION,
                mutationId(index), 100)));
    }

    private void delete(RocksPointStore store, ByteString key) throws IOException {
        index++;
        assertEquals(PointResult.Ack.OK, store.apply(TERM, index, new PointCommand.Delete(key, INCARNATION,
                mutationId(index), 100)));
    }

    private static ByteString mutationId(long index) {
        return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(100L << 16 | 0x7000L)
                .putLong(Long.MIN_VALUE | index).array());
    }

    private static ByteString key(Random random) {
        if (random.nextInt(3) == 0) {
            return NOTABLE.get(random.nextInt(NOTABLE.size()));
        }
        var bytes = new byte[1 + random.nextInt(3)];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) new int[] {0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff}[random.nextInt(6)];
        }
        return ByteString.copyFrom(bytes);
    }

    private static ByteString value(Random random) {
        var bytes = new byte[random.nextInt(4)];
        random.nextBytes(bytes);
        return ByteString.copyFrom(bytes);
    }

    private static ByteString randomExisting(Random random, NavigableMap<ByteString, ByteString> map) {
        return new ArrayList<>(map.keySet()).get(random.nextInt(map.size()));
    }

    private static ScanQuery query(Random random) {
        ByteString lower = random.nextInt(3) == 0 ? null : key(random);
        ByteString upper = random.nextInt(3) == 0 ? null : key(random);
        if (lower != null && upper != null && ScanQuery.ORDER.compare(lower, upper) > 0) {
            var swap = lower;
            lower = upper;
            upper = swap;
        }
        int limit = random.nextInt(4) == 0 ? ScanQuery.MAX_ROWS : 1 + random.nextInt(4);
        return new ScanQuery(lower, upper, limit);
    }

    private static Map<ByteString, ByteString> slice(NavigableMap<ByteString, ByteString> map, ScanQuery query) {
        var result = new TreeMap<ByteString, ByteString>(ScanQuery.ORDER);
        map.forEach((key, value) -> {
            if (query.contains(key)) {
                result.put(key, value);
            }
        });
        return result;
    }

    private static String describe(ScanQuery query) {
        return "lower " + (query.lower() == null ? "none" : HEX.formatHex(query.lower().toByteArray())) + ", upper "
                + (query.upper() == null ? "none" : HEX.formatHex(query.upper().toByteArray())) + ", limit "
                + query.limit();
    }

    private static ByteString hex(String hex) {
        return ByteString.copyFrom(HEX.parseHex(hex));
    }

    private static byte[] otherSecret() {
        var secret = new byte[ScanToken.KEY_BYTES];
        secret[0] = 1;
        return secret;
    }

    /** The production behavior, for tests that inject nothing. */
    private static class Plain implements ScanPages.Cursor {
        private final RocksIterator iterator;

        Plain(RocksIterator iterator) {
            this.iterator = iterator;
        }

        @Override
        public void seekToFirst() {
            iterator.seekToFirst();
        }

        @Override
        public void seek(byte[] key) {
            iterator.seek(key);
        }

        @Override
        public void next() {
            iterator.next();
        }

        @Override
        public boolean isValid() {
            return iterator.isValid();
        }

        @Override
        public byte[] key() {
            return iterator.key();
        }

        @Override
        public byte[] value() {
            return iterator.value();
        }

        @Override
        public void status() throws RocksDBException {
            iterator.status();
        }
    }

    /**
     * Fails the {@code failAt}-th status check once armed. With {@code invalidate} the failed step also leaves the
     * iterator invalid, as RocksDB does on an I/O error, which would read as the end of the range without the check.
     */
    private static final class Failing implements ScanPages.Cursor {
        private final Plain plain;
        private final AtomicInteger calls;
        private final int failAt;
        private final java.util.concurrent.atomic.AtomicBoolean armed;
        private final boolean invalidate;
        private boolean failed;

        Failing(RocksIterator iterator, AtomicInteger calls, int failAt,
                java.util.concurrent.atomic.AtomicBoolean armed, boolean invalidate) {
            this.plain = new Plain(iterator);
            this.calls = calls;
            this.failAt = failAt;
            this.armed = armed;
            this.invalidate = invalidate;
        }

        @Override
        public void seekToFirst() {
            plain.seekToFirst();
        }

        @Override
        public void seek(byte[] key) {
            plain.seek(key);
        }

        @Override
        public void next() {
            plain.next();
        }

        @Override
        public boolean isValid() {
            return !failed && plain.isValid();
        }

        @Override
        public byte[] key() {
            return plain.key();
        }

        @Override
        public byte[] value() {
            return plain.value();
        }

        @Override
        public void status() throws RocksDBException {
            plain.status();
            if (armed.get() && calls.incrementAndGet() == failAt) {
                failed = invalidate;
                throw new RocksDBException("injected iterator failure");
            }
        }
    }
}
