package io.github.hisardb.point;

import static io.github.hisardb.point.PointResult.Ack.OK;
import static io.github.hisardb.point.PointResult.Rejected.MUTATION_EXPIRED;
import static io.github.hisardb.point.PointResult.Rejected.MUTATION_ID_CONFLICT;
import static io.github.hisardb.point.PointResult.Rejected.MUTATION_INCARNATION_MISMATCH;
import static io.github.hisardb.point.PointResult.Rejected.MUTATION_TIMESTAMP_AHEAD;
import static io.github.hisardb.point.PointResult.Rejected.RETRY_CAPACITY_EXHAUSTED;
import static io.github.hisardb.point.PointStoreInspection.readMarker;
import static io.github.hisardb.point.PointStoreInspection.readStore;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksPointStoreTest {
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString OTHER_INCARNATION = hex("ff009b6fa72149c3a2057812b978887b");
    private static final ByteString KEY = hex("00ff");
    private static final ByteString OTHER_KEY = hex("00ff00");
    private static final ByteString OLD = hex("80");
    private static final ByteString NEW = hex("fe00");
    private static final long TIME = 10_000;

    @TempDir
    Path temp;

    @Test
    void committedMarkerCapturesItsOwnValueAndMissingDiffersFromEmpty() throws Exception {
        try (var store = RocksPointStore.create(temp.resolve("store"), INCARNATION)) {
            store.advance(0, 0);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(PointResult.Missing.KEY, store.apply(1, 2, new PointCommand.Get(KEY)));
            assertEquals(OK, store.apply(1, 3, put(ByteString.EMPTY, 1)));
            var captured = store.apply(1, 4, new PointCommand.Get(KEY));
            assertEquals(OK, store.apply(1, 5, delete(KEY, 2)));
            assertEquals(PointResult.Missing.KEY, store.apply(1, 6, new PointCommand.Get(KEY)));
            assertEquals(new PointResult.Found(ByteString.EMPTY), captured);
            assertEquals(OK, store.apply(1, 7, delete(KEY, 3)));
        }
    }

    /** ADR 0003 decision 8: the first committed bootstrap fixes the cluster profile; a later one keeps it. */
    @Test
    void theFirstBootstrapFixesTheClusterProfile() throws Exception {
        try (var store = RocksPointStore.create(temp.resolve("profile"), INCARNATION)) {
            store.advance(0, 0);
            assertEquals(java.util.Optional.empty(), store.committedProfile(), "no bootstrap yet");
            var off = new ClusterProfile(false, false);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME, off)));
            assertEquals(java.util.Optional.of(off), store.committedProfile());
            assertEquals(OK, store.apply(1, 2, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(java.util.Optional.of(off), store.committedProfile(), "a later bootstrap keeps it");
        }
    }

    @Test
    void aScanMarkerAdvancesTheAppliedPositionAndChangesNoData() throws Exception {
        var marker = new PointCommand.ScanMarker(hex("000102030405060708090a0b0c0d0e0f"));
        try (var uninitialized = RocksPointStore.create(temp.resolve("uninitialized"), INCARNATION)) {
            assertThrows(IOException.class, () -> uninitialized.apply(1, 0, marker), "a marker needs a bootstrap");
        }
        try (var store = RocksPointStore.create(temp.resolve("store"), INCARNATION)) {
            store.advance(0, 0);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(OK, store.apply(1, 2, put(OLD, 1)));
            assertEquals(OK, store.apply(1, 3, marker));
            assertEquals(OK, store.apply(2, 4, marker), "a continuation reuses the scan ID");
            assertEquals(new PointResult.Found(OLD), store.apply(2, 5, new PointCommand.Get(KEY)));
        }
        readStore(temp.resolve("store"), (db, families) -> {
            var state = readMarker(db, families.get(0));
            state.getInt();
            state.position(state.position() + 16);
            assertEquals(2, state.getLong(), "term of the last applied entry");
            assertEquals(5, state.getLong(), "index of the last applied entry");
            assertArrayEquals(OLD.toByteArray(), db.get(families.get(1), KEY.toByteArray()));
        });
    }

    /** ADR 0014 decision 2: a succession that breaks a rule is an entry like a marker, and says what is wrong. */
    @Test
    void aSuccessionThatBreaksARuleChangesNothing() throws Exception {
        var broken = SuccessionTest.broken();
        int number = 0;
        for (var step : broken.entrySet()) {
            Path one = temp.resolve("with-" + ++number);
            Path other = temp.resolve("without-" + number);
            try (var with = RocksPointStore.create(one, INCARNATION);
                    var without = RocksPointStore.create(other, INCARNATION)) {
                for (var store : java.util.List.of(with, without)) {
                    store.advance(0, 0);
                    assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
                    assertEquals(OK, store.apply(1, 2, put(OLD, 1)));
                }
                assertEquals(step.getValue(), with.apply(1, 3, new PointCommand.Succeed(step.getKey()), null,
                        SuccessionTest.GROUP));
                assertTrue(with.ended().isEmpty(), "the group goes on after " + step.getValue());
                without.advance(1, 3);
                for (var store : java.util.List.of(with, without)) {
                    assertEquals(OK, store.apply(1, 4, put(NEW, 2)));
                }
            }
            assertEquals(contents(other), contents(one), step.getValue().toString());
        }
        assertEquals(java.util.EnumSet.allOf(PointResult.NotEnded.class),
                java.util.EnumSet.copyOf(broken.values()), "every reason has a case");
    }

    @Test
    void aSuccessionNeedsABootstrapAndAMap() throws Exception {
        var step = new PointCommand.Succeed(SuccessionTest.STEP);
        try (var store = RocksPointStore.create(temp.resolve("empty"), INCARNATION)) {
            assertThrows(IOException.class, () -> store.apply(1, 0, step, null, SuccessionTest.GROUP));
        }
        try (var store = RocksPointStore.create(temp.resolve("no-map"), INCARNATION)) {
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            assertThrows(IOException.class, () -> store.apply(1, 1, step));
            assertTrue(store.ended().isEmpty());
        }
    }

    /**
     * ADR 0014 decision 2: from its last entry on, nothing changes the store or an image of it, neither a command nor an
     * entry of Ratis, also after a restore. Only one successor can exist.
     */
    @Test
    void afterTheLastEntryNothingChangesTheStoreOrItsImage() throws Exception {
        var marker = new PointCommand.ScanMarker(hex("000102030405060708090a0b0c0d0e0f"));
        var again = new Succession(SuccessionTest.STEP.rangeId(), SuccessionTest.STEP.ended(),
                new java.util.UUID(9, 9), 2, SuccessionTest.STEP.voters(), SuccessionTest.STEP.preferredLeader());
        var later = java.util.List.of(new PointCommand.Get(KEY), put(NEW, 1), put(NEW, 2), delete(KEY, 3), put(OLD, 1),
                marker, new PointCommand.Bootstrap(INCARNATION, TIME + 5),
                new PointCommand.Succeed(SuccessionTest.STEP), new PointCommand.Succeed(again));
        var ended = new PointResult.Ended(SuccessionTest.STEP);
        var writes = new java.util.concurrent.atomic.AtomicInteger();
        Path first = temp.resolve("first");
        Path atTheEnd = temp.resolve("image-at-the-end");
        Path afterwards = temp.resolve("image-afterwards");
        try (var store = RocksPointStore.create(first, INCARNATION, (term, index, command) -> writes.incrementAndGet())) {
            store.advance(0, 0);
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME)));
            assertEquals(OK, store.apply(1, 2, put(OLD, 1)));
            assertEquals(OK, store.apply(2, 3, new PointCommand.Succeed(SuccessionTest.STEP), null,
                    SuccessionTest.GROUP));
            assertEquals(new RocksPointStore.Ended(SuccessionTest.STEP, 3), store.ended().orElseThrow());
            assertEquals(new PointRecoveryWitness.Position(2, 3), store.checkpointTo(atTheEnd));
            int before = writes.get();
            applyAll(store, 4, later, ended);
            assertEquals(before, writes.get(), "nothing was written");
            assertEquals(new PointRecoveryWitness.Position(2, 3), store.checkpointTo(afterwards));
            assertThrows(IOException.class, () -> store.apply(9, 99, marker), "a gap is still refused");
        }
        var expected = contents(atTheEnd);
        assertEquals(expected, contents(first));
        assertEquals(expected, contents(afterwards));

        Path restored = temp.resolve("restored");
        try (var store = RocksPointStore.restore(restored, afterwards, INCARNATION, 2, 3, (term, index, command) -> {})) {
            assertEquals(new RocksPointStore.Ended(SuccessionTest.STEP, 3), store.ended().orElseThrow());
            applyAll(store, 4, later, ended);
        }
        assertEquals(expected, contents(restored));
    }

    private static void applyAll(RocksPointStore store, long from, java.util.List<? extends PointCommand> commands,
            PointResult expected) throws IOException {
        long index = from;
        for (var command : commands) {
            assertEquals(expected, store.apply(3, index++, command, (term, marker) -> {
                throw new AssertionError("a marker after the end captures nothing");
            }, SuccessionTest.GROUP), command.toString());
            store.advance(3, index++);
        }
    }

    @Test
    void matchingRetryPreservesLaterWriteAndRetiredIdCannotReenter() throws Exception {
        try (var store = RocksPointStore.create(temp.resolve("store"), INCARNATION)) {
            assertEquals(OK, store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME)));
            var first = put(OLD, 1);
            assertEquals(OK, store.apply(1, 1, first));
            assertEquals(OK, store.apply(1, 2, put(NEW, 2)));
            assertEquals(OK, store.apply(2, 3, first));
            assertEquals(MUTATION_ID_CONFLICT, store.apply(2, 4, put(NEW, 1)));
            assertEquals(MUTATION_ID_CONFLICT, store.apply(2, 5, delete(KEY, 1)));
            assertEquals(new PointResult.Found(NEW), store.apply(2, 6, new PointCommand.Get(KEY)));
            assertEquals(OK, store.apply(2, 7, new PointCommand.Put(OTHER_KEY, OLD, INCARNATION,
                    first.mutationId(), TIME)));

            long expiration = TIME + 60_000;
            assertEquals(MUTATION_ID_CONFLICT, store.apply(2, 8, new PointCommand.Put(KEY, NEW, INCARNATION,
                    first.mutationId(), expiration - 1)));
            assertEquals(MUTATION_EXPIRED, store.apply(2, 9, new PointCommand.Put(KEY, OLD, INCARNATION,
                    first.mutationId(), expiration)));
            assertEquals(MUTATION_EXPIRED, store.apply(3, 10, first));
            assertEquals(new PointResult.Found(NEW), store.apply(3, 11, new PointCommand.Get(KEY)));
        }
    }

    @Test
    void bootstrapAndWrongIncarnationCannotAdvanceWatermarkAfterInitialization() throws Exception {
        try (var store = RocksPointStore.create(temp.resolve("store"), INCARNATION)) {
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            assertEquals(OK, store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, TIME + 60_000)));
            assertEquals(MUTATION_INCARNATION_MISMATCH, store.apply(1, 2,
                    new PointCommand.Put(KEY, OLD, OTHER_INCARNATION, id(TIME, 1), TIME + 60_000)));
            assertEquals(OK, store.apply(1, 3, put(OLD, 1)));

            var exactlyAllowed = new PointCommand.Put(KEY, NEW, INCARNATION, id(TIME + 5_000, 2), TIME);
            var tooFarAhead = new PointCommand.Put(KEY, OLD, INCARNATION, id(TIME + 5_001, 3), TIME);
            assertEquals(OK, store.apply(1, 4, exactlyAllowed));
            assertEquals(MUTATION_TIMESTAMP_AHEAD, store.apply(1, 5, tooFarAhead));
            assertEquals(OK, store.apply(1, 6,
                    new PointCommand.Put(KEY, OLD, INCARNATION, tooFarAhead.mutationId(), TIME + 1)));
        }
    }

    @Test
    void capacityAcceptsDuplicatesAndCleanupPrunesAtMost256RowsPerAttempt() throws Exception {
        Path path = temp.resolve("quota");
        long expiration = TIME + 60_000;
        var fresh = new PointCommand.Put(KEY, NEW, INCARNATION, id(expiration, 0), expiration);
        try (var store = RocksPointStore.create(path, INCARNATION, 257)) {
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            for (int sequence = 1; sequence <= 257; sequence++) {
                assertEquals(OK, store.apply(1, sequence, put(OLD, sequence)));
            }
            assertEquals(OK, store.apply(1, 258, put(OLD, 1)));
            assertEquals(RETRY_CAPACITY_EXHAUSTED, store.apply(1, 259, put(NEW, 258)));
            assertEquals(new PointResult.Found(OLD), store.apply(1, 260, new PointCommand.Get(KEY)));
            assertEquals(OK, store.apply(2, 261, fresh));
            assertEquals(new PointResult.Found(NEW), store.apply(2, 262, new PointCommand.Get(KEY)));
        }

        readStore(path, (db, families) -> {
            var marker = readMarker(db, families.get(0));
            assertEquals(1, marker.getInt());
            byte[] incarnation = new byte[16];
            marker.get(incarnation);
            assertArrayEquals(INCARNATION.toByteArray(), incarnation);
            assertEquals(2, marker.getLong());
            assertEquals(262, marker.getLong());
            assertEquals(expiration, marker.getLong());
            assertEquals(2, marker.getInt());
            assertEquals(0, marker.remaining());

            assertArrayEquals(NEW.toByteArray(), db.get(families.get(1), KEY.toByteArray()));
            assertNull(db.get(families.get(2), KEY.concat(id(TIME, 256)).toByteArray()));
            assertNotNull(db.get(families.get(2), KEY.concat(id(TIME, 257)).toByteArray()));
            assertArrayEquals(fresh.fingerprint().toByteArray(),
                    db.get(families.get(2), KEY.concat(fresh.mutationId()).toByteArray()));
            try (var iter = db.newIterator(families.get(3))) {
                iter.seekToFirst();
                assertTrue(iter.isValid());
                var oldest = ByteBuffer.wrap(iter.key());
                assertEquals(expiration, oldest.getLong());
                assertEquals(KEY.concat(id(TIME, 257)), ByteString.copyFrom(oldest));
                iter.next();
                assertTrue(iter.isValid());
                var newest = ByteBuffer.wrap(iter.key());
                assertEquals(expiration + 60_000, newest.getLong());
                assertEquals(KEY.concat(fresh.mutationId()), ByteString.copyFrom(newest));
                iter.next();
                assertFalse(iter.isValid());
                iter.status();
            }
        });
    }

    /**
     * The oldest outcomes are deleted from the front of their order. A search that starts at the front passes every
     * deletion that RocksDB has not compacted away yet, so each mutation would get slower with every one before it.
     */
    @Test
    void theOutcomesThatExpiredBeforeDoNotSlowAMutation() throws Exception {
        int count = 30_000;
        try (var counters = org.rocksdb.RocksDB.open(temp.resolve("counters").toString());
                var store = RocksPointStore.create(temp.resolve("expiring"), INCARNATION)) {
            // The counters belong to the thread, whatever store it works on.
            counters.setPerfLevel(org.rocksdb.PerfLevel.ENABLE_COUNT);
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            long began = System.nanoTime();
            for (int i = 1; i <= count; i++) {
                // An outcome lives for 6,000 mutations.
                long now = TIME + 10L * i;
                if (i == 6_000 || i == count - 1_000) {
                    began = System.nanoTime();
                }
                if (i == count - 1_000) {
                    counters.getPerfContext().reset();
                }
                assertEquals(OK, store.apply(1, i, new PointCommand.Put(KEY, NEW, INCARNATION, id(now, i), now)));
                if (i == 7_000 || i == count) {
                    System.out.println("1,000 mutations after " + (i - 7_000) + " expired outcomes: "
                            + (System.nanoTime() - began) / 1_000_000 + " ms");
                }
            }
            long skipped = counters.getPerfContext().getInternalDeleteSkippedCount();
            assertTrue(skipped < 10_000, "1,000 mutations passed " + skipped + " deleted entries");
        }
    }

    /**
     * Where the search for expired outcomes starts is only in memory. So a store that was restored, also while more
     * outcomes than one mutation may prune had expired, must answer and end like one that ran through.
     */
    @Test
    void aRestoredStorePrunesTheSameOutcomesAsOneThatRanThrough() throws Exception {
        var random = new java.util.Random(45);
        Path through = temp.resolve("through");
        Path restored = temp.resolve("restored-0");
        var other = RocksPointStore.create(restored, INCARNATION);
        try (var store = RocksPointStore.create(through, INCARNATION)) {
            assertEquals(store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME)),
                    other.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME)));
            long now = TIME;
            int restores = 0;
            var sent = new java.util.ArrayList<PointCommand.Put>();
            for (int i = 1; i <= 12_000; i++) {
                now += random.nextInt(40);
                boolean jump = i % 2_500 == 0;
                if (jump) {
                    // About 2,500 outcomes expire at once, and each mutation prunes at most 256.
                    now += 70_000;
                }
                PointCommand.Put put;
                if (!sent.isEmpty() && random.nextInt(4) == 0) {
                    var again = sent.get(Math.max(0, sent.size() - 1 - random.nextInt(4_000)));
                    put = new PointCommand.Put(again.key(), random.nextInt(8) == 0 ? OLD : again.value(), INCARNATION,
                            again.mutationId(), now);
                } else {
                    var key = random.nextBoolean() ? KEY : OTHER_KEY;
                    put = new PointCommand.Put(key, NEW, INCARNATION, id(now - random.nextInt(2_000), i), now);
                    sent.add(put);
                }
                assertEquals(store.apply(1, i, put), other.apply(1, i, put), "command " + i);
                if (jump || i % 2_500 == 3 || random.nextInt(1_500) == 0) {
                    Path checkpoint = temp.resolve("checkpoint-" + ++restores);
                    other.checkpointTo(checkpoint);
                    other.close();
                    restored = temp.resolve("restored-" + restores);
                    other = RocksPointStore.restore(restored, checkpoint, INCARNATION, 1, i,
                            (term, index, command) -> {});
                }
            }
            assertTrue(restores >= 8, "restored " + restores + " times");
        } finally {
            other.close();
        }
        assertEquals(contents(through), contents(restored));
    }

    private static java.util.List<String> contents(Path path) throws Exception {
        var all = new java.util.ArrayList<String>();
        readStore(path, (db, families) -> {
            for (int family = 0; family < families.size(); family++) {
                try (var iterator = db.newIterator(families.get(family))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        all.add(family + " " + HexFormat.of().formatHex(iterator.key()) + " "
                                + HexFormat.of().formatHex(iterator.value()));
                    }
                    iterator.status();
                }
            }
        });
        return all;
    }

    @Test
    void failedPositionFencesLaterDataAndMetadata() throws Exception {
        Path path = temp.resolve("gap");
        try (var store = RocksPointStore.create(path, INCARNATION)) {
            store.apply(1, 0, new PointCommand.Bootstrap(INCARNATION, TIME));
            assertThrows(IOException.class, () -> store.apply(1, 2, put(OLD, 1)));
            assertThrows(IOException.class, () -> store.advance(1, 1));
            assertThrows(IOException.class, () -> store.apply(1, 1, put(OLD, 1)));
            assertThrows(IOException.class, store::ensureHealthy);
        }
        readStore(path, (db, families) -> {
            var marker = readMarker(db, families.get(0));
            assertEquals(0, marker.getLong(Integer.BYTES + 16 + Long.BYTES));
            assertNull(db.get(families.get(1), KEY.toByteArray()));
        });
        assertThrows(FileAlreadyExistsException.class, () -> RocksPointStore.create(path, INCARNATION));
    }

    @Test
    void missingOrConflictingBootstrapFencesTheGeneration() throws Exception {
        try (var uninitialized = RocksPointStore.create(temp.resolve("uninitialized"), INCARNATION);
                var conflicting = RocksPointStore.create(temp.resolve("conflicting"), INCARNATION)) {
            assertThrows(IOException.class, () -> uninitialized.apply(1, 0, new PointCommand.Get(KEY)));
            assertThrows(IOException.class, uninitialized::ensureHealthy);
            assertThrows(IOException.class, () -> conflicting.apply(1, 0,
                    new PointCommand.Bootstrap(OTHER_INCARNATION, TIME)));
            assertThrows(IOException.class, conflicting::ensureHealthy);
        }
    }

    private static PointCommand.Put put(ByteString value, int sequence) {
        return new PointCommand.Put(KEY, value, INCARNATION, id(TIME, sequence), TIME);
    }

    private static PointCommand.Delete delete(ByteString key, int sequence) {
        return new PointCommand.Delete(key, INCARNATION, id(TIME, sequence), TIME);
    }

    private static ByteString id(long timestamp, int sequence) {
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(timestamp << 16 | 0x7000L)
                .putLong(Long.MIN_VALUE | sequence)
                .array());
    }

    /**
     * ADR 0010 acceptance test 4: a failed sync of a newly created or restored generation fails the open, which fails
     * the start or, for an install reload, stops the node; a restore leaves nothing behind.
     */
    @Test
    void aFailedSyncOfANewGenerationFailsItsOpen() throws IOException {
        RocksPointStore.BeforeWrite failing = new RocksPointStore.BeforeWrite() {
            @Override
            public void beforeWrite(long term, long index, PointCommand command) {}

            @Override
            public void beforeSync(RocksPointStore.SyncPoint point) throws org.rocksdb.RocksDBException {
                if (point == RocksPointStore.SyncPoint.OPENED) {
                    throw new org.rocksdb.RocksDBException("Input/output error", new org.rocksdb.Status(
                            org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.None, "Input/output error"));
                }
            }
        };
        var created = assertThrows(IOException.class,
                () -> RocksPointStore.create(temp.resolve("created"), INCARNATION, failing));
        assertTrue(StorageErrors.isIoError(created), created::toString);

        Path data = temp.resolve("checkpoint");
        try (var live = RocksPointStore.create(temp.resolve("live"), INCARNATION)) {
            live.advance(1, 0);
            live.checkpointTo(data);
        }
        Path target = temp.resolve("restored");
        var restored = assertThrows(IOException.class,
                () -> RocksPointStore.restore(target, data, INCARNATION, 1, 0, failing));
        assertTrue(StorageErrors.isIoError(restored), restored::toString);
        assertFalse(java.nio.file.Files.exists(target), "the failed restore removed its generation");
        try (var store = RocksPointStore.restore(temp.resolve("healthy"), data, INCARNATION, 1, 0,
                (term, index, command) -> {})) {
            store.ensureHealthy();
        }
    }

    private static ByteString hex(String encoded) {
        return ByteString.copyFrom(HexFormat.of().parseHex(encoded));
    }
}
