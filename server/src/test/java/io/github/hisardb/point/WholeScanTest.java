package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.CollectionDefinition;
import io.github.hisardb.placement.CollectionDefinition.Strategy;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.v1.ScanRow;
import io.github.hisardb.v1.ScanStart;
import io.github.hisardb.v1.SnapshotAcquireRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class WholeScanTest {
    private static final ByteString IDENTITY = DefinitionsTest.identity(7);
    private static final CollectionDefinition ORDERED = new CollectionDefinition(7, IDENTITY, "orders", Strategy.ORDERED,
            List.of(text("g"), text("p")), List.of(2, 0, 3));
    private static final CollectionDefinition HASHED = CollectionDefinition.hashed(8, DefinitionsTest.identity(8), "users", 4);
    private static final KeyspaceMap MAP = KeyspaceMap.ofGroups(ByteString.copyFrom(new byte[16]), 1,
            IntStream.range(0, 4).mapToObj(g -> new KeyspaceMap.Group(new UUID(0, g + 1), List.of("a", "b", "c"), "a"))
                    .toList());

    private static ByteString text(String text) {
        return ByteString.copyFromUtf8(text);
    }

    private static ScanStart start(String partition, String lower, String upper) {
        var start = ScanStart.newBuilder().setLimit(5);
        if (partition != null) {
            start.setPartition(text(partition));
        }
        if (lower != null) {
            start.setLower(text(lower));
        }
        if (upper != null) {
            start.setUpper(text(upper));
        }
        return start.build();
    }

    /** As {@code group:lower..upper} for each part, with the bounds that a client sees. */
    private static List<String> parts(WholeScan scan) {
        var parts = new ArrayList<String>();
        scan.parts(MAP).forEach((group, query) -> {
            var shown = scan.shownBounds(query);
            parts.add(MAP.number(group) + ":" + (shown.lower() == null ? "" : shown.lower().toStringUtf8()) + ".."
                    + (shown.upper() == null ? "" : shown.upper().toStringUtf8()));
            assertEquals(5, query.limit());
            assertEquals(scan.collection().identity(), query.collection());
            assertNull(Definitions.NONE.with(scan.collection()).objection(query, MAP.number(group)), query::toString);
        });
        return parts;
    }

    @Test
    void thePartsComeInTheOrderOfTheKeysWhateverTheirGroups() {
        assertEquals(List.of("2:..g", "0:g..p", "3:p.."), parts(WholeScan.of(ORDERED, start(null, null, null))));
        assertEquals(List.of("2:f..g", "0:g..p", "3:p..q"), parts(WholeScan.of(ORDERED, start(null, "f", "q"))));
        assertEquals(List.of("0:g..p"), parts(WholeScan.of(ORDERED, start(null, "g", "p"))));
        assertEquals(List.of("0:h..h1"), parts(WholeScan.of(ORDERED, start(null, "h", "h1"))));
        assertEquals(List.of("3:z.."), parts(WholeScan.of(ORDERED, start(null, "z", null))));
        assertEquals(List.of("0:..", "1:..", "2:..", "3:.."), parts(WholeScan.of(HASHED, start(null, null, null))));
        int group = CollectionDefinition.group(HASHED.stored(text("p"), ByteString.EMPTY));
        assertEquals(List.of(group + ":.."), parts(WholeScan.of(HASHED, start("p", "a", "b"))));
        assertTrue(WholeScan.of(ORDERED, start(null, "h", "h")).empty());
        assertFalse(WholeScan.of(ORDERED, start(null, "h", "i")).empty());
    }

    @Test
    void refusesWhatTheCollectionDoesNotHave() {
        for (var wrong : List.of(start("p", null, null), start(null, "b", "a"), start(null, "a", null).toBuilder()
                .setLimit(0).build(), start(null, "a".repeat(1_025), null))) {
            assertThrows(IllegalArgumentException.class, () -> WholeScan.of(ORDERED, wrong));
        }
        for (var wrong : List.of(start(null, "a", null), start(null, null, "a"), start("", null, null),
                start("p", "a".repeat(1_024), null))) {
            assertThrows(IllegalArgumentException.class, () -> WholeScan.of(HASHED, wrong));
        }
    }

    @Test
    void anotherNodeGetsTheSameScan() {
        for (var scan : List.of(WholeScan.of(ORDERED, start(null, "f", null)), WholeScan.of(HASHED, start("p", null, "b")),
                WholeScan.of(HASHED, start(null, null, null)), WholeScan.of(new ScanQuery(text("a"), null, 3)))) {
            var request = SnapshotAcquireRequest.newBuilder();
            scan.addTo(request);
            assertEquals(scan, WholeScan.of(request.build()));
        }
    }

    /** Nothing of what the nodes put before a key gets out, also with bytes that look like it. */
    @Test
    void rowsAreShownAsTheyWereWritten() {
        for (var key : List.of(text("a"), ByteString.copyFrom(new byte[] {0, 2, 0, 0, 0, 7}), ByteString.copyFrom(
                new byte[] {(byte) 0xff, (byte) 0xff}))) {
            var ordered = ScanRow.newBuilder().setKey(ORDERED.stored(key)).setValue(text("v")).build();
            var part = WholeScan.of(ORDERED, start(null, null, null)).parts(MAP).values().iterator().next();
            assertEquals(List.of(ScanRow.newBuilder().setKey(key).setValue(text("v")).build()),
                    WholeScan.shown(ORDERED, part, List.of(ordered)));

            for (var sort : List.of(ByteString.EMPTY, key)) {
                var hashed = List.of(ScanRow.newBuilder().setKey(HASHED.stored(key, sort)).setValue(text("v")).build());
                var all = new WholeScan(HASHED, null, null, null, 1).parts(MAP).values().iterator().next();
                assertEquals(List.of(ScanRow.newBuilder().setPartition(key).setKey(sort).setValue(text("v")).build()),
                        WholeScan.shown(HASHED, all, hashed));
                var one = new WholeScan(HASHED, key, null, null, 1).parts(MAP).values().iterator().next();
                assertEquals(List.of(ScanRow.newBuilder().setKey(sort).setValue(text("v")).build()),
                        WholeScan.shown(HASHED, one, hashed));
            }
        }
    }
}
