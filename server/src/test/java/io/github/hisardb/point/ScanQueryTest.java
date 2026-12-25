package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.ScanStart;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Input rules of a scan (ADR 0004, M1-03a). */
class ScanQueryTest {
    @Test
    void theLimitMustLieBetweenOneAnd16384Rows() {
        assertEquals(1, ScanQuery.of(start().setLimit(1).build()).limit());
        assertEquals(1024, ScanQuery.of(start().setLimit(1024).build()).limit());
        assertEquals(16384, ScanQuery.of(start().setLimit(16384).build()).limit());
        for (int limit : new int[] {0, 16385, Integer.MAX_VALUE, -1}) {
            assertThrows(IllegalArgumentException.class, () -> ScanQuery.of(start().setLimit(limit).build()),
                    "limit " + Integer.toUnsignedString(limit));
        }
        assertThrows(IllegalArgumentException.class, () -> ScanQuery.of(ScanStart.getDefaultInstance()),
                "an omitted limit reads as zero");
    }

    @Test
    void anUnsetBoundIsUnboundedAndASetBoundHoldsOneTo1024Bytes() {
        var unbounded = ScanQuery.of(start().setLimit(5).build());
        assertNull(unbounded.lower());
        assertNull(unbounded.upper());
        assertFalse(unbounded.empty());
        var largest = ByteString.copyFrom(new byte[PointCommand.MAX_KEY_BYTES]);
        assertEquals(largest, ScanQuery.of(start().setLower(largest).setLimit(5).build()).lower());
        assertThrows(IllegalArgumentException.class,
                () -> ScanQuery.of(start().setLower(ByteString.EMPTY).setLimit(5).build()), "a set empty lower bound");
        assertThrows(IllegalArgumentException.class,
                () -> ScanQuery.of(start().setUpper(ByteString.EMPTY).setLimit(5).build()), "a set empty upper bound");
        var tooLong = ByteString.copyFrom(new byte[PointCommand.MAX_KEY_BYTES + 1]);
        assertThrows(IllegalArgumentException.class,
                () -> ScanQuery.of(start().setUpper(tooLong).setLimit(5).build()));
    }

    @Test
    void equalBoundsAreEmptyAndReversedBoundsAreInvalidInUnsignedOrder() {
        var equal = ScanQuery.of(start().setLower(hex("7f")).setUpper(hex("7f")).setLimit(5).build());
        assertTrue(equal.empty());
        assertFalse(equal.contains(hex("7f")), "the upper bound is exclusive");
        // 80 sorts after 7f only as an unsigned byte.
        assertFalse(ScanQuery.of(start().setLower(hex("7f")).setUpper(hex("80")).setLimit(5).build()).empty());
        assertThrows(IllegalArgumentException.class,
                () -> ScanQuery.of(start().setLower(hex("80")).setUpper(hex("7f")).setLimit(5).build()));
        assertThrows(IllegalArgumentException.class,
                () -> ScanQuery.of(start().setLower(hex("ff00")).setUpper(hex("ff")).setLimit(5).build()),
                "a prefix sorts before its extensions");
    }

    @Test
    void containmentFollowsTheReferenceOrder() {
        List<ByteString> keys = new ArrayList<>(List.of(hex("ff00"), hex("80"), hex("00"), hex("ff"), hex("7f"),
                hex("00ff")));
        keys.sort(ScanQuery.ORDER);
        assertEquals(List.of(hex("00"), hex("00ff"), hex("7f"), hex("80"), hex("ff"), hex("ff00")), keys);
        var query = ScanQuery.of(start().setLower(hex("00ff")).setUpper(hex("ff")).setLimit(5).build());
        assertEquals(List.of(hex("00ff"), hex("7f"), hex("80")), keys.stream().filter(query::contains).toList());
        var tail = ScanQuery.of(start().setLower(hex("ff")).setLimit(5).build());
        assertEquals(List.of(hex("ff"), hex("ff00")), keys.stream().filter(tail::contains).toList());
        var head = ScanQuery.of(start().setUpper(hex("00ff")).setLimit(5).build());
        assertEquals(List.of(hex("00")), keys.stream().filter(head::contains).toList());
    }

    private static ScanStart.Builder start() {
        return ScanStart.newBuilder();
    }

    private static ByteString hex(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
