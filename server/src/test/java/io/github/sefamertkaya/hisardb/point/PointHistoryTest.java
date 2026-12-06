package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointHistory.Kind.DELETE;
import static io.github.sefamertkaya.hisardb.point.PointHistory.Kind.GET;
import static io.github.sefamertkaya.hisardb.point.PointHistory.Kind.PUT;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.PointHistory.Operation;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class PointHistoryTest {
    private static final ByteString FIRST = ByteString.copyFrom(new byte[] {(byte) 0x80});
    private static final ByteString SECOND = ByteString.copyFrom(new byte[] {(byte) 0xff});

    @Test
    void overlappingWriteCanLinearizeAfterReadDespiteStartingEarlier() {
        assertTrue(PointHistory.isLinearizable(List.of(
                new Operation(PUT, FIRST, 1, 8),
                new Operation(PUT, SECOND, 2, 4),
                new Operation(GET, SECOND, 5, 6),
                new Operation(GET, FIRST, 9, 10),
                new Operation(DELETE, null, 11, 12),
                new Operation(GET, null, 13, 14))));
    }

    @Test
    void readCannotIgnoreCompletedWrite() {
        assertFalse(PointHistory.isLinearizable(List.of(
                new Operation(PUT, FIRST, 1, 2),
                new Operation(PUT, SECOND, 3, 4),
                new Operation(GET, FIRST, 5, 6))));
    }

    @Test
    void presentEmptyDiffersFromMissing() {
        var write = new Operation(PUT, ByteString.EMPTY, 1, 2);
        assertTrue(PointHistory.isLinearizable(List.of(write, new Operation(GET, ByteString.EMPTY, 3, 4))));
        assertFalse(PointHistory.isLinearizable(List.of(write, new Operation(GET, null, 3, 4))));
        assertFalse(PointHistory.isLinearizable(List.of(new Operation(GET, ByteString.EMPTY, 3, 4))));
    }

    @Test
    void rejectsHistoriesAboveTheSearchLimit() {
        var read = new Operation(GET, null, 1, 2);
        assertThrows(IllegalArgumentException.class, () -> PointHistory.isLinearizable(Collections.nCopies(9, read)));
    }
}
