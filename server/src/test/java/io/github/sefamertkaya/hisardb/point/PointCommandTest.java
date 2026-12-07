package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

class PointCommandTest {
    private static final ByteString KEY = bytes("00ff");
    private static final ByteString INCARNATION = bytes("1597e75e501340af89b7d6e0f5e21ffc");
    private static final ByteString ID = bytes("017f22e279b07cc398c4dc0c0c07398f");
    private static final long SAMPLE = 0x017f22e279afL;

    @Test
    void canonicalFingerprintMatchesContract() {
        var put = new PointCommand.Put(KEY, ByteString.EMPTY, INCARNATION, ID, SAMPLE);
        assertEquals(bytes("c24839d036fb3093184773c069fc5179dbb4ce34d57892b3f97187bc3c1e38a9"),
                put.fingerprint());
        assertEquals(0x017f22e279b0L, put.timestampMillis());
        assertEquals(put.fingerprint(),
                new PointCommand.Put(KEY, ByteString.EMPTY, INCARNATION, ID, SAMPLE + 1).fingerprint());
        assertNotEquals(put.fingerprint(),
                new PointCommand.Put(KEY, bytes("00"), INCARNATION, ID, SAMPLE).fingerprint());
        assertNotEquals(put.fingerprint(),
                new PointCommand.Delete(KEY, INCARNATION, ID, SAMPLE).fingerprint());
    }

    @Test
    void versionOneEntriesPreserveAllCommandFields() {
        for (PointCommand command : List.of(new PointCommand.Bootstrap(INCARNATION, SAMPLE),
                new PointCommand.Get(KEY), new PointCommand.Put(KEY, ByteString.EMPTY, INCARNATION, ID, SAMPLE),
                new PointCommand.Put(KEY, bytes("ff0080"), INCARNATION, ID, SAMPLE),
                new PointCommand.Delete(KEY, INCARNATION, ID, SAMPLE))) {
            assertEquals(command, PointCommandCodec.decode(PointCommandCodec.encode(command)));
        }
        assertEquals(bytes("4853444201010000000200ff"), PointCommandCodec.encode(new PointCommand.Get(KEY)));
    }

    @Test
    void scanMarkerEntriesCarryExactlyTheirScanId() {
        var marker = new PointCommand.ScanMarker(bytes("000102030405060708090a0b0c0d0e0f"));
        assertEquals(bytes("4853444201" + "04" + "000102030405060708090a0b0c0d0e0f"),
                PointCommandCodec.encode(marker));
        assertEquals(marker, PointCommandCodec.decode(PointCommandCodec.encode(marker)));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("4853444201" + "04" + "000102030405060708090a0b0c0d0e")));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("4853444201" + "04" + "000102030405060708090a0b0c0d0e0f00")));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("4853444201" + "05" + "000102030405060708090a0b0c0d0e0f")),
                "the next operation tag is unknown");
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.ScanMarker(bytes("00")));
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.ScanMarker(null));
    }

    @Test
    void codecRejectsUnknownAndMalformedEntries() {
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("4853444202010000000200ff")));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("4853444201ff")));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("48534442010100000002ff")));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("4853444201010000000200ff00")));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("4853444201017fffffff")));
        assertThrows(IllegalArgumentException.class,
                () -> PointCommandCodec.decode(bytes("485344420101ffffffff")));
    }

    @Test
    void commandConstructionEnforcesBinaryInputLimits() {
        var longestKey = ByteString.copyFrom(new byte[PointCommand.MAX_KEY_BYTES]);
        var largestValue = ByteString.copyFrom(new byte[PointCommand.MAX_VALUE_BYTES]);
        long maxTimestamp = PointCommand.MAX_TIMESTAMP_MILLIS;
        var maxId = bytes("ffffffffffff70008000000000000000");
        var largest = new PointCommand.Put(longestKey, largestValue, INCARNATION, maxId, maxTimestamp);
        assertEquals(maxTimestamp, largest.timestampMillis());
        assertEquals(largest, PointCommandCodec.decode(PointCommandCodec.encode(largest)));

        assertThrows(IllegalArgumentException.class, () -> new PointCommand.Get(ByteString.EMPTY));
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.Get(longestKey.concat(bytes("00"))));
        assertThrows(IllegalArgumentException.class,
                () -> new PointCommand.Put(KEY, largestValue.concat(bytes("00")), INCARNATION, ID, SAMPLE));
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.Put(KEY, null, INCARNATION, ID, SAMPLE));
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.Delete(KEY, KEY, ID, SAMPLE));
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.Delete(KEY, INCARNATION, KEY, SAMPLE));
        assertThrows(IllegalArgumentException.class,
                () -> new PointCommand.Delete(KEY, INCARNATION, bytes("017f22e279b04cc398c4dc0c0c07398f"), SAMPLE));
        assertThrows(IllegalArgumentException.class,
                () -> new PointCommand.Delete(KEY, INCARNATION, bytes("017f22e279b07cc318c4dc0c0c07398f"), SAMPLE));
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.Bootstrap(INCARNATION, -1));
        assertThrows(IllegalArgumentException.class, () -> new PointCommand.Bootstrap(INCARNATION, maxTimestamp + 1));
    }

    private static ByteString bytes(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
