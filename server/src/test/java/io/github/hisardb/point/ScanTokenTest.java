package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.util.Arrays;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/** The continuation token format and its issuer check (ADR 0004 decision 6, M1-03a). */
class ScanTokenTest {
    private static final byte[] SECRET = HexFormat.of().parseHex("0f".repeat(32));
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString GENERATION = hex("11".repeat(16));
    private static final ByteString SCAN = hex("000102030405060708090a0b0c0d0e0f");

    @Test
    void anIssuedTokenHasTheVersionOneLayoutAndVerifiesOnlyForItsIssuer() throws Exception {
        var encoded = ScanToken.issue(SECRET, INCARNATION, GENERATION, SCAN, hex("00ff"));
        assertEquals(1 + 16 + 4 + 2 + 32, encoded.size());
        assertEquals("01" + "000102030405060708090a0b0c0d0e0f" + "00000002" + "00ff",
                HexFormat.of().formatHex(encoded.substring(0, 23).toByteArray()));
        var token = ScanToken.decode(encoded);
        assertEquals(SCAN, token.scanId());
        assertEquals(hex("00ff"), token.lastKey());
        assertTrue(token.verify(SECRET, INCARNATION, GENERATION));

        byte[] otherSecret = SECRET.clone();
        otherSecret[0] ^= 1;
        assertFalse(token.verify(otherSecret, INCARNATION, GENERATION), "another process's key");
        assertFalse(token.verify(SECRET, hex("ff009b6fa72149c3a2057812b978887b"), GENERATION), "another incarnation");
        assertFalse(token.verify(SECRET, INCARNATION, hex("12".repeat(16))), "another store generation");
    }

    @Test
    void changingAnyByteAfterTheVersionFailsTheIssuerCheckOrTheLayout() throws Exception {
        byte[] encoded = ScanToken.issue(SECRET, INCARNATION, GENERATION, SCAN, hex("00ff")).toByteArray();
        for (int i = 1; i < encoded.length; i++) {
            byte[] altered = encoded.clone();
            altered[i] ^= 0x01;
            try {
                assertFalse(ScanToken.decode(ByteString.copyFrom(altered)).verify(SECRET, INCARNATION, GENERATION),
                        "byte " + i);
            } catch (ScanToken.Invalid invalid) {
                assertEquals(ScanToken.Rejection.MALFORMED, invalid.rejection(), "byte " + i);
            }
        }
    }

    @Test
    void anotherVersionIsUnknownAndABrokenLayoutIsMalformed() throws Exception {
        byte[] encoded = ScanToken.issue(SECRET, INCARNATION, GENERATION, SCAN, hex("00ff")).toByteArray();
        byte[] otherVersion = encoded.clone();
        otherVersion[0] = 2;
        assertEquals(ScanToken.Rejection.UNKNOWN_VERSION, rejection(otherVersion));
        assertEquals(ScanToken.Rejection.MALFORMED, rejection(new byte[0]));
        assertEquals(ScanToken.Rejection.MALFORMED, rejection(Arrays.copyOf(encoded, encoded.length - 1)));
        assertEquals(ScanToken.Rejection.MALFORMED, rejection(Arrays.copyOf(encoded, encoded.length + 1)));
        byte[] negativeLength = HexFormat.of().parseHex("01" + "00".repeat(16) + "ffffffff" + "00".repeat(32));
        assertEquals(ScanToken.Rejection.MALFORMED, rejection(negativeLength));
        byte[] hugeLength = encoded.clone();
        hugeLength[17] = 0x7f;
        assertEquals(ScanToken.Rejection.MALFORMED, rejection(hugeLength));
    }

    @Test
    void anEmptyLastKeyIsATokenOfItsOwn() throws Exception {
        var begin = ScanToken.decode(ScanToken.issue(SECRET, INCARNATION, GENERATION, SCAN, ByteString.EMPTY));
        assertTrue(begin.lastKey().isEmpty() && begin.verify(SECRET, INCARNATION, GENERATION));
        var later = ScanToken.decode(ScanToken.issue(SECRET, INCARNATION, GENERATION, SCAN, hex("00")));
        assertFalse(new ScanToken(1, SCAN, ByteString.EMPTY, later.mac()).verify(SECRET, INCARNATION, GENERATION));
    }

    @Test
    void theLargestLastKeyFitsTheTokenLimit() throws Exception {
        var largest = ByteString.copyFrom(new byte[PointCommand.MAX_STORED_KEY_BYTES]);
        var encoded = ScanToken.issue(SECRET, INCARNATION, GENERATION, SCAN, largest);
        assertEquals(ScanToken.MAX_BYTES, encoded.size());
        assertTrue(ScanToken.decode(encoded).verify(SECRET, INCARNATION, GENERATION));
        assertThrows(IllegalArgumentException.class, () -> ScanToken.issue(SECRET, INCARNATION, GENERATION, SCAN,
                ByteString.copyFrom(new byte[PointCommand.MAX_STORED_KEY_BYTES + 1])));
        assertThrows(IllegalArgumentException.class,
                () -> ScanToken.issue(new byte[16], INCARNATION, GENERATION, SCAN, largest), "a short key");
    }

    private static ScanToken.Rejection rejection(byte[] bytes) {
        return assertThrows(ScanToken.Invalid.class, () -> ScanToken.decode(ByteString.copyFrom(bytes))).rejection();
    }

    private static ByteString hex(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }
}
