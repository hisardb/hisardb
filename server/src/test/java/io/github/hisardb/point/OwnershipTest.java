package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OwnershipTest {
    private static final ByteString INCARNATION = ByteString.copyFromUtf8("incarnation12345");
    private static final UUID GROUP = new UUID(0, 2);
    private static final KeyspaceMap MAP = map(1, "b", "m");
    private static final Ownership RANGE = Ownership.of(MAP, GROUP);
    private static final RaftGroup RAFT_GROUP = RaftGroup.valueOf(RaftGroupId.valueOf(GROUP),
            List.of(RaftPeer.newBuilder().setId("a").setAddress("127.0.0.1:1").build()));

    @Test
    void everyCommandCarriesTheMapAndTheRange() {
        for (PointCommand command : commands("k")) {
            var encoded = PointCommandCodec.encode(command, RANGE);
            assertEquals(command, PointCommandCodec.decode(encoded, RANGE));
            assertEquals(RANGE.stamp(), encoded.substring(6, 6 + Ownership.STAMP_BYTES));

            refused(encoded, null, "without a keyspace map");
            refused(PointCommandCodec.encode(command), RANGE, "with a keyspace map");
            refused(encoded, Ownership.of(map(2, "b", "m"), GROUP), "another keyspace map");
            refused(encoded, Ownership.of(map(1, "b", "n"), GROUP), "another keyspace map");
            refused(encoded, Ownership.of(MAP, new UUID(0, 1)), "another keyspace map or range");
        }
    }

    @Test
    void aKeyOutsideTheRangeIsRefusedAlsoInACommandOfTheGroup() {
        for (String outside : List.of("a", "m", "z")) {
            for (PointCommand command : commands(outside).subList(0, 3)) {
                assertFalse(RANGE.holds(command));
                refused(PointCommandCodec.encode(command, RANGE), RANGE, "outside the group's range");
            }
        }
        for (String inside : List.of("b", "b\0", "lzzz")) {
            commands(inside).forEach(command -> assertTrue(RANGE.holds(command)));
        }
    }

    @Test
    void aScanStaysInTheRange() {
        assertTrue(RANGE.holds(scan("b", "m")));
        assertTrue(RANGE.holds(scan("c", "d")));
        assertTrue(RANGE.holds(scan("z", "z")), "an empty interval has no key");
        assertFalse(RANGE.holds(scan("a", "c")));
        assertFalse(RANGE.holds(scan("c", "m\0")));
        assertFalse(RANGE.holds(scan(null, "c")));
        assertFalse(RANGE.holds(scan("c", null)));
        assertTrue(Ownership.of(MAP, new UUID(0, 1)).holds(scan(null, "b")));
        assertTrue(Ownership.of(MAP, new UUID(0, 3)).holds(scan("m", null)));
        assertTrue(Ownership.of(map(1), new UUID(0, 1)).holds(scan(null, null)));
    }

    /** What the last build before the map wrote. Another format could not restart the voters of M1. */
    @Test
    void aGroupWithoutAMapKeepsItsFormats(@TempDir Path directory) throws Exception {
        var expected = List.of("485344420201000000016b",
                "485344420202000000016b696e6361726e6174696f6e313233343500000000000a7000800000000000000100000000000000010000"
                        + "000176",
                "485344420203000000016b696e6361726e6174696f6e313233343500000000000a700080000000000000010000000000000001",
                "485344420204696e6361726e6174696f6e3132333435",
                "485344420200696e6361726e6174696f6e3132333435000000000000000103");
        assertEquals(expected, commands("k").stream().map(command -> hex(PointCommandCodec.encode(command))).toList());

        assertEquals("e094f624a671269c6ce282428ace909a4baa80f4f53c7b8eec5cfd380c87acd9",
                hex(LocalCheckpoints.identity(RAFT_GROUP, INCARNATION).voterDigest()));
        VoterGenesis.create(directory.resolve("voter"), RaftPeerId.valueOf("a"), RAFT_GROUP, INCARNATION).close();
        assertEquals("4853474e00000001696e6361726e6174696f6e313233343500000000000000000000000000000002000000016100000001"
                + "000000120a0161120b3132372e302e302e313a313802", HexFormat.of().formatHex(
                        Files.readAllBytes(directory.resolve("voter").resolve(VoterGenesis.MANIFEST))));
    }

    @Test
    void theCheckpointIdentityDependsOnTheRange() {
        var group = RAFT_GROUP;
        var plain = LocalCheckpoints.identity(group, INCARNATION);
        var mapped = LocalCheckpoints.identity(group, INCARNATION, RANGE);
        assertNotEquals(plain, mapped);
        assertEquals(mapped, LocalCheckpoints.identity(group, INCARNATION, Ownership.of(map(1, "b", "m"), GROUP)));
        assertNotEquals(mapped, LocalCheckpoints.identity(group, INCARNATION, Ownership.of(map(2, "b", "m"), GROUP)));
        assertNotEquals(mapped, LocalCheckpoints.identity(group, INCARNATION, Ownership.of(map(1, "b", "n"), GROUP)));
    }

    /** ADR 0016 decision 3: the first range has no lower end and the last one no upper end, but a group has one number. */
    @Test
    void inAMapForCollectionsAGroupHoldsOnlyKeysWithItsNumber() {
        var groups = java.util.stream.IntStream.range(0, 3).mapToObj(i -> new KeyspaceMap.Group(new UUID(0, i + 1),
                List.of("a", "b", "c"), "a")).toList();
        var map = KeyspaceMap.ofGroups(INCARNATION, 1, groups);
        var keys = List.of("00000000000161", "00010000000161", "00020000000161", "00030000000161", "ffff0000000161");
        for (int group = 0; group < 3; group++) {
            var own = Ownership.of(map, new UUID(0, group + 1));
            assertEquals(group, own.group());
            for (int i = 0; i < keys.size(); i++) {
                var key = ByteString.copyFrom(HexFormat.of().parseHex(keys.get(i)));
                assertEquals(i == group, own.holds(key), keys.get(i) + " in group " + group);
            }
            var bare = ByteString.copyFrom(new byte[] {0, (byte) group, 0, 0, 0, 1});
            assertFalse(own.holds(bare), "a stored key goes on after the collection");
        }
    }

    @Test
    void onlyAMapForCollectionsHasDefinitionsInItsLog() {
        var map = KeyspaceMap.ofGroups(INCARNATION, 1, List.of(new KeyspaceMap.Group(new UUID(0, 1),
                List.of("a", "b", "c"), "a")));
        var numbered = Ownership.of(map, new UUID(0, 1));
        var define = new PointCommand.Define(io.github.hisardb.placement.CollectionDefinition.hashed(1, INCARNATION, "c", 1));
        var encoded = PointCommandCodec.encode(define, numbered);
        assertEquals(define, PointCommandCodec.decode(encoded, numbered));
        assertThrows(IllegalArgumentException.class, () -> PointCommandCodec.encode(define, RANGE));
        assertThrows(IllegalArgumentException.class, () -> PointCommandCodec.encode(define));
        refused(encoded, null, "");
        for (int length = 0; length < encoded.size(); length++) {
            var cut = encoded.substring(0, length);
            assertThrows(IllegalArgumentException.class, () -> PointCommandCodec.decode(cut, numbered));
        }

        // The digest of the deletions follows the head and the operation.
        byte[] deleted = encoded.toByteArray();
        deleted[6 + Ownership.STAMP_BYTES + 5] ^= 1;
        refused(ByteString.copyFrom(deleted), numbered, "knows deletions");
    }

    private static void refused(ByteString encoded, Ownership ownership, String reason) {
        var refusal = assertThrows(IllegalArgumentException.class, () -> PointCommandCodec.decode(encoded, ownership));
        assertTrue(refusal.getMessage().contains(reason), refusal.getMessage());
    }

    private static List<PointCommand> commands(String name) {
        var key = ByteString.copyFromUtf8(name);
        return List.of(new PointCommand.Get(key),
                new PointCommand.Put(key, ByteString.copyFromUtf8("v"), INCARNATION, PointFaultCluster.uuidV7(10, 1), 1),
                new PointCommand.Delete(key, INCARNATION, PointFaultCluster.uuidV7(10, 1), 1),
                new PointCommand.ScanMarker(INCARNATION), new PointCommand.Bootstrap(INCARNATION, 1));
    }

    private static String hex(ByteString bytes) {
        return HexFormat.of().formatHex(bytes.toByteArray());
    }

    private static ScanQuery scan(String lower, String upper) {
        return new ScanQuery(lower == null ? null : ByteString.copyFromUtf8(lower),
                upper == null ? null : ByteString.copyFromUtf8(upper), 1);
    }

    private static KeyspaceMap map(long epoch, String... bounds) {
        var ranges = new java.util.ArrayList<KeyspaceMap.Range>();
        for (int i = 0; i <= bounds.length; i++) {
            ranges.add(new KeyspaceMap.Range(i == 0 ? ByteString.EMPTY : ByteString.copyFromUtf8(bounds[i - 1]),
                    i == bounds.length ? null : ByteString.copyFromUtf8(bounds[i]), new UUID(0, i + 1),
                    List.of("a", "b", "c"), "a"));
        }
        return new KeyspaceMap(INCARNATION, epoch, ranges);
    }

    /** M2-01: what a voter looks at before it stores an entry. */
    @Test
    void theHeadTellsTheMapTheGroupAndTheFormat() {
        var id = new java.util.UUID(1, 1);
        var digest = ByteString.copyFrom(new byte[KeyspaceMap.DIGEST_BYTES]);
        var own = new Ownership(1, digest, id, ByteString.EMPTY, null);
        var others = new Ownership[] {null, new Ownership(2, digest, id, ByteString.EMPTY, null),
                new Ownership(1, digest, new java.util.UUID(1, 2), ByteString.EMPTY, null)};
        var command = new PointCommand.Get(ByteString.copyFromUtf8("k"));
        var mine = PointCommandCodec.encode(command, own);
        assertTrue(PointCommandCodec.isFor(mine, own));
        for (var other : others) {
            assertFalse(PointCommandCodec.isFor(mine, other));
            assertFalse(PointCommandCodec.isFor(PointCommandCodec.encode(command, other), own));
        }
        var unmapped = PointCommandCodec.encode(command);
        assertTrue(PointCommandCodec.isFor(unmapped, null));
        for (int length = 0; length < 6; length++) {
            assertFalse(PointCommandCodec.isFor(unmapped.substring(0, length), null));
            assertFalse(PointCommandCodec.isFor(mine.substring(0, length), own));
        }
        assertFalse(PointCommandCodec.isFor(mine.substring(0, 6 + Ownership.STAMP_BYTES - 1), own));
    }
}
