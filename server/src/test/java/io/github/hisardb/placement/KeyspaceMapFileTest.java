package io.github.hisardb.placement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class KeyspaceMapFileTest {
    private static final String MAP = """
            version: 1
            incarnation: "00112233445566778899aabbccddeeff"
            epoch: 7
            ranges:
              - to: "utf8:m"
                group: "00000000-0000-0000-0000-000000000001"
                voters: ["a", "b", "c"]
                preferredLeader: "a"
              - from: "utf8:m"
                group: "00000000-0000-0000-0000-000000000002"
                voters: ["a", "b", "c"]
                preferredLeader: "b"
            """;

    @TempDir
    Path directory;

    @Test
    void readsTheMapOnlyWithItsDigest() throws Exception {
        Path file = Files.writeString(directory.resolve("map.yaml"), MAP);
        var map = KeyspaceMapFile.readUnchecked(file);
        assertEquals(7, map.epoch());
        assertEquals(2, map.ranges().size());
        assertEquals(new UUID(0, 1), map.owner(ByteString.copyFromUtf8("lzz")).groupId());
        assertEquals(new UUID(0, 2), map.owner(ByteString.copyFromUtf8("m")).groupId());
        assertEquals("b", map.ranges().getLast().preferredLeader());
        assertEquals(map, KeyspaceMapFile.read(file, map.digest()));

        // Another map with the same epoch: the digest tells them apart.
        Files.writeString(file, MAP.replace("utf8:m", "utf8:n"));
        var refusal = assertThrows(KeyspaceMapFile.InvalidMapException.class,
                () -> KeyspaceMapFile.read(file, map.digest()));
        assertTrue(refusal.getMessage().contains("has the digest"), refusal.getMessage());
    }

    @Test
    void theWritingOfTheFileIsNotPartOfTheDigest() throws Exception {
        String other = """
                # The same map in other words.
                {"epoch": 7, "version": 1, "ranges": [
                  {"group": "00000000-0000-0000-0000-000000000001", "to": "hex:6D", "preferredLeader": "a",
                   "voters": ["c", "b", "a"]},
                  {"from": "hex:6d", "group": "00000000-0000-0000-0000-000000000002", "preferredLeader": "b",
                   "voters": ["b", "a", "c"]}],
                 "incarnation": "00112233445566778899AABBCCDDEEFF"}
                """;
        assertEquals(parse(MAP), parse(other));
    }

    private static final String GROUPS = """
            version: 2
            incarnation: "00112233445566778899aabbccddeeff"
            epoch: 7
            groups:
              - group: "00000000-0000-0000-0000-000000000001"
                voters: ["a", "b", "c"]
                preferredLeader: "a"
              - group: "00000000-0000-0000-0000-000000000002"
                voters: ["a", "b", "c"]
                preferredLeader: "b"
            """;

    /** ADR 0016 decision 2. */
    @Test
    void aMapForCollectionsHasGroupsWithoutBounds() throws Exception {
        var map = parse(GROUPS);
        assertTrue(map.numbered());
        assertEquals(0, map.number(new UUID(0, 1)));
        assertEquals(1, map.number(new UUID(0, 2)));
        assertEquals(ByteString.copyFrom(new byte[] {0, 1}), map.ranges().getLast().lower());
        assertEquals("b", map.ranges().getLast().preferredLeader());

        var other = parse(GROUPS.replace("000000000001", "x").replace("000000000002", "000000000001")
                .replace("00000000-0000-0000-0000-x", "00000000-0000-0000-0000-000000000002"));
        assertTrue(!map.digest().equals(other.digest()), "the order of the groups is part of the map");
        for (var wrong : new String[] {GROUPS.replace("groups:", "ranges:"), GROUPS.replace("version: 2", "version: 1"),
                GROUPS.replace("  - group", "  - to: \"utf8:m\"\n    group"), GROUPS + "ranges: []\n",
                GROUPS.substring(0, GROUPS.indexOf("groups:")) + "groups: []\n"}) {
            assertThrows(KeyspaceMapFile.InvalidMapException.class, () -> parse(wrong), wrong);
        }
    }

    static Stream<Arguments> changes() {
        return Stream.of(
                arguments("version: 1", "version: 3", "Unsupported version"),
                arguments("version: 1", "version: 2", "version 2 has 'groups'"),
                arguments("ranges:", "groups:", "Version 1 of the keyspace map has 'ranges'"),
                arguments("version: 1", "version: 1.0", "needs an integer"),
                arguments("epoch: 7", "epoch: 0", "starts at 1"),
                arguments("epoch: 7", "epoch: 99999999999999999999", "needs an integer"),
                arguments("epoch: 7", "epoch: 7\nepoch: 7", "duplicate key"),
                arguments("epoch: 7", "epoch: 7\nowner: x", "unknown entry"),
                arguments("epoch: 7", "epoch: !!java.net.URL [\"http://x\"]", ""),
                arguments("epoch: 7", "", "needs an integer"),
                arguments("- to: \"utf8:m\"", "- from: \"utf8:a\"\n    to: \"utf8:m\"", "must start at the first key"),
                arguments("- to: \"utf8:m\"", "- to: \"utf8:l\"", "does not start where"),
                arguments("- to: \"utf8:m\"", "- to: \"utf8:n\"", "does not start where"),
                arguments("- to: \"utf8:m\"", "- to: \"m\"", "starts neither with"),
                arguments("- to: \"utf8:m\"", "- to: \"hex:6\"", ""),
                arguments("- to: \"utf8:m\"", "- to: \"hex:\"", "is empty"),
                arguments("- to: \"utf8:m\"", "- to: 5", "needs a text"),
                arguments("- to: \"utf8:m\"", "- to: null", "needs a text"),
                arguments("00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-000000000001", "more than one range"),
                arguments("00000000-0000-0000-0000-000000000002", "0-0-0-0-2", "malformed group ID"),
                arguments("preferredLeader: \"b\"", "preferredLeader: \"d\"", "is not one of its voters"),
                arguments("incarnation: \"00112233445566778899aabbccddeeff\"", "incarnation: \"0011\"", "needs 16 bytes"));
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("changes")
    void refusesAFileThatIsNotAMap(String text, String replacement, String reason) {
        String changed = MAP.replace(text, replacement);
        assertTrue(!changed.equals(MAP), "the case changes the file");
        var refusal = assertThrows(KeyspaceMapFile.InvalidMapException.class, () -> parse(changed));
        assertTrue(refusal.getMessage().contains(reason), refusal.getMessage());
    }

    @Test
    void refusesWhatIsNoYamlMappingOfItsOwn() {
        for (String yaml : new String[] {"", "[]", "text", "a: [", MAP + "---\n" + MAP,
                "version: 1\nranges: &r [*r]\nepoch: 1\nincarnation: \"00112233445566778899aabbccddeeff\"\n"}) {
            assertThrows(KeyspaceMapFile.InvalidMapException.class, () -> parse(yaml), yaml);
        }
        byte[] malformed = MAP.replace("utf8:m", "utf8:?").getBytes(StandardCharsets.ISO_8859_1);
        malformed[new String(malformed, StandardCharsets.ISO_8859_1).indexOf('?')] = (byte) 0xff;
        assertThrows(KeyspaceMapFile.InvalidMapException.class, () -> KeyspaceMapFile.parse(malformed));
    }

    private static KeyspaceMap parse(String yaml) throws KeyspaceMapFile.InvalidMapException {
        return KeyspaceMapFile.parse(yaml.getBytes(StandardCharsets.UTF_8));
    }
}
