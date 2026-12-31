package io.github.hisardb.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.placement.KeyspaceMapFile;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MapCommandTest {
    @TempDir
    Path directory;

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    private int run(String... arguments) {
        out.reset();
        err.reset();
        return HisarDb.run(arguments, new PrintStream(out, true), new PrintStream(err, true));
    }

    @Test
    void theMapIsWrittenWithItsDigest() throws IOException {
        var file = directory.resolve("map.yaml");
        assertEquals(HisarDb.DONE, run("map", "create", "--nodes", "a,b,c", "--groups", "12", "--output", file.toString()),
                err::toString);
        var map = KeyspaceMapFile.readUnchecked(file);
        String digest = HexFormat.of().formatHex(map.digest().toByteArray());
        assertEquals(digest + "\n", out.toString());
        assertTrue(err.toString().contains(digest), err::toString);
        assertFalse(err.toString().contains("Warning"), err::toString);
        assertTrue(map.numbered());
        assertEquals(1, map.epoch());
        assertEquals(12, map.ranges().size());
        assertEquals(12, map.votersOn("b"));
        assertEquals(4, map.ranges().stream().filter(range -> range.preferredLeader().equals("c")).count());

        assertEquals(HisarDb.DONE, run("map", "digest", file.toString()));
        assertEquals(digest + "\n", out.toString());

        // It may be the map of a cluster.
        String before = Files.readString(file);
        assertEquals(HisarDb.FAILED, run("map", "create", "--output", file.toString(), "--groups", "3", "--nodes", "a,b,c"));
        assertTrue(err.toString().contains("stays as it is"), err::toString);
        assertEquals("", out.toString());
        assertEquals(before, Files.readString(file));
    }

    /** Two clusters must never have the same incarnation or groups. */
    @Test
    void withoutAFileTheMapGoesToTheOutputAndEachIsAnother() throws IOException {
        var incarnations = new TreeSet<String>();
        var groups = new TreeSet<String>();
        for (int i = 0; i < 20; i++) {
            assertEquals(HisarDb.DONE, run("map", "create", "--nodes", "a,b,c,d", "--groups", "5"));
            var map = KeyspaceMapFile.readUnchecked(Files.write(directory.resolve("map-" + i), out.toByteArray()));
            assertTrue(err.toString().contains(HexFormat.of().formatHex(map.digest().toByteArray())), err::toString);
            incarnations.add(HexFormat.of().formatHex(map.incarnation().toByteArray()));
            map.ranges().forEach(range -> groups.add(range.groupId().toString()));
        }
        assertEquals(20, incarnations.size());
        assertEquals(100, groups.size());
    }

    /** The command may be killed while it writes, and a shell may write only a part of its output. */
    @Test
    void aMapThatWasCutOffIsNoMap() throws IOException {
        assertEquals(HisarDb.DONE, run("map", "create", "--nodes", "a,b,c", "--groups", "4"));
        String whole = out.toString();
        var file = directory.resolve("cut.yaml");
        // Without the last line feed it is still whole.
        for (int length = 0; length < whole.length() - 1; length++) {
            Files.writeString(file, whole.substring(0, length));
            assertEquals(HisarDb.CONFIGURATION, run("map", "digest", file.toString()), "cut after " + length);
        }
        Files.writeString(file, whole);
        assertEquals(HisarDb.DONE, run("map", "digest", file.toString()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"map", "map create", "map make --nodes a,b,c --groups 3", "map create --nodes a,b,c",
            "map create --groups 3", "map create --nodes a,b,c --groups", "map create --nodes a,b,c --groups 0",
            "map create --nodes a,b,c --groups -3", "map create --nodes a,b,c --groups 3x",
            "map create --nodes a,b,c --groups 3 --groups 4", "map create --nodes a,b,c --groups 3 --epoch 2",
            "map create --nodes a,b,c --groups 99999999999", "map digest", "map digest a b"})
    void aWrongCommandLineShowsTheRightOne(String line) {
        assertEquals(HisarDb.USAGE, run(line.split(" ")));
        assertTrue(err.toString().contains("hisardb map create --nodes"), err::toString);
        assertEquals("", out.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"a,b 3", "a,b,a 3", "a,b,c, 3", ",a,b,c 3", "a,b,ü 3", "a,b,c 49"})
    void aMapThatNoNodeWouldTakeIsNotWritten(String request) throws IOException {
        var file = directory.resolve("map.yaml");
        var parts = request.split(" ");
        assertEquals(HisarDb.USAGE,
                run("map", "create", "--nodes", parts[0], "--groups", parts[1], "--output", file.toString()));
        assertFalse(err.toString().isBlank());
        assertFalse(err.toString().contains("Usage"), err::toString);
        assertEquals("", out.toString());
        assertFalse(Files.exists(file));
    }

    @Test
    void anIdThatFitsIntoNoCertificateIsNamed() {
        assertEquals(HisarDb.DONE, run("map", "create", "--nodes", "node-a,Node_B,17", "--groups", "1"));
        assertTrue(err.toString().contains("Warning: certificates cannot name Node_B, 17,"), err::toString);
    }

    @Test
    void aFileThatIsNoMapForNodesHasNoDigest() throws IOException {
        assertEquals(HisarDb.FAILED, run("map", "digest", directory.resolve("absent").toString()));
        var file = Files.writeString(directory.resolve("other.yaml"), "version: 3\n");
        assertEquals(HisarDb.CONFIGURATION, run("map", "digest", file.toString()));
        Files.writeString(file, """
                version: 1
                incarnation: "00112233445566778899aabbccddeeff"
                epoch: 1
                ranges:
                  - group: "6f1c0f1e-6f0e-4a53-9d5e-0d6f1f3f0a01"
                    voters: ["a", "b", "c"]
                    preferredLeader: "a"
                """);
        assertEquals(HisarDb.CONFIGURATION, run("map", "digest", file.toString()));
        assertEquals("", out.toString());
    }

    @Test
    void anOutputThatNobodyReadsIsAFailure() {
        var closed = new PrintStream(new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw new IOException("closed");
            }
        });
        assertEquals(HisarDb.FAILED, HisarDb.run(new String[] {"map", "create", "--nodes", "a,b,c", "--groups", "3"}, closed,
                new PrintStream(err, true)));
        assertTrue(err.toString().contains("could not be written"), err::toString);

        // The file is good then, and the operator has to know it.
        var file = directory.resolve("map.yaml");
        assertEquals(HisarDb.FAILED, HisarDb.run(new String[] {"map", "create", "--nodes", "a,b,c", "--groups", "3", "--output",
                file.toString()}, closed, new PrintStream(err, true)));
        assertTrue(err.toString().contains(file + " is complete"), err::toString);
        assertEquals(HisarDb.DONE, run("map", "digest", file.toString()));
    }

    @Test
    void aFileThatCannotBeMadeIsNamed() {
        String[] command = {"map", "create", "--nodes", "a,b,c", "--groups", "3", "--output", ""};
        assertEquals(HisarDb.USAGE, run(command));
        command[7] = directory.resolve("absent/map.yaml").toString();
        assertEquals(HisarDb.FAILED, run(command));
        assertTrue(err.toString().contains(command[7] + " does not exist, or its directory"), err::toString);
    }

    /** The process may write a block of 512 or 1,024 bytes to a file, and then a write fails as on a full volume. */
    @Test
    void aMapThatWasNotWrittenWholeDoesNotStay() throws Exception {
        var file = directory.resolve("map.yaml");
        var console = directory.resolve("console");
        var process = new ProcessBuilder(List.of("/bin/sh", "-c", "ulimit -f 1 && exec \"$@\"", "sh",
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-XX:-UsePerfData", "-Xshare:auto", "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")), HisarDb.class.getName(),
                "map", "create", "--nodes", "a,b,c", "--groups", "48", "--output", file.toString()))
                .redirectErrorStream(true).redirectOutput(console.toFile()).start();
        assertTrue(process.waitFor(60, TimeUnit.SECONDS));
        String said = Files.readString(console);
        assertEquals(HisarDb.FAILED, process.exitValue(), said);
        assertTrue(said.contains("IOException"), said);
        assertFalse(Files.exists(file), said);
    }
}
