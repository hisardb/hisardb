package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What an operator's command and the node hear of each other (M3-09). */
@Timeout(60)
class ControlSocketTest {
    /** The path of a socket has to be short. */
    private Path directory;

    @BeforeEach
    void create() throws Exception {
        directory = Files.createTempDirectory(Path.of("/tmp"), "hisardb-");
    }

    @AfterEach
    void delete() throws Exception {
        Files.deleteIfExists(directory.resolve(ControlSocket.FILE));
        Files.delete(directory);
    }

    private SocketChannel send(String command) throws Exception {
        var caller = SocketChannel.open(StandardProtocolFamily.UNIX);
        caller.connect(UnixDomainSocketAddress.of(directory.resolve(ControlSocket.FILE)));
        caller.write(ByteBuffer.wrap((command + "\n").getBytes(StandardCharsets.UTF_8)));
        return caller;
    }

    @Test
    void allLinesArriveInOrderAndThenTheExitCode() throws Exception {
        try (var socket = ControlSocket.open(directory, (command, say, gone) -> {
            IntStream.range(0, 5_000).forEach(line -> say.accept(command + " " + line + "\nand more"));
            return 7;
        })) {
            var heard = new ArrayList<String>();
            assertEquals(7, ControlSocket.call(directory, "count", heard::add));
            assertEquals(10_000, heard.size());
            assertEquals("count 4999", heard.get(9_998));
        }
    }

    @Test
    void aCommandHearsThatItsCallerIsGone() throws Exception {
        var heard = new CountDownLatch(1);
        try (var socket = ControlSocket.open(directory, (command, say, gone) -> {
            Thread.sleep(300);
            assertEquals(false, gone.getAsBoolean(), "it is still there");
            say.accept("ready");
            while (!gone.getAsBoolean()) {
                Thread.sleep(10);
            }
            heard.countDown();
            return 0;
        })) {
            try (var caller = send("wait")) {
                assertTrue(caller.read(ByteBuffer.allocate(16)) > 0);
            }
            assertTrue(heard.await(20, TimeUnit.SECONDS));
        }
    }

    /** For example one that was suspended. A replacement would keep all others on the node waiting. */
    @Test
    void aCallerThatDoesNotReadHoldsUpNoCommand() throws Exception {
        var ended = new CountDownLatch(1);
        try (var socket = ControlSocket.open(directory, (command, say, gone) -> {
            IntStream.range(0, 100_000).forEach(line -> say.accept("a line that nobody reads " + line));
            ended.countDown();
            return 0;
        }); var caller = send("talk")) {
            assertTrue(ended.await(20, TimeUnit.SECONDS));
        }
    }

    /** The exit code takes no place away from a line that waits already. */
    @Test
    void asManyLinesAsMayWaitArriveBeforeTheExitCode() throws Exception {
        var taken = new CountDownLatch(1);
        var said = new CountDownLatch(1);
        // More than a socket takes, so the node waits in the middle of this line and all others wait behind it.
        String large = "x".repeat(20_000_000);
        try (var socket = ControlSocket.open(directory, (command, say, gone) -> {
            say.accept(large);
            assertTrue(taken.await(20, TimeUnit.SECONDS));
            IntStream.range(0, ControlSocket.MAX_WAITING_LINES).forEach(line -> say.accept("line " + line));
            said.countDown();
            return 7;
        }); var caller = send("talk")) {
            assertTrue(caller.read(ByteBuffer.allocate(3)) > 0);
            taken.countDown();
            assertTrue(said.await(20, TimeUnit.SECONDS));
            Thread.sleep(300);
            var heard = new java.io.BufferedReader(new java.io.InputStreamReader(
                    java.nio.channels.Channels.newInputStream(caller), StandardCharsets.UTF_8)).lines().toList();
            assertEquals(ControlSocket.MAX_WAITING_LINES + 2, heard.size());
            for (int line = 0; line < ControlSocket.MAX_WAITING_LINES; line++) {
                assertEquals("> line " + line, heard.get(line + 1));
            }
            assertEquals("exit 7", heard.getLast());
        }
    }

    @Test
    void anErrorIsAnAnswerToo() throws Exception {
        try (var socket = ControlSocket.open(directory, (command, say, gone) -> {
            throw new NoClassDefFoundError("missing");
        })) {
            var heard = new ArrayList<String>();
            assertEquals(1, ControlSocket.call(directory, "fail", heard::add));
            assertEquals(java.util.List.of("missing"), heard);
        }
    }
}
