package io.github.hisardb.point;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * The way of an operator's commands to a node that runs (ADR 0015 decision 8): a Unix domain socket in the data directory,
 * which only the owner of the node can use. No command has a network port.
 *
 * <p>The caller sends one line, and the node answers with lines of text and a last one with the exit code. Both are of the
 * same build, so the form has no version. A command learns when its caller goes away, and decides itself whether it ends.
 */
public final class ControlSocket implements AutoCloseable {
    /** The name in the data directory. The path of a socket may have only about 100 bytes. */
    public static final String FILE = "control.sock";
    /** Not longer than {@link #FILE}, because the socket gets that name first. */
    private static final String FRESH = "control.new";
    private static final String SAYS = "> ";
    private static final String ENDS = "exit ";
    private static final int MAX_COMMAND = 1024;
    /** What a caller has not read yet. A command that says more is not heard until there is room again. */
    static final int MAX_WAITING_LINES = 10_000;
    private static final System.Logger LOG = System.getLogger(ControlSocket.class.getName());

    /** Runs a command. It tells {@code say} what happens and returns the exit code. {@code gone}: nobody listens any more. */
    @FunctionalInterface
    interface Commands {
        int run(String command, Consumer<String> say, BooleanSupplier gone) throws Exception;
    }

    private final ServerSocketChannel server;
    private final Commands commands;

    private ControlSocket(ServerSocketChannel server, Commands commands) {
        this.server = server;
        this.commands = commands;
    }

    /** The directory must be locked: a socket that is there is one of a process that has ended. */
    static ControlSocket open(Path directory, Commands commands) throws IOException {
        Path fresh = directory.resolve(FRESH);
        Files.deleteIfExists(fresh);
        var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
        try {
            server.bind(UnixDomainSocketAddress.of(fresh));
            // Before anybody can know the name.
            Files.setPosixFilePermissions(fresh, PosixFilePermissions.fromString("rw-------"));
            Files.move(fresh, directory.resolve(FILE), StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException | RuntimeException failed) {
            server.close();
            throw failed;
        }
        var socket = new ControlSocket(server, commands);
        Thread.ofPlatform().daemon().name("hisardb-control").start(socket::accept);
        return socket;
    }

    private void accept() {
        while (server.isOpen()) {
            try {
                var caller = server.accept();
                Thread.ofVirtual().name("hisardb-command").start(() -> serve(caller));
            } catch (IOException failed) {
                if (server.isOpen()) {
                    LOG.log(System.Logger.Level.WARNING, "A command could not be accepted", failed);
                    java.util.concurrent.locks.LockSupport.parkNanos(100_000_000);
                }
            }
        }
    }

    private void serve(SocketChannel caller) {
        try (caller; var out = new BufferedWriter(new OutputStreamWriter(Channels.newOutputStream(caller),
                StandardCharsets.UTF_8))) {
            var in = new InputStreamReader(Channels.newInputStream(caller), StandardCharsets.UTF_8);
            var command = new StringBuilder();
            for (int c = in.read(); c != '\n'; c = in.read()) {
                if (c < 0 || command.length() == MAX_COMMAND) {
                    return;
                }
                command.append((char) c);
            }
            var gone = new AtomicBoolean();
            // The caller sends nothing more, so the next that comes is its end.
            Thread.ofVirtual().name("hisardb-command-caller").start(() -> {
                try {
                    in.read();
                } catch (IOException ended) {
                    // The caller or the command has ended.
                }
                gone.set(true);
            });
            // A caller that lives but does not read must not hold up the command, which may keep others waiting.
            // The limit holds for what the command says. How it ends has to arrive, and must not take the place of a line.
            var lines = new LinkedBlockingQueue<String>();
            var writer = Thread.ofVirtual().name("hisardb-command-answers").start(() -> write(lines, out));
            int status;
            try {
                status = commands.run(command.toString(), text -> text.lines().forEach(line -> {
                    if (lines.size() < MAX_WAITING_LINES) {
                        lines.add(SAYS + line);
                    }
                }), gone::get);
            } catch (Throwable failed) {
                LOG.log(System.Logger.Level.WARNING, "The command '" + command + "' failed", failed);
                lines.add(SAYS + String.valueOf(failed.getMessage()).replace('\n', ' '));
                status = 1;
            }
            lines.add(ENDS + status);
            writer.join();
        } catch (InterruptedException impossible) {
            Thread.currentThread().interrupt();
        } catch (IOException gone) {
            // The caller went away.
            LOG.log(System.Logger.Level.DEBUG, "The caller of a command is gone", gone);
        }
    }

    /** Writes the lines until the one with the exit code. */
    private static void write(BlockingQueue<String> lines, BufferedWriter out) {
        try {
            String line;
            do {
                line = lines.take();
                out.write(line + "\n");
                if (lines.isEmpty()) {
                    out.flush();
                }
            } while (!line.startsWith(ENDS));
            out.flush();
        } catch (IOException | InterruptedException gone) {
            // Whether the command goes on without a listener is its own decision.
            LOG.log(System.Logger.Level.DEBUG, "The caller of a command is gone", gone);
        }
    }

    /** No node runs with this data directory. */
    public static final class NoNode extends IOException {
        NoNode(Path file, IOException cause) {
            super("No node answers at " + file + ". Is it running?", cause);
        }
    }

    /** Sends a command to the node with this data directory and returns its exit code. */
    public static int call(Path directory, String command, Consumer<String> says) throws IOException {
        Path file = directory.resolve(FILE);
        if (command.contains("\n") || command.length() > MAX_COMMAND) {
            throw new IllegalArgumentException("A command is one line");
        }
        try (var channel = SocketChannel.open(StandardProtocolFamily.UNIX)) {
            try {
                channel.connect(UnixDomainSocketAddress.of(file));
            } catch (java.net.SocketException missing) {
                throw new NoNode(file, missing);
            }
            var out = Channels.newOutputStream(channel);
            out.write((command + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            var in = new BufferedReader(new InputStreamReader(Channels.newInputStream(channel), StandardCharsets.UTF_8));
            for (String line = in.readLine(); line != null; line = in.readLine()) {
                if (line.startsWith(SAYS)) {
                    says.accept(line.substring(SAYS.length()));
                } else if (line.startsWith(ENDS)) {
                    return Integer.parseInt(line.substring(ENDS.length()));
                }
            }
        }
        throw new IOException("The node ended before the command did");
    }

    /** Commands that run go on. */
    @Override
    public void close() throws IOException {
        server.close();
    }
}
