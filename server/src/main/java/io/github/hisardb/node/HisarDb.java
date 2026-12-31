package io.github.hisardb.node;

import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.point.ControlSocket;
import io.github.hisardb.point.NodeRuntime;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import sun.misc.Signal;

/** The command line of HisarDB. */
public final class HisarDb {
    static final int DONE = 0;
    /** The node could not start or stop, for a reason that is not in its configuration. */
    static final int FAILED = 1;
    /** As {@code EX_USAGE} of sysexits. */
    static final int USAGE = 64;
    /** The configuration, a certificate or the map is not usable (ADR 0015 decision 7). Nothing was written. */
    static final int CONFIGURATION = 78;

    /** Besides {@code run} and {@link MapCommand}, with what follows the configuration file. All but {@code check} are for a node that runs. */
    private static final java.util.Map<String, String> COMMANDS = java.util.Map.of("check", "", NodeRuntime.FOUND, "",
            NodeRuntime.STATUS, "", NodeRuntime.REPLACE, " <range ID> <group ID> <node to replace>",
            NodeRuntime.DELETE, " <range ID>");

    private HisarDb() {}

    public static void main(String[] arguments) throws InterruptedException {
        if (arguments.length != 2 || !arguments[0].equals("run")) {
            System.exit(run(arguments, System.out, System.err));
        }
        var config = read(arguments[1], System.err);
        if (config == null) {
            System.exit(CONFIGURATION);
        }
        serve(config);
    }

    static int run(String[] arguments, PrintStream out, PrintStream err) {
        if (MapCommand.isCommand(List.of(arguments))) {
            return MapCommand.run(List.of(arguments), out, err);
        }
        if (!isCommand(arguments)) {
            err.println("Usage: hisardb run <configuration file>");
            for (String name : List.of("check", NodeRuntime.FOUND, NodeRuntime.STATUS, NodeRuntime.REPLACE,
                    NodeRuntime.DELETE)) {
                err.println("       hisardb " + name + " <configuration file>" + COMMANDS.get(name));
            }
            MapCommand.USAGE.forEach(line -> err.println("       hisardb " + line));
            err.println("The IDs of ranges and groups are in the output of status. A voter is replaced by one on the node that"
                    + " gets the command");
            return USAGE;
        }
        if (!arguments[0].equals("check")) {
            final Path data;
            try {
                data = NodeConfig.data(Path.of(arguments[1]));
            } catch (NodeConfig.InvalidConfigException | InvalidPathException invalid) {
                err.println(invalid.getMessage());
                return CONFIGURATION;
            }
            try {
                return ControlSocket.call(data, String.join(" ", command(arguments)), line -> {
                    out.println(line);
                    if (out.checkError()) {
                        // Then the node hears that nobody listens any more.
                        throw new UncheckedIOException(new IOException("Nobody reads the output"));
                    }
                });
            } catch (IOException | UncheckedIOException failed) {
                err.println(failed.getMessage());
                return FAILED;
            }
        }
        var config = read(arguments[1], err);
        if (config == null) {
            return CONFIGURATION;
        }
        out.println("The configuration of " + config.node() + " can be used. The map gives it "
                + config.map().votersOn(config.node()) + " of " + config.map().ranges().size() + " ranges.");
        return DONE;
    }

    /** Without the configuration file. */
    private static List<String> command(String[] arguments) {
        var command = new ArrayList<>(List.of(arguments));
        command.remove(1);
        return command;
    }

    private static boolean isCommand(String[] arguments) {
        if (arguments.length < 2) {
            return false;
        }
        var follows = command(arguments);
        return switch (follows.removeFirst()) {
            case "check", NodeRuntime.FOUND, NodeRuntime.STATUS -> follows.isEmpty();
            case NodeRuntime.REPLACE -> follows.size() == 3 && isId(follows.get(0)) && isId(follows.get(1))
                    && KeyspaceMap.isNodeId(follows.get(2));
            case NodeRuntime.DELETE -> follows.size() == 1 && isId(follows.get(0));
            default -> false;
        };
    }

    private static boolean isId(String text) {
        try {
            // It also takes shorter forms, which would only be mistakes here.
            return UUID.fromString(text).toString().equalsIgnoreCase(text);
        } catch (IllegalArgumentException other) {
            return false;
        }
    }

    private static NodeConfig read(String file, PrintStream err) {
        try {
            return NodeConfig.read(Path.of(file));
        } catch (NodeConfig.InvalidConfigException | InvalidPathException invalid) {
            err.println(invalid.getMessage());
            return null;
        }
    }

    /** Runs the node until a signal stops it or the process ends for another reason. It does not return. */
    private static void serve(NodeConfig config) throws InterruptedException {
        var node = new NodeRuntime(config.settings());
        var stops = new AtomicBoolean();
        // No shutdown hook: one also runs after a System.exit, which Ratis calls after an error that nobody handled, and
        // would then report that as a stop that was asked for.
        for (String signal : new String[] {"TERM", "INT"}) {
            Signal.handle(new Signal(signal), received -> {
                if (stops.compareAndSet(false, true)) {
                    Thread.ofPlatform().name("hisardb-stop").start(() -> stop(node));
                }
            });
        }
        try {
            node.start();
            if (!node.isServing() && !stops.get()) {
                System.out.println("HisarDB node " + config.node() + " has started. It serves no clients until the cluster is"
                        + " founded, which an operator does once: hisardb found <configuration file>");
            }
            node.awaitServing();
            if (!stops.get()) {
                System.out.println("HisarDB node " + config.node() + " serves clients on " + config.clientListen()
                        + " with " + node.voters() + " voters" + (node.failed().isEmpty() ? ""
                                : ". These did not start: " + node.failed().keySet()));
            }
        } catch (Throwable failure) {
            if (!stops.get()) {
                System.err.println("The node " + config.node() + " could not start");
                failure.printStackTrace(System.err);
                NodeRuntime.exit(NodeRuntime.isIoError(failure) ? NodeRuntime.FAIL_STOP : FAILED);
            }
        }
        // The process ends with the stop, or with a fail stop.
        Thread.currentThread().join();
    }

    private static void stop(NodeRuntime node) {
        int status = DONE;
        try {
            node.stop();
        } catch (Throwable failure) {
            System.err.println("The node did not stop in order. Its next start deals with that as with a kill");
            failure.printStackTrace(System.err);
            status = NodeRuntime.isIoError(failure) ? NodeRuntime.FAIL_STOP : FAILED;
        }
        NodeRuntime.exit(status);
    }
}
