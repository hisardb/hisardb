package io.github.hisardb.node;

import java.io.PrintStream;
import java.nio.file.Path;

/** The command line of HisarDB. */
public final class HisarDb {
    static final int DONE = 0;
    /** As {@code EX_USAGE} of sysexits. */
    static final int USAGE = 64;
    /** The configuration, a certificate or the map is not usable (ADR 0015 decision 7). Nothing was written. */
    static final int CONFIGURATION = 78;

    private HisarDb() {}

    public static void main(String[] arguments) {
        System.exit(run(arguments, System.out, System.err));
    }

    static int run(String[] arguments, PrintStream out, PrintStream err) {
        if (arguments.length != 2 || !arguments[0].equals("check")) {
            err.println("Usage: hisardb check <configuration file>");
            return USAGE;
        }
        try {
            var config = NodeConfig.read(Path.of(arguments[1]));
            long voters = config.map().ranges().stream().filter(range -> range.voters().contains(config.node())).count();
            out.println("The configuration of " + config.node() + " can be used. The map gives it " + voters + " of "
                    + config.map().ranges().size() + " ranges.");
            return DONE;
        } catch (NodeConfig.InvalidConfigException | java.nio.file.InvalidPathException invalid) {
            err.println(invalid.getMessage());
            return CONFIGURATION;
        }
    }
}
