package io.github.hisardb.point;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;

/**
 * Lets the process end while RocksDB compacts (M1-27). Every end of a JVM, {@link Runtime#halt} included, calls the C
 * library's {@code exit}. There RocksDB's handler waits for its background threads: for a running compaction, for as long
 * as a hung device lasts, and forever if a compaction then calls a Java event listener, because the JVM no longer lets a
 * thread attach. {@code _exit} runs no handler. It loses nothing that a restart relies on: neither the Raft log nor
 * RocksDB's WAL is buffered in the C library.
 */
final class ProcessExit {
    private static final System.Logger LOG = System.getLogger(ProcessExit.class.getName());
    private static final MemorySegment EXIT_NOW = Linker.nativeLinker().defaultLookup().find("_exit").orElse(null);
    private static final MethodHandle NOW = EXIT_NOW == null ? null
            : Linker.nativeLinker().downcallHandle(EXIT_NOW, FunctionDescriptor.ofVoid(ValueLayout.JAVA_INT));
    private static boolean skipsHandlers;
    private static volatile boolean failStop;

    private ProcessExit() {}

    /**
     * Makes every later end of this process skip the exit handlers that exist now, whoever ends it: Ratis calls
     * {@code System.exit} after an uncaught exception and {@code halt} when it cannot persist its term and vote.
     * Handlers run in reverse order, so this must follow the first opening of a RocksDB database. glibc's
     * {@code on_exit} hands the status to {@code _exit}. Without it, as on macOS, only {@link #now} skips them.
     */
    static synchronized void skipHandlers() {
        if (skipsHandlers) {
            return;
        }
        skipsHandlers = true;
        try {
            var linker = Linker.nativeLinker();
            var register = linker.defaultLookup().find("on_exit");
            if (register.isPresent() && EXIT_NOW != null) {
                int failed = (int) linker.downcallHandle(register.get(), FunctionDescriptor.of(ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS, ValueLayout.ADDRESS)).invokeExact(EXIT_NOW, MemorySegment.NULL);
                if (failed == 0) {
                    return;
                }
            }
            LOG.log(System.Logger.Level.WARNING, "This C library has no usable on_exit: a process that ends other than "
                    + "by a HisarDB fail stop can hang while RocksDB compacts");
        } catch (Throwable unavailable) {
            LOG.log(System.Logger.Level.WARNING, "Could not register the exit handler: a process that ends while "
                    + "RocksDB compacts can hang", unavailable);
        }
    }

    /** A fail stop has begun. It says why first, and nothing else may end the process with another status meanwhile. */
    static void failStop() {
        failStop = true;
    }

    /** Whether a fail stop has begun, which ends the process. */
    static boolean failsStop() {
        return failStop;
    }

    /** Ends the process at once with the status. Falls back to {@link Runtime#halt}. */
    static void now(int status) {
        try {
            if (NOW != null) {
                NOW.invokeExact(status);
            }
        } catch (Throwable unavailable) {
            // Halted below.
        }
        Runtime.getRuntime().halt(status);
    }
}
