package io.github.hisardb.ratis;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;

/**
 * Ends the process for a fail stop (ADR 0007) with the C library's {@code _exit}, which runs no exit handler.
 *
 * <p>{@link Runtime#halt} ends in {@code exit}. There RocksDB's handler waits for its background threads: for a running
 * compaction, for as long as a hung device lasts, and forever if a compaction then calls a Java event listener, because
 * the JVM no longer lets a thread attach (M1-27). {@code _exit} loses nothing that a fail stop promises to keep: neither
 * the Raft log nor RocksDB's WAL is buffered in the C library.
 *
 * <p>It is not a class of Apache Ratis. It is in this module because the patched {@code RaftStorageMetadataFileImpl}
 * and the server both need it.
 */
public final class ProcessExit {
    private static final MethodHandle EXIT = find();

    private ProcessExit() {}

    private static MethodHandle find() {
        try {
            var linker = Linker.nativeLinker();
            return linker.downcallHandle(linker.defaultLookup().find("_exit").orElseThrow(),
                    FunctionDescriptor.ofVoid(ValueLayout.JAVA_INT));
        } catch (RuntimeException | LinkageError unavailable) {
            return null;
        }
    }

    /** Loads what {@link #now} needs, so that a failing disk cannot get in its way later. */
    public static void prepare() {
        // The class is initialized before this runs.
    }

    /** Ends the process at once with the status. Falls back to {@link Runtime#halt}. */
    public static void now(int status) {
        try {
            if (EXIT != null) {
                EXIT.invokeExact(status);
            }
        } catch (Throwable unavailable) {
            // Halted below.
        }
        Runtime.getRuntime().halt(status);
    }
}
