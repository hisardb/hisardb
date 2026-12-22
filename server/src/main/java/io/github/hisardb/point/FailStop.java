package io.github.hisardb.point;

import io.github.hisardb.ratis.ProcessExit;

/**
 * What the node does once it must stop: a follower install became ambiguous after its base was published (ADR 0003),
 * its persistent Raft log failed, a RocksDB failure met committed application (ADR 0006), the local storage reported an
 * I/O error (ADR 0007), or a permanent fence of class A or B was met (ADR 0008). The node is fenced before this runs.
 * Recovery takes a fresh instance that starts from the published base and the retained log through the verified
 * restart path; with one group per process that instance is a new process.
 */
@FunctionalInterface
interface FailStop {
    /** The process status of a fail stop, distinct from a normal exit and from a crash of the JVM. */
    int EXIT_STATUS = 70;

    void stop(String reason, Throwable cause);

    /**
     * Ends the process at once, like the SIGKILL the crash tests use: no shutdown hook runs, so nothing closes the
     * division or the store in a state that the restart could not validate. No C exit handler runs either, because
     * RocksDB's would wait for a running compaction. The orchestrator restarts the process.
     */
    FailStop EXIT = (reason, cause) -> {
        System.err.println("HisarDB fail stop: " + reason);
        if (cause != null) {
            cause.printStackTrace(System.err);
        }
        System.err.flush();
        ProcessExit.now(EXIT_STATUS);
    };

    /** Leaves the node fenced in a running process, for tests that run voters in one JVM. */
    FailStop FENCE = (reason, cause) -> {};
}
