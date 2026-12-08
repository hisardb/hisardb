package io.github.sefamertkaya.hisardb.point;

/**
 * What the node does once a follower install has become ambiguous after its base was published (ADR 0003), or once its
 * persistent Raft log has failed (ADR 0005). The node is fenced before this runs. Recovery takes a fresh instance that starts from the published base and the retained log
 * through the verified restart path; with one group per process that instance is a new process.
 */
@FunctionalInterface
interface FailStop {
    /** The process status of a fail stop, distinct from a normal exit and from a crash of the JVM. */
    int EXIT_STATUS = 70;

    void stop(String reason, Throwable cause);

    /**
     * Ends the process at once, like the SIGKILL the crash tests use: no shutdown hook runs, so nothing closes the
     * division or the store in a state that the restart could not validate. The orchestrator restarts the process.
     */
    FailStop EXIT = (reason, cause) -> {
        System.err.println("HisarDB fail stop: " + reason);
        if (cause != null) {
            cause.printStackTrace(System.err);
        }
        System.err.flush();
        Runtime.getRuntime().halt(EXIT_STATUS);
    };

    /** Leaves the node fenced in a running process, for tests that run voters in one JVM. */
    FailStop FENCE = (reason, cause) -> {};
}
