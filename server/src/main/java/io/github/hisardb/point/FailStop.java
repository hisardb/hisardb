package io.github.hisardb.point;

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
    /** For at most this long it says why. */
    java.time.Duration REPORT_LIMIT = java.time.Duration.ofSeconds(5);

    void stop(String reason, Throwable cause);

    /**
     * What to do when only this voter's own state is in doubt, not the storage or the process: an install became
     * ambiguous (ADR 0003 decision 6). A process that holds one voter stops. A {@link RatisPointHost} retires the
     * voter's division and recovers it in a fresh instance. It is called with the voter's monitor held and must not
     * block.
     */
    default void retire(String reason, Throwable cause) {
        stop(reason, cause);
    }

    /**
     * Ends the process at once, like the SIGKILL the crash tests use: no shutdown hook runs, so nothing closes the
     * division or the store in a state that the restart could not validate. No C exit handler runs either, because
     * RocksDB's would wait for a running compaction. The orchestrator restarts the process.
     */
    FailStop EXIT = (reason, cause) -> {
        ProcessExit.failStop();
        report(reason, cause);
        ProcessExit.now(EXIT_STATUS);
    };

    /**
     * Prints why the process ends, on a thread of its own and for at most a few seconds: a console on a disk that
     * hangs must not keep the process from ending (M1-40).
     */
    private static void report(String reason, Throwable cause) {
        long until = System.nanoTime() + REPORT_LIMIT.toNanos();
        try {
            var printer = Thread.ofPlatform().daemon().name("hisardb-fail-stop-report")
                    .start(new Report("HisarDB fail stop: " + reason + System.lineSeparator(), cause));
            while (printer.isAlive() && System.nanoTime() < until) {
                try {
                    printer.join(java.time.Duration.ofMillis(100));
                } catch (InterruptedException ending) {
                    // The process ends in any case, and the reason should be on the console before.
                    Thread.onSpinWait();
                }
            }
        } catch (Throwable noThread) {
            // Out of threads or memory: the exit matters more than its reason.
            System.err.println("HisarDB fail stop: " + reason);
        }
    }

    record Report(String text, Throwable cause) implements Runnable {
        @Override
        public void run() {
            System.err.print(text);
            if (cause != null) {
                cause.printStackTrace(System.err);
            }
            System.err.flush();
        }
    }

    /** Leaves the node fenced in a running process, for tests that run voters in one JVM. */
    FailStop FENCE = (reason, cause) -> {};
}
