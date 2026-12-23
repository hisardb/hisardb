package io.github.hisardb.point;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Runs a scenario that gives each voter a role for its whole setup, and starts it again with a new cluster when the
 * leadership moved meanwhile. A leader steps down when its followers answer late for 300 ms, which a loaded machine
 * does; if only the old leader purged its log, the next one then feeds the follower from its log, and the install that
 * the scenario waits for is not needed. A setup that has to end at an exact log index starts again the same way.
 */
final class SteadyLeader {
    private static final int ATTEMPTS = 5;

    private SteadyLeader() {}

    /** The setup is not what the scenario needs: another voter leads, or a log ends elsewhere. */
    static final class Moved extends Exception {
        private static final long serialVersionUID = 1L;

        Moved(String when) {
            super(when);
        }
    }

    @FunctionalInterface
    interface Scenario {
        void run(Path directory) throws Exception;
    }

    static void run(Path directory, Scenario scenario) throws Exception {
        for (int attempt = 1;; attempt++) {
            try {
                scenario.run(Files.createDirectory(directory.resolve("attempt-" + attempt)));
                return;
            } catch (Moved moved) {
                if (attempt == ATTEMPTS) {
                    throw new AssertionError("The setup did not hold in any of " + ATTEMPTS + " attempts", moved);
                }
                System.out.println("The scenario starts again: " + moved.getMessage());
            }
        }
    }

    static void require(PointVoterProcess leader, String when) throws Exception {
        if (!leader.sampleProgress().leader()) {
            throw new Moved("the leadership moved " + when);
        }
    }
}
