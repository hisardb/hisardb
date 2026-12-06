package io.github.sefamertkaya.hisardb.point;

import java.nio.file.Path;

/** Child process for the cross-process ownership test. Holds the root until its standard input closes. */
public final class CheckpointPublisherLockHolder {
    private CheckpointPublisherLockHolder() {}

    public static void main(String[] args) throws Exception {
        try (var publisher = CheckpointPublisher.open(Path.of(args[0]), CheckpointPublisherTest.IDENTITY,
                CheckpointPublisherTest.LIMIT)) {
            System.out.println("locked");
            System.out.flush();
            while (System.in.read() >= 0) {
                // Wait for the parent to close the pipe.
            }
        }
    }
}
