package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * {@link PointHistoryStormIT} with a power loss at every kill (M2-03): each voter lives on a dm-flakey device that drops
 * every write the killed voter had not synced before it restarts.
 */
class PointHistoryStormDiskFaultIT extends PointHistoryStormIT {
    /** Says that a segment of the Raft log is on the disk without putting it there. */
    private static final String LYING_SYNC = """
            #define _GNU_SOURCE
            #include <dlfcn.h>
            #include <stdio.h>
            #include <string.h>
            #include <unistd.h>

            static int raft_log(int fd) {
                char link[64];
                char path[4096];
                snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
                ssize_t length = readlink(link, path, sizeof path - 1);
                if (length < 0) {
                    return 0;
                }
                path[length] = 0;
                return strstr(path, "/log_inprogress_") != 0;
            }

            int fsync(int fd) {
                return raft_log(fd) ? 0 : ((int (*)(int)) dlsym(RTLD_NEXT, "fsync"))(fd);
            }

            int fdatasync(int fd) {
                return raft_log(fd) ? 0 : ((int (*)(int)) dlsym(RTLD_NEXT, "fdatasync"))(fd);
            }
            """;

    @Override
    VoterDisks disks(Path directory) throws Exception {
        return VoterDisks.powerLoss(directory, 3);
    }

    /** The power losses are real: voters whose Raft log only claims to be synced do not survive this test. */
    @Test
    @Timeout(900)
    void aLogThatIsNotSyncedIsFound() throws Exception {
        Path source = Files.writeString(directory.resolve("lying-sync.c"), LYING_SYNC);
        Path library = directory.resolve("lying-sync.so");
        var compiler = new ProcessBuilder("cc", "-shared", "-fPIC", "-o", library.toString(), source.toString(), "-ldl")
                .inheritIO().start();
        assertEquals(0, compiler.waitFor(), "cc built the library");
        System.setProperty(PointVoterProcess.PRELOAD_PROPERTY, library.toString());
        try {
            var found = assertThrows(AssertionError.class, () -> whatClientsSeeHasOneOrder(1));
            System.out.println("HISTORY without log syncs: " + found.getMessage());
            assertTrue(found.getMessage().contains("not linearizable") || found.getMessage().contains("did not start"),
                    found::getMessage);
        } finally {
            System.clearProperty(PointVoterProcess.PRELOAD_PROPERTY);
        }
    }
}
