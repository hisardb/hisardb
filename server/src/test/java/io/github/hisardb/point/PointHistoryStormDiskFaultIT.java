package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

            #ifndef LIE
            #define LIE 1
            #endif

            static int raft_log(int fd) {
                char link[64];
                char path[4096];
                snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
                ssize_t length = readlink(link, path, sizeof path - 1);
                if (length < 0) {
                    return 0;
                }
                path[length] = 0;
                return LIE && strstr(path, "/log_inprogress_") != 0;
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

    /**
     * The power losses drop what was not synced: a voter whose Raft log only claims to be synced refuses its restart,
     * because entries are missing. The same library passes when it does sync. The restart check finds this before the
     * history could show a lost write.
     */
    @ParameterizedTest(name = "lying {0}")
    @ValueSource(booleans = {false, true})
    @Timeout(value = 4, unit = TimeUnit.HOURS)
    void onlyALogThatIsNotSyncedIsFound(boolean lying) throws Exception {
        Path source = Files.writeString(directory.resolve("lying-sync.c"), LYING_SYNC);
        Path library = directory.resolve("lying-sync.so");
        var compiler = new ProcessBuilder("cc", "-shared", "-fPIC", "-DLIE=" + (lying ? 1 : 0), "-o",
                library.toString(), source.toString(), "-ldl").inheritIO().start();
        assertEquals(0, compiler.waitFor(), "cc built the library");
        System.setProperty(PointVoterProcess.PRELOAD_PROPERTY, library.toString());
        try {
            if (!lying) {
                whatClientsSeeHasOneOrder(1);
                return;
            }
            var found = assertThrows(AssertionError.class, () -> whatClientsSeeHasOneOrder(1));
            System.out.println("HISTORY without log syncs: " + found.getMessage());
            // What is missing decides which check of the log refuses the restart: a segment's header, entries, or
            // everything up to the mark of what was synced, which is a CheckFailed of its own name.
            assertTrue(found.getMessage().contains("did not start")
                    && (found.getMessage().contains(StorageErrors.CheckFailed.class.getName())
                            || found.getMessage().contains(RatisLogRecovery.MarkNotReached.class.getName())),
                    found::getMessage);
        } finally {
            System.clearProperty(PointVoterProcess.PRELOAD_PROPERTY);
        }
    }
}
