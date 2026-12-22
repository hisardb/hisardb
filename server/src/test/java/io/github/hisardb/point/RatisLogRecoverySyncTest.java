package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.storage.RaftStorageDirectory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The startup sync of the retained Raft log (M1-19, M1-20, M1-31), apart from what a power loss does to it. */
class RatisLogRecoverySyncTest {
    @TempDir
    Path raft;

    @Test
    void anOpenSegmentIsReplacedByACopyAndALeftoverCopyIsRemoved() throws Exception {
        var group = RaftGroup.valueOf(RaftGroupId.valueOf(UUID.randomUUID()),
                RaftPeer.newBuilder().setId("n0").setAddress("127.0.0.1:1").build());
        Path current = Files.createDirectories(raft.resolve(group.getGroupId().getUuid().toString())
                .resolve(RaftStorageDirectory.CURRENT_DIR_NAME));
        byte[] open = new byte[(3 << 20) + 17];
        new Random(1).nextBytes(open);
        Path segment = Files.write(current.resolve("log_inprogress_7"), open);
        Path closed = Files.write(current.resolve("log_0-6"), new byte[] {1, 2, 3});
        Object closedFile = key(closed);
        // An interrupted start leaves its copy, also of a segment that Ratis has closed since.
        Files.write(current.resolve("log_inprogress_7" + RatisLogRecovery.COPY_SUFFIX), new byte[] {9});
        Files.write(current.resolve("log_inprogress_0" + RatisLogRecovery.COPY_SUFFIX), new byte[] {9});

        for (int start = 0; start < 2; start++) {
            Object openFile = key(segment);
            RatisLogRecovery.syncRetained(raft, group);
            // Compared after each start: the number of a deleted file can be used again.
            assertNotEquals(openFile, key(segment), "another file, so that no failed page of the old one remains");
            try (var files = Files.list(current)) {
                assertEquals(List.of("log_0-6", "log_inprogress_7"),
                        files.map(file -> file.getFileName().toString()).sorted().toList());
            }
            assertArrayEquals(open, Files.readAllBytes(segment));
            assertArrayEquals(new byte[] {1, 2, 3}, Files.readAllBytes(closed));
            assertEquals(closedFile, key(closed));
        }
    }

    private static Object key(Path file) throws Exception {
        return Files.readAttributes(file, BasicFileAttributes.class).fileKey();
    }
}
