package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InstallRecordTest {
    @TempDir
    Path root;

    @Test
    void aWrittenRecordReadsBackAndTheLatestWriteWins() throws Exception {
        assertEquals(Optional.empty(), InstallRecord.read(root));
        InstallRecord.write(root, 2, 465);
        assertEquals(Optional.of(new PointRecoveryWitness.Position(2, 465)), InstallRecord.read(root));
        InstallRecord.write(root, 3, 612);
        assertEquals(Optional.of(new PointRecoveryWitness.Position(3, 612)), InstallRecord.read(root));
        assertFalse(Files.exists(root.resolve("install-base.tmp")));
    }

    @Test
    void aTornOrDamagedRecordCountsAsAbsent() throws Exception {
        InstallRecord.write(root, 2, 465);
        Path file = root.resolve(InstallRecord.FILE);
        byte[] whole = Files.readAllBytes(file);

        Files.write(file, Arrays.copyOf(whole, whole.length - 1));
        assertEquals(Optional.empty(), InstallRecord.read(root), "torn");

        for (int i = 0; i < whole.length; i++) {
            byte[] damaged = whole.clone();
            damaged[i] ^= 0x01;
            Files.write(file, damaged);
            assertEquals(Optional.empty(), InstallRecord.read(root), "bit flip at byte " + i);
        }
    }

    @Test
    void deleteRemovesTheRecordAndAnyTemporaryFile() throws Exception {
        InstallRecord.write(root, 2, 465);
        Files.write(root.resolve("install-base.tmp"), new byte[] {1});
        InstallRecord.delete(root);
        assertEquals(Optional.empty(), InstallRecord.read(root));
        assertTrue(Files.notExists(root.resolve(InstallRecord.FILE)));
        assertTrue(Files.notExists(root.resolve("install-base.tmp")));
        InstallRecord.delete(root);
    }
}
