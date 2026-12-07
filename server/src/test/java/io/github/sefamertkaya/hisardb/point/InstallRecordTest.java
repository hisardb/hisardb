package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InstallRecordTest {
    @TempDir
    Path root;

    private static PointRecoveryWitness.Position at(long term, long index) {
        return new PointRecoveryWitness.Position(term, index);
    }

    @Test
    void writtenPositionsReadBackInIndexOrderAndARepeatedIndexIsReplaced() throws Exception {
        assertEquals(List.of(), InstallRecord.read(root));
        InstallRecord.write(root, 3, 612);
        InstallRecord.write(root, 2, 465);
        assertEquals(List.of(at(2, 465), at(3, 612)), InstallRecord.read(root));
        InstallRecord.write(root, 4, 612);
        assertEquals(List.of(at(2, 465), at(4, 612)), InstallRecord.read(root));
        assertFalse(Files.exists(root.resolve("install-base.tmp")));
    }

    @Test
    void retirementRemovesOnlyPositionsBelowTheBoundAndDeletesAnEmptyRecord() throws Exception {
        InstallRecord.write(root, 2, 465);
        InstallRecord.write(root, 3, 612);
        assertEquals(465, InstallRecord.retireBelow(root, 465), "a position at the bound stays");
        assertEquals(612, InstallRecord.retireBelow(root, 466));
        assertEquals(List.of(at(3, 612)), InstallRecord.read(root));
        assertEquals(-1, InstallRecord.retireBelow(root, 700));
        assertTrue(Files.notExists(root.resolve(InstallRecord.FILE)));
        assertEquals(-1, InstallRecord.retireBelow(root, 800));
    }

    @Test
    void theNumberOfOutstandingPositionsIsBounded() throws Exception {
        for (int i = 0; i < InstallRecord.MAX_POSITIONS; i++) {
            InstallRecord.write(root, 1, 100 + i);
        }
        assertThrows(IOException.class, () -> InstallRecord.write(root, 1, 1_000));
        assertEquals(InstallRecord.MAX_POSITIONS, InstallRecord.read(root).size());
    }

    @Test
    void aTornOrDamagedRecordCountsAsEmpty() throws Exception {
        InstallRecord.write(root, 2, 465);
        InstallRecord.write(root, 3, 612);
        Path file = root.resolve(InstallRecord.FILE);
        byte[] whole = Files.readAllBytes(file);

        Files.write(file, Arrays.copyOf(whole, whole.length - 1));
        assertEquals(List.of(), InstallRecord.read(root), "torn");

        for (int i = 0; i < whole.length; i++) {
            byte[] damaged = whole.clone();
            damaged[i] ^= 0x01;
            Files.write(file, damaged);
            assertEquals(List.of(), InstallRecord.read(root), "bit flip at byte " + i);
        }
    }

    @Test
    void deleteRemovesTheRecordAndAnyTemporaryFile() throws Exception {
        InstallRecord.write(root, 2, 465);
        Files.write(root.resolve("install-base.tmp"), new byte[] {1});
        InstallRecord.delete(root);
        assertEquals(List.of(), InstallRecord.read(root));
        assertTrue(Files.notExists(root.resolve(InstallRecord.FILE)));
        assertTrue(Files.notExists(root.resolve("install-base.tmp")));
        InstallRecord.delete(root);
    }
}
