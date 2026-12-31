package io.github.hisardb.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;

class GroupVectorsTest {
    @Test
    void theLibraryAgreesWithTheVectorsOfAllLanguages() throws Exception {
        try (var in = getClass().getResourceAsStream("/io/github/hisardb/v1/group-vectors.tsv")) {
            var lines = new ArrayList<>(new String(in.readAllBytes(), StandardCharsets.US_ASCII).lines().toList());
            assertEquals(15, GroupVectors.check(lines));
            // The check notices one wrong group.
            lines.set(2, lines.get(2).replaceFirst("[0-9]+$", "0"));
            assertThrows(IllegalStateException.class, () -> GroupVectors.check(lines));
        }
    }
}
