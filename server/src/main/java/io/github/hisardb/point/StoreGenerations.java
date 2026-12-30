package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.READ;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * The RocksDB store generations in a voter directory (ADR 0006 decision 2). The genesis generation {@code points}
 * is created with the voter; every restart and every install reload builds a {@code points-replay-<uuid>}. Once the
 * witness ledger holds the positions of the old generations, they are retired: renamed to
 * {@code points-retired-<uuid>}, the directory synced, then deleted. A stop at any point leaves either a generation
 * that the next restart reads again or a retired one that it removes.
 */
final class StoreGenerations {
    static final String GENESIS = "points";
    static final String REPLAY_PREFIX = "points-replay-";
    static final String RETIRED_PREFIX = "points-retired-";

    private StoreGenerations() {}

    /** The generations of a voter, the genesis first if it still exists. */
    static List<Path> list(Path voterRoot) throws IOException {
        var generations = new ArrayList<Path>();
        Path genesis = voterRoot.resolve(GENESIS);
        if (Files.exists(genesis, NOFOLLOW_LINKS)) {
            generations.add(genesis);
        }
        try (var replays = Files.newDirectoryStream(voterRoot, REPLAY_PREFIX + "*")) {
            replays.forEach(generations::add);
        }
        return generations;
    }

    /** Removes what an interrupted retirement or ledger write left. Neither is ever read. */
    static void removeLeftovers(Path voterRoot) throws IOException {
        boolean removed = false;
        try (var retired = Files.newDirectoryStream(voterRoot, RETIRED_PREFIX + "*")) {
            for (Path generation : retired) {
                CheckpointStage.deleteTree(generation);
                removed = true;
            }
        }
        removed |= Files.deleteIfExists(voterRoot.resolve(WitnessLedger.TEMP));
        if (removed) {
            syncDirectory(voterRoot);
        }
    }

    /**
     * Retires a generation whose witness is no longer needed. The rename is made durable before the deletion, so a
     * stop during the deletion leaves only a retired directory, never a half-deleted generation that a restart would
     * read as a witness.
     */
    static void retire(Path voterRoot, Path generation) throws IOException {
        if (!generation.getParent().equals(voterRoot)) {
            throw new IllegalArgumentException("A generation lies directly in its voter directory");
        }
        Path retired = voterRoot.resolve(RETIRED_PREFIX + UUID.randomUUID());
        Files.move(generation, retired, ATOMIC_MOVE);
        syncDirectory(voterRoot);
        CheckpointStage.deleteTree(retired);
        syncDirectory(voterRoot);
    }

    static void syncDirectory(Path directory) throws IOException {
        if ("files".equals(System.getProperty("hisardb.probe.broken"))) {
            return;
        }
        try (var channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }
}
