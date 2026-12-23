package io.github.hisardb.point;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.server.storage.RaftStorageDirectory;

/**
 * Tells a voter whose first start was cut short from one that lost its files (M1-42).
 *
 * <p>A first start writes {@code raft-meta} with term 0 and no vote, syncs it with every directory above it, and then
 * makes {@code voter-started} durable, all before Ratis starts. A voter with neither file has therefore promised
 * nothing, and its first start can be done again. A voter with the mark and without {@code raft-meta} has lost its vote
 * and must not start. Ratis's own format syncs only the innermost directory, so a power loss could take a vote with it.
 */
final class FirstStart {
    static final String STARTED = "voter-started";
    /** What a first start creates before the Raft directory is formatted. */
    private static final Set<String> CREATED = Set.of("raft", "checkpoints", StoreGenerations.GENESIS);
    private static final Set<String> KEPT = Set.of(VoterGenesis.MANIFEST, VoterGenesis.STAGED_MANIFEST,
            VoterGenesis.LOCK_FILE);

    private FirstStart() {}

    /** Whether the first start ended before the Raft directory was formatted. Any other remnant means that files are lost. */
    static boolean unfinished(Path voterRoot, RaftGroup group) throws IOException {
        try (var files = Files.list(voterRoot)) {
            if (!files.map(file -> file.getFileName().toString())
                    .allMatch(name -> CREATED.contains(name) || KEPT.contains(name))) {
                return false;
            }
        }
        if (Files.exists(voterRoot.resolve("checkpoints").resolve(CheckpointPublisher.POINTER), NOFOLLOW_LINKS)) {
            return false;
        }
        Path raft = voterRoot.resolve("raft");
        Path groupDirectory = raft.resolve(group.getGroupId().getUuid().toString());
        return holdsOnly(raft, Set.of(groupDirectory.getFileName().toString()))
                && holdsOnly(groupDirectory, Set.of("in_use.lock", RaftStorageDirectory.CURRENT_DIR_NAME))
                && holdsOnly(groupDirectory.resolve(RaftStorageDirectory.CURRENT_DIR_NAME), Set.of("raft-meta.tmp"));
    }

    private static boolean holdsOnly(Path directory, Set<String> names) throws IOException {
        if (Files.notExists(directory, NOFOLLOW_LINKS)) {
            return true;
        }
        if (!Files.isDirectory(directory, NOFOLLOW_LINKS)) {
            return false;
        }
        try (var files = Files.list(directory)) {
            return files.allMatch(file -> names.contains(file.getFileName().toString()));
        }
    }

    /** Removes what the unfinished start created. The voter's identity and its lock stay. */
    static void discard(Path voterRoot) throws IOException {
        for (String name : CREATED) {
            Path created = voterRoot.resolve(name);
            if (Files.exists(created, NOFOLLOW_LINKS)) {
                CheckpointStage.deleteTree(created);
            }
        }
        StoreGenerations.syncDirectory(voterRoot);
    }

    /** Creates the Raft directory of a new voter. The rest of the voter must exist: a stop after this is recovered. */
    static void format(Path voterRoot, RaftGroup group) throws IOException {
        // What was created so far must not be missing where raft-meta is not.
        StoreGenerations.syncDirectory(voterRoot);
        Path raft = Files.createDirectory(voterRoot.resolve("raft"));
        Path groupDirectory = Files.createDirectory(raft.resolve(group.getGroupId().getUuid().toString()));
        Path current = Files.createDirectory(groupDirectory.resolve(RaftStorageDirectory.CURRENT_DIR_NAME));
        Path staged = current.resolve("raft-meta.tmp");
        try (var channel = FileChannel.open(staged, CREATE_NEW, WRITE)) {
            var bytes = ByteBuffer.wrap("term=0\nvotedFor=\n".getBytes(StandardCharsets.ISO_8859_1));
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
        Files.move(staged, current.resolve("raft-meta"), ATOMIC_MOVE);
        for (Path directory : new Path[] {current, groupDirectory, raft, voterRoot}) {
            StoreGenerations.syncDirectory(directory);
        }
        finished(voterRoot);
    }

    /** Records durably that the Raft directory was formatted: a missing {@code raft-meta} is a loss from now on. */
    static void finished(Path voterRoot) throws IOException {
        Path marker = voterRoot.resolve(STARTED);
        if (Files.exists(marker, NOFOLLOW_LINKS)) {
            return;
        }
        try (var channel = FileChannel.open(marker, CREATE_NEW, WRITE)) {
            channel.force(true);
        }
        StoreGenerations.syncDirectory(voterRoot);
    }
}
