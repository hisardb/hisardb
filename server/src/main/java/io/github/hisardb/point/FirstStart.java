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
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.raftlog.segmented.LogMark;
import org.apache.ratis.server.storage.RaftStorageDirectory;

/**
 * Tells a voter whose first start was cut short from one that lost its files (M1-42).
 *
 * <p>A first start leaves the mark {@code voter-starting} before it publishes the voter's identity, and removes it
 * before Ratis starts. A voter with the mark and without {@code raft-meta} has therefore promised nothing, and its first
 * start can be done again. Without the mark a missing {@code raft-meta} is a lost vote, and the voter must not start.
 *
 * <p>HisarDB writes the Raft directory itself. Ratis's own format syncs only the innermost directory, so a power loss
 * could take a vote with it, and it writes {@code raft-meta.conf} only when the first configuration entry is applied, so
 * that a voter without the file could be a new one or a damaged one.
 */
final class FirstStart {
    static final String STARTING = "voter-starting";
    /** What a first start creates before the Raft directory is formatted. */
    private static final Set<String> CREATED = Set.of("raft", "checkpoints", StoreGenerations.GENESIS);
    private static final Set<String> KEPT = Set.of(VoterGenesis.MANIFEST, VoterGenesis.STAGED_MANIFEST,
            VoterGenesis.LOCK_FILE, STARTING, RangeDirectory.VOTERS, RangeDirectory.VOTERS + ".tmp");

    private FirstStart() {}

    /** Whether the first start ended before the Raft directory was formatted. Any other remnant means that files are lost. */
    static boolean unfinished(Path voterRoot, RaftGroup group) throws IOException {
        if (Files.notExists(voterRoot.resolve(STARTING), NOFOLLOW_LINKS)) {
            return false;
        }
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
                && holdsOnly(groupDirectory,
                        Set.of("in_use.lock", LogMark.FILE_NAME, RaftStorageDirectory.CURRENT_DIR_NAME))
                && holdsOnly(groupDirectory.resolve(RaftStorageDirectory.CURRENT_DIR_NAME), 
                        Set.of("raft-meta.tmp", "raft-meta.conf", "raft-meta.conf.tmp"));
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
        format(voterRoot, group, 0);
    }

    /** With an empty log and no vote in {@code term}, which is that of the base if the voter begins with one. */
    static void format(Path voterRoot, RaftGroup group, long term) throws IOException {
        // What was created so far must not be missing where raft-meta is not.
        StoreGenerations.syncDirectory(voterRoot);
        Path raft = Files.createDirectory(voterRoot.resolve("raft"));
        Path groupDirectory = Files.createDirectory(raft.resolve(group.getGroupId().getUuid().toString()));
        Path current = Files.createDirectory(groupDirectory.resolve(RaftStorageDirectory.CURRENT_DIR_NAME));
        // Durable before raft-meta has its name: from then on a missing mark is a loss (M1-51).
        LogMark.create(groupDirectory);
        StoreGenerations.syncDirectory(groupDirectory);
        // The voters are fixed, and the first entry of every log names them. Like the file that Ratis writes for an
        // install notification, this one has no term.
        var configuration = LogEntryProto.newBuilder().setConfigurationEntry(RaftConfigurationProto.newBuilder()
                .addAllPeers(group.getPeers().stream().map(RaftPeer::getRaftPeerProto).toList()));
        write(current, "raft-meta.conf", configuration.build().toByteArray());
        StoreGenerations.syncDirectory(current);
        // Last, also after a power loss: with this file the Raft directory is complete.
        write(current, "raft-meta", ("term=" + term + "\nvotedFor=\n").getBytes(StandardCharsets.ISO_8859_1));
        for (Path directory : new Path[] {current, groupDirectory, raft, voterRoot}) {
            StoreGenerations.syncDirectory(directory);
        }
        finished(voterRoot);
    }

    private static void write(Path directory, String name, byte[] content) throws IOException {
        Path staged = directory.resolve(name + ".tmp");
        try (var channel = FileChannel.open(staged, CREATE_NEW, WRITE)) {
            var bytes = ByteBuffer.wrap(content);
            while (bytes.hasRemaining()) {
                channel.write(bytes);
            }
            channel.force(true);
        }
        Files.move(staged, directory.resolve(name), ATOMIC_MOVE);
    }

    /** Removes the mark durably: a missing {@code raft-meta} is a loss from now on. Ratis must not run yet. */
    static void finished(Path voterRoot) throws IOException {
        if (Files.deleteIfExists(voterRoot.resolve(STARTING))) {
            StoreGenerations.syncDirectory(voterRoot);
        }
    }
}
