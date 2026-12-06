package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** A published base must never seed a voter of another incarnation, group or voter set. */
class PointRestoreFenceIT {
    @TempDir
    Path directory;

    private record Published(RaftGroup group, ByteString incarnation, RaftPeerId voter, Path voterRoot, long index) {}

    @Test
    @Timeout(120)
    void aRestartWithAnotherIncarnationKeepsTheVoterFromStarting() throws Exception {
        var old = publishedCluster("old");
        var other = PointFaultCluster.newIncarnation();
        var failure = assertThrows(IOException.class,
                () -> RatisPointNode.recover(old.voterRoot(), old.voter(), old.group(), other));
        assertTrue(failure.getMessage().contains("does not match the expected identity"), failure.getMessage());
        assertNothingBuilt(old.voterRoot());
        assertRecoversWithItsOwnIncarnation(old);
    }

    @Test
    @Timeout(120)
    void aCheckpointRootOfAnotherClusterKeepsTheVoterFromStarting() throws Exception {
        var old = publishedCluster("old");
        // Another cluster: its own group, voter set and incarnation, and a voter with the same id.
        var foreign = publishedCluster("foreign");
        assertEquals(old.voter(), foreign.voter(), "same voter id, different cluster");
        replaceCheckpoints(foreign.voterRoot(), old.voterRoot());
        var failure = assertThrows(IOException.class,
                () -> RatisPointNode.recover(old.voterRoot(), old.voter(), old.group(), old.incarnation()));
        assertTrue(failure.getMessage().contains("different group, incarnation or voter configuration"),
                failure.getMessage());
        assertNothingBuilt(old.voterRoot());
    }

    @Test
    @Timeout(120)
    void aBaseOfAnOlderIncarnationOnTheSameGroupKeepsTheVoterFromStarting() throws Exception {
        var old = publishedCluster("old");
        var fresh = PointFaultCluster.newIncarnation();
        Path freshRoot = directory.resolve("fresh-incarnation");
        // The same group and voter set under a new incarnation: only the incarnation tells the bases apart.
        try (var ignored = RatisPointNode.start(freshRoot, old.voter(), old.group(), fresh)) {
            // Genesis and an empty checkpoint root exist now.
        }
        Path root = freshRoot.resolve("checkpoints");
        CheckpointStage.deleteTree(root);
        copyTree(old.voterRoot().resolve("checkpoints"), root);
        var failure = assertThrows(IOException.class,
                () -> RatisPointNode.recover(freshRoot, old.voter(), old.group(), fresh));
        assertTrue(failure.getMessage().contains("different group, incarnation or voter configuration"),
                failure.getMessage());
        assertNothingBuilt(freshRoot);
    }

    /** Runs three voters, publishes a base on slot 0 and shuts them down cleanly. */
    private Published publishedCluster(String name) throws Exception {
        Path root = Files.createDirectories(directory.resolve(name));
        try (var cluster = PointFaultCluster.start(root, noHooks(), (a, b) -> true)) {
            int leader = cluster.awaitLeader();
            try (var rpc = cluster.rpc(leader)) {
                for (int i = 1; i <= 5; i++) {
                    var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i))
                            .setValue(ByteString.copyFromUtf8("v" + i)).setClusterIncarnation(cluster.incarnation())
                            .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i)).build();
                    assertEquals(PutResponse.getDefaultInstance(),
                            rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(request));
                }
            }
            long committed = cluster.nodes().get(leader).logProgress().committed();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (cluster.nodes().get(0).logProgress().applied() < committed) {
                assertTrue(System.nanoTime() < deadline, "slot 0 applies the writes");
                Thread.sleep(10);
            }
            long index = cluster.nodes().get(0).takeCheckpoint(30).orElseThrow().getIndex();
            var published = new Published(cluster.group(), cluster.incarnation(), cluster.peerId(0),
                    cluster.voterRoot(0), index);
            cluster.close();
            return published;
        }
    }

    private static void assertRecoversWithItsOwnIncarnation(Published old) throws IOException {
        try (var node = RatisPointNode.recover(old.voterRoot(), old.voter(), old.group(), old.incarnation())) {
            assertEquals(old.index(), node.restoredFrom().orElseThrow().getIndex(),
                    "the rejected start changed nothing, and the right incarnation still restores the base");
        }
    }

    private static void assertNothingBuilt(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            assertTrue(entries.noneMatch(path -> path.getFileName().toString().startsWith("points-replay-")
                    || path.getFileName().toString().startsWith("restore-")), "no generation was built");
        }
    }

    private static void replaceCheckpoints(Path from, Path toVoterRoot) throws IOException {
        Path root = toVoterRoot.resolve("checkpoints");
        CheckpointStage.deleteTree(root);
        copyTree(from.resolve("checkpoints"), root);
    }

    private static void copyTree(Path source, Path target) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : (Iterable<Path>) paths::iterator) {
                Path destination = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(destination);
                } else {
                    Files.copy(path, destination);
                }
            }
        }
    }

    private static List<RocksPointStore.BeforeWrite> noHooks() {
        return List.of((term, index, command) -> {}, (term, index, command) -> {}, (term, index, command) -> {});
    }
}
