package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.v1.ClusterFoundingRequest.Step;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The founding of a cluster with one command (ADR 0015 decision 6), over the network between three nodes in one process. */
@Timeout(value = 5, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ClusterFoundingIT {
    private static final ClusterFounding.Limits LIMITS = new ClusterFounding.Limits(Duration.ofSeconds(10),
            Duration.ofSeconds(40));

    @TempDir
    Path directory;

    /** The hosts of a {@link HostCluster} with their marks, as {@link NodeRuntime} connects them. */
    private static final class Nodes implements AutoCloseable {
        final HostCluster cluster;
        final ClusterFounding[] parts = new ClusterFounding[HostCluster.HOSTS + 1];
        final ClusterMark[] marks = new ClusterMark[HostCluster.HOSTS + 1];
        final AtomicBoolean[] serves = new AtomicBoolean[HostCluster.HOSTS + 1];

        Nodes(Path directory) throws Exception {
            cluster = new HostCluster(Files.createDirectories(directory),
                    2, properties -> properties.setLong(RatisPointHost.PLACES_KEY, 200), "m");
            for (int node = 0; node < HostCluster.HOSTS; node++) {
                open(node);
            }
        }

        Path data(int node) {
            return cluster.hostRoot(node);
        }

        void open(int node) throws Exception {
            Files.createDirectories(data(node));
            var present = new ArrayList<Integer>();
            boolean any = false;
            for (int group = 0; group < 2; group++) {
                Path voter = cluster.rangeRoot(node, group);
                any |= Files.exists(voter);
                if (Files.exists(voter.resolve(RangeDirectory.RECORD)) && Files.notExists(voter.resolve(RangeDirectory.DELETED))) {
                    present.add(group);
                }
            }
            marks[node] = ClusterMark.open(data(node), cluster.incarnation, any);
            serves[node] = new AtomicBoolean(marks[node].isOpen());
            cluster.openHost(node);
            var addresses = new TreeMap<String, String>();
            for (int other = 0; other < HostCluster.HOSTS; other++) {
                addresses.put(cluster.id(other).toString(), cluster.peer(other).getAddress());
            }
            cluster.hosts[node].introduce(addresses);
            if (marks[node].held().founding() != null) {
                cluster.hosts[node].beginIn(ClusterMark.firstTerm(marks[node].held().founding()));
            }
            for (int group : present) {
                cluster.hosts[node].recover(cluster.voter(node, group));
            }
            int self = node;
            parts[node] = new ClusterFounding(cluster.hosts[node], marks[node], cluster.map("m"),
                    node >= HostCluster.HOSTS ? List.of() : List.of(cluster.voter(node, 0), cluster.voter(node, 1)),
                    addresses, () -> serves[self].set(true),
                    (reason, cause) -> cluster.processStops.add(self + ": " + reason + " " + cause));
            cluster.hosts[node].take(parts[node]);
        }

        void close(int node) throws Exception {
            if (cluster.hosts[node] != null) {
                parts[node].close();
                cluster.hosts[node].close();
                cluster.hosts[node] = null;
            }
        }

        void loseDisk(int node) throws Exception {
            close(node);
            try (var files = Files.walk(data(node))) {
                for (var file : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(file);
                }
            }
            open(node);
        }

        void found(int node) throws Exception {
            parts[node].found(LIMITS, said -> {});
        }

        /** One command ends before it asks {@code node} for {@code step}. */
        void stopBefore(int by, Step step, int node) {
            parts[by].onStep((asked, of) -> {
                if (asked == step && of.equals(cluster.id(node).toString())) {
                    throw new IOException("The command was interrupted");
                }
            });
            assertEquals("The command was interrupted", assertThrows(IOException.class, () -> found(by)).getMessage());
            parts[by].onStep((asked, of) -> {});
        }

        void requireOpen() throws Exception {
            for (int node = 0; node < HostCluster.HOSTS; node++) {
                assertEquals(ClusterMark.Mark.OPEN, marks[node].held().mark(), "node " + node);
                assertTrue(serves[node].get(), "node " + node + " serves clients");
            }
            assertEquals(List.of(), cluster.processStops);
        }

        /** Every range has its three voters, and takes writes. */
        void requireWhole(Map<String, String> written) throws Exception {
            requireOpen();
            for (int group = 0; group < 2; group++) {
                for (int node = 0; node < HostCluster.HOSTS; node++) {
                    var voter = cluster.node(node, group);
                    assertNotNull(voter, "voter " + node + " of group " + group);
                    assertTrue(voter.machine().bootstrapApplied());
                    assertEquals(cluster.node(0, group).machine().membership(), voter.machine().membership());
                }
                String key = (group == 0 ? "a" : "z") + "-after";
                cluster.put(group, key, "x", 900 + group);
                if (group == 0) {
                    written.put(key, "x");
                }
            }
            cluster.requireAll(0, written);
        }

        @Override
        public void close() throws Exception {
            for (int node = 0; node < parts.length; node++) {
                if (cluster.hosts[node] != null) {
                    parts[node].close();
                }
            }
            cluster.close();
        }
    }

    @Test
    void oneCommandFoundsAllRangesAndNobodyServesBefore() throws Exception {
        try (var nodes = new Nodes(directory)) {
            for (int node = 0; node < 3; node++) {
                assertFalse(nodes.marks[node].isOpen());
            }
            var said = new ArrayList<String>();
            nodes.parts[1].onStep((step, node) -> {
                if (step != Step.STEP_OPEN) {
                    for (var serves : java.util.Arrays.copyOf(nodes.serves, 3)) {
                        assertFalse(serves.get(), "nobody serves before " + step);
                    }
                }
            });
            nodes.parts[1].found(LIMITS, said::add);
            nodes.requireWhole(new TreeMap<>());
            long term = nodes.cluster.node(nodes.cluster.awaitLeader(0, -1), 0).currentTerm();
            assertTrue(term > 1L << 32, "a founding has terms of its own: " + term);
            // Again it only says so.
            said.clear();
            nodes.parts[1].onStep((step, node) -> assertEquals(Step.STEP_ASK, step));
            nodes.parts[1].found(LIMITS, said::add);
            assertEquals(List.of("The cluster is founded and all nodes are open"), said);
        }
    }

    /** After each step the command ends before it asks one more node. Another node's command then opens the cluster. */
    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"STEP_UNSPECIFIED", "UNRECOGNIZED", "STEP_ADOPT"},
            mode = EnumSource.Mode.EXCLUDE)
    void afterAnInterruptionOneMoreCommandOpensTheCluster(Step step) throws Exception {
        try (var nodes = new Nodes(directory)) {
            // The step reaches some of the nodes: its answers are lost for the command, which is the hardest case.
            nodes.stopBefore(0, step, 0);
            reachesOnly(nodes, step, 1);
            for (int node = 0; node < 3; node += 2) {
                nodes.close(node);
                nodes.open(node);
            }
            nodes.found(2);
            nodes.requireWhole(new TreeMap<>());
        }
    }

    /** A command whose requests of {@code step} reach only {@code node}. The others are away from then on. */
    private static void reachesOnly(Nodes nodes, Step step, int node) throws Exception {
        nodes.parts[0].onStep((asked, of) -> {
            if (asked == step && of.equals(nodes.cluster.id(0).toString())) {
                try {
                    for (int other = 0; other < 3; other++) {
                        if (other != node && other != 0) {
                            nodes.close(other);
                        }
                    }
                } catch (Exception failed) {
                    throw new IOException(failed);
                }
            }
        });
        var limits = new ClusterFounding.Limits(Duration.ofSeconds(2), Duration.ofSeconds(3));
        var told = new ArrayList<String>();
        String said = assertThrows(ClusterFounding.NotFounded.class,
                () -> nodes.parts[0].found(limits, told::add)).getMessage();
        // Before the command gives up, because a step has minutes in production.
        assertTrue(told.stream().anyMatch(line -> line.startsWith("Waits for point-2: ")), told::toString);
        assertTrue(said.contains("Still missing: {") && said.contains("point-2="), said);
        nodes.parts[0].onStep((asked, of) -> {});
    }

    /** What one node had when its disk was lost, for each step before which that happens. */
    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"STEP_UNSPECIFIED", "UNRECOGNIZED", "STEP_ADOPT"},
            mode = EnumSource.Mode.EXCLUDE)
    void aDiskThatIsLostDuringTheCommandIsNoticed(Step step) throws Exception {
        try (var nodes = new Nodes(directory)) {
            nodes.parts[0].onStep((asked, of) -> {
                if (asked == step && of.equals(nodes.cluster.id(0).toString())) {
                    try {
                        nodes.loseDisk(1);
                    } catch (Exception failed) {
                        throw new IOException(failed);
                    }
                }
            });
            if (step == Step.STEP_ASK || step == Step.STEP_PROMISE) {
                nodes.found(0);
            } else {
                // The node has forgotten its promise.
                String said = assertThrows(ClusterFounding.NotFounded.class, () -> nodes.found(0)).getMessage();
                assertTrue(said.contains("point-1 refused"), said);
            }
            nodes.parts[0].onStep((asked, of) -> {});
            boolean finished = step == Step.STEP_OPEN;
            nodes.found(2);
            if (!finished) {
                if (step == Step.STEP_FINISH && nodes.cluster.node(1, 0) == null) {
                    // Another node was finished already, so nothing is founded again.
                    requireServingWithout(nodes, 1);
                } else {
                    nodes.requireWhole(new TreeMap<>());
                }
            } else {
                requireServingWithout(nodes, 1);
            }
        }
    }

    private static void requireServingWithout(Nodes nodes, int lost) throws Exception {
        nodes.requireOpen();
        for (int group = 0; group < 2; group++) {
            assertNull(nodes.cluster.node(lost, group), "it gets no voter by a founding");
            nodes.cluster.put(group, (group == 0 ? "a" : "z") + "-after", "x", 900 + group);
        }
    }

    @Test
    void twoCommandsAtOnceFoundTheClusterOnce() throws Exception {
        for (int round = 0; round < 4; round++) {
            try (var nodes = new Nodes(directory.resolve("round-" + round))) {
                var ended = new ArrayList<java.util.concurrent.FutureTask<String>>();
                for (int node = 0; node < 3; node++) {
                    int by = node;
                    long pause = round * 60L * node;
                    ended.add(new java.util.concurrent.FutureTask<>(() -> {
                        Thread.sleep(pause);
                        try {
                            nodes.found(by);
                            return "founded";
                        } catch (ClusterFounding.NotFounded refused) {
                            return refused.getMessage();
                        }
                    }));
                    Thread.ofPlatform().daemon().start(ended.getLast());
                }
                var said = new ArrayList<String>();
                for (var command : ended) {
                    said.add(command.get());
                }
                System.out.println("M3-08c three commands at once: " + said);
                nodes.found(round % 3);
                nodes.requireWhole(new TreeMap<>());
            }
        }
    }

    /** The data of a cluster that has served is still there after any number of commands and lost disks. */
    @Test
    void nothingIsFoundedAgainAfterTheClusterHasServed() throws Exception {
        try (var nodes = new Nodes(directory)) {
            nodes.found(0);
            var written = new TreeMap<String, String>();
            nodes.cluster.fill(0, 1, 20, 50, written);
            nodes.loseDisk(2);
            nodes.found(2);
            requireServingWithout(nodes, 2);
            written.put("a-after", "x");
            nodes.cluster.requireAll(0, written);
            // Its two others are gone too: the one that is left keeps its data and says that the cluster is founded.
            nodes.loseDisk(1);
            nodes.found(1);
            nodes.requireOpen();
            assertNull(nodes.cluster.node(1, 0));
            assertNotNull(nodes.cluster.node(0, 0));
        }
    }

    /** The command that opened the others ended before it reached one, or that one lost its disk. */
    @Test
    void aNodeHearsFromTheOthersThatTheClusterIsFounded() throws Exception {
        try (var nodes = new Nodes(directory)) {
            nodes.stopBefore(0, Step.STEP_OPEN, 2);
            nodes.marks[0].open(nodes.marks[0].held().promised());
            nodes.serves[0].set(true);
            nodes.cluster.await(() -> nodes.serves[1].get() && nodes.serves[2].get(), "the others heard of it");
            nodes.loseDisk(1);
            assertFalse(nodes.serves[1].get());
            nodes.cluster.await(() -> nodes.serves[1].get(), "the empty node heard of it");
            requireServingWithout(nodes, 1);
        }
    }

    @Test
    void aNodeWithAnotherMapRefuses() throws Exception {
        try (var nodes = new Nodes(directory)) {
            nodes.parts[1].close();
            var other = new ClusterFounding(nodes.cluster.hosts[1], nodes.marks[1], nodes.cluster.map("k"), List.of(),
                    Map.of(), () -> {}, FailStop.FENCE);
            nodes.cluster.hosts[1].take(other);
            String said = assertThrows(ClusterFounding.NotFounded.class, () -> nodes.found(0)).getMessage();
            assertTrue(said.contains("point-1 refused 'ask'") && said.contains("another keyspace map"), said);
            for (int node = 0; node < 3; node++) {
                assertEquals(ClusterMark.Mark.NONE, nodes.marks[node].held().mark());
                assertNull(nodes.marks[node].held().promised());
            }
            other.close();
        }
    }

    /**
     * The command on node 1 looks for the highest number before the one on node 0 has given any, so both draw round 1. The
     * groups of both would start in the same term, and a late message of the first founding could count in the second.
     */
    @Test
    void twoCommandsOfTheSameRoundCreateNoVotersInTheSameTerm() throws Exception {
        try (var nodes = new Nodes(directory)) {
            var first = new long[1];
            var once = new AtomicBoolean();
            nodes.parts[1].onStep((step, of) -> {
                if (step == Step.STEP_PROMISE && once.compareAndSet(false, true)) {
                    try {
                        nodes.stopBefore(0, Step.STEP_FINISH, 0);
                        first[0] = nodes.cluster.node(nodes.cluster.awaitLeader(0, -1), 0).currentTerm();
                    } catch (Exception failed) {
                        throw new IOException(failed);
                    }
                }
            });
            String said = assertThrows(ClusterFounding.NotFounded.class, () -> nodes.found(1)).getMessage();
            assertTrue(said.contains("Another command has begun at the same time"), said);
            nodes.found(1);
            long second = nodes.cluster.node(nodes.cluster.awaitLeader(0, -1), 0).currentTerm();
            assertTrue(second >> 32 > first[0] >> 32, first[0] + " and " + second);
            nodes.requireWhole(new TreeMap<>());
        }
    }

    /** Whoever reaches the port could end the process otherwise. */
    @Test
    void aMalformedRequestStopsNoNode() throws Exception {
        try (var nodes = new Nodes(directory)) {
            nodes.found(0);
            var marshaller = new io.grpc.MethodDescriptor.Marshaller<byte[]>() {
                @Override
                public java.io.InputStream stream(byte[] value) {
                    return new java.io.ByteArrayInputStream(value);
                }

                @Override
                public byte[] parse(java.io.InputStream stream) {
                    try {
                        return stream.readAllBytes();
                    } catch (IOException failed) {
                        throw new java.io.UncheckedIOException(failed);
                    }
                }
            };
            var status = new NodeStatus(nodes.cluster.hosts[1], nodes.cluster.mapOf(1), () -> null, () -> null);
            nodes.cluster.hosts[1].tells(status);
            var channel = PeerConnection.open(nodes.cluster.peer(1).getAddress());
            try {
                for (String method : new String[] {ClusterFounding.STEP, NodeStatus.ASK, RangePlaces.EXCHANGE, Founding.ASK,
                        NewestGroup.ASK, Replacement.IDENTIFY, Replacement.END_GROUP, Replacement.CHECK_IMAGE}) {
                    var refused = assertThrows(io.grpc.StatusRuntimeException.class,
                            () -> io.grpc.stub.ClientCalls.blockingUnaryCall(channel, io.grpc.MethodDescriptor
                                    .<byte[], byte[]>newBuilder().setType(io.grpc.MethodDescriptor.MethodType.UNARY)
                                    .setFullMethodName(method).setRequestMarshaller(marshaller)
                                    .setResponseMarshaller(marshaller).build(), io.grpc.CallOptions.DEFAULT
                                            .withDeadlineAfter(10, TimeUnit.SECONDS), new byte[] {10, 100, 1}));
                    assertTrue(refused.getStatus().getCode() != io.grpc.Status.Code.UNIMPLEMENTED
                            && refused.getStatus().getCode() != io.grpc.Status.Code.DEADLINE_EXCEEDED,
                            method + ": " + refused.getStatus());
                    assertEquals(List.of(), nodes.cluster.processStops, method);
                }
            } finally {
                channel.shutdownNow();
                status.close();
            }
        }
    }
}
