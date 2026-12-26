package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Nodes without voters that tell each other where the ranges are (ADR 0014 decision 9). */
@Timeout(60)
class RangePlacesTest {
    private static final UUID LEFT = new UUID(0, 1);
    private static final UUID RIGHT = new UUID(0, 2);
    private static final List<String> FIRST = List.of("n1", "n2", "n3");

    @TempDir
    Path directory;

    private final ByteString incarnation = PointFaultCluster.newIncarnation();
    private final Map<String, String> addresses = new HashMap<>();
    private final List<RatisPointHost> hosts = new ArrayList<>();

    @BeforeEach
    void addresses() throws IOException {
        // Each call reserves three ports at once.
        var some = PointFaultCluster.newPeers();
        var others = PointFaultCluster.newPeers();
        for (int i = 0; i < 3; i++) {
            addresses.put("n" + (i + 1), some.get(i).getAddress());
            addresses.put("n" + (i + 4), others.get(i).getAddress());
        }
    }

    @AfterEach
    void close() throws IOException {
        for (var host : hosts) {
            host.close();
        }
    }

    private KeyspaceMap map(ByteString cluster) {
        var middle = ByteString.copyFromUtf8("m");
        return new KeyspaceMap(cluster, 1, List.of(new KeyspaceMap.Range(ByteString.EMPTY, middle, LEFT, FIRST, "n1"),
                new KeyspaceMap.Range(middle, null, RIGHT, FIRST, "n2")));
    }

    private RatisPointHost open(String node, ByteString cluster) throws IOException {
        Path root = Files.createDirectories(directory.resolve(node));
        String address = addresses.get(node);
        var host = RatisPointHost.open(root, RaftPeerId.valueOf(node),
                Integer.parseInt(address.substring(address.indexOf(':') + 1)), map(cluster), properties -> {
                    properties.setInt(RatisPointHost.VOTERS_KEY, 2);
                    // Only when a test asks for it.
                    properties.setLong(RatisPointHost.PLACES_KEY, Duration.ofHours(1).toMillis());
                }, (reason, cause) -> {});
        hosts.add(host);
        return host;
    }

    private Succession step(UUID range, long number, String... nodes) {
        var voters = new ArrayList<Succession.Voter>();
        for (String node : nodes) {
            voters.add(new Succession.Voter(node, SuccessorDirectoryTest.id(node.charAt(1)), addresses.get(node)));
        }
        return new Succession(range, number == 2 ? range : new UUID(number - 1, range.getLeastSignificantBits()),
                new UUID(number, range.getLeastSignificantBits()), number, voters, nodes[0]);
    }

    @Test
    void theNewestStepReachesEveryNodeAndTheMapStaysForTheOthers() throws Exception {
        var one = open("n1", incarnation);
        var two = open("n2", incarnation);
        var four = open("n4", incarnation);
        assertEquals(new RangePlaces.Place(1, FIRST, "n1"), one.places().at(LEFT));
        assertNull(one.places().newest(LEFT));
        one.introduce(Map.of("n2", addresses.get("n2")));
        assertNull(one.places().address("n4"));

        // It only answers: what it knows comes with the answer, and what it did not know with the question.
        two.places().learn(step(LEFT, 3, "n4", "n2", "n5"));
        one.places().learn(step(LEFT, 2, "n1", "n2", "n4"));
        one.places().learn(step(RIGHT, 2, "n1", "n4", "n3"));
        exchange(one, () -> two.places().at(RIGHT).number() == 2 && one.places().at(LEFT).number() == 3);
        for (var host : List.of(one, two)) {
            assertEquals(new RangePlaces.Place(3, List.of("n4", "n2", "n5"), "n4"), host.places().at(LEFT));
            assertEquals(new RangePlaces.Place(2, List.of("n1", "n4", "n3"), "n1"), host.places().at(RIGHT));
            assertEquals(addresses.get("n5"), host.places().address("n5"));
        }

        // A step names nodes that nobody introduced. An older one changes nothing.
        exchange(one, () -> four.places().at(LEFT).number() == 3);
        assertEquals(3, four.places().newest(LEFT).number());
        four.places().learn(step(LEFT, 2, "n1", "n2", "n4"));
        assertEquals(3, four.places().newest(LEFT).number());

        // A node that starts again knows nothing until it is told, or asks.
        four.close();
        hosts.remove(four);
        var again = open("n4", incarnation);
        assertNull(again.places().newest(LEFT));
        again.introduce(addresses);
        exchange(again, () -> again.places().at(LEFT).number() == 3);
        assertEquals(3, again.places().newest(LEFT).number());
    }

    /** Once is enough, unless an answer comes later than a second. */
    private static void exchange(RatisPointHost host, java.util.function.BooleanSupplier known) throws Exception {
        for (int i = 0; i == 0 || i < 10 && !known.getAsBoolean(); i++) {
            host.places().exchange();
        }
        assertTrue(known.getAsBoolean(), "the steps arrive");
    }

    /** After some failures gRPC waits longer and longer before it connects again. One question gets through anyway. */
    @Test
    void aNodeThatWasAwayHearsTheFirstTimeAfterItIsBack() throws Exception {
        var one = open("n1", incarnation);
        one.introduce(Map.of("n2", addresses.get("n2")));
        one.places().learn(step(LEFT, 2, "n1", "n2", "n4"));
        for (long until = System.nanoTime() + 6_000_000_000L; System.nanoTime() < until;) {
            one.places().exchange();
            Thread.sleep(100);
        }
        var two = open("n2", incarnation);
        long back = System.nanoTime();
        exchange(one, () -> two.places().at(LEFT).number() == 2);
        long took = System.nanoTime() - back;
        assertTrue(took < 1_500_000_000L, "without the wait of gRPC: " + took / 1_000_000 + " ms");
    }

    /** The interval of these nodes is an hour. */
    @Test
    void whatAVoterHearsIsToldAtOnce() throws Exception {
        var one = open("n1", incarnation);
        var two = open("n2", incarnation);
        one.introduce(addresses);
        var own = new java.util.concurrent.atomic.AtomicReference<Succession>();
        try (var telling = new RangePlaces(map(incarnation), null, "n3", new RangePlaces.Own() {
            @Override
            public Succession newest(UUID range) {
                return range.equals(LEFT) ? own.get() : null;
            }

            @Override
            public boolean passes(UUID range, String from, String to) {
                return true;
            }
        }, Duration.ofSeconds(2))) {
            telling.introduce(Map.of("n2", addresses.get("n2")));
            telling.start(Duration.ofHours(1));
            // The first exchange, at the start, has passed.
            Thread.sleep(1_500);
            for (long number : new long[] {2, 3}) {
                own.set(step(LEFT, number, "n3", "n2", "n4"));
                long until = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (two.places().newest(LEFT) == null || two.places().newest(LEFT).number() < number) {
                    assertTrue(System.nanoTime() < until, "the step " + number + " is told");
                    Thread.sleep(20);
                }
            }
        }
        assertNull(one.places().newest(LEFT));
    }

    @Test
    void anotherClusterIsNotHeard() throws Exception {
        var one = open("n1", incarnation);
        var stranger = open("n2", PointFaultCluster.newIncarnation());
        stranger.places().learn(step(LEFT, 2, "n1", "n2", "n4"));
        one.places().learn(step(RIGHT, 2, "n1", "n2", "n4"));
        one.introduce(addresses);
        stranger.introduce(addresses);
        one.places().exchange();
        stranger.places().exchange();
        assertNull(one.places().newest(LEFT));
        assertNull(stranger.places().newest(RIGHT));
    }

    /** Nobody was told of the new node, so nobody tells it anything. It asks the nodes of the first voters. */
    @Test
    void aReplacementOnANewNodeAsksWhereTheRangeIs() throws Exception {
        var one = open("n1", incarnation);
        var six = open("n6", incarnation);
        var step = step(LEFT, 4, "n3", "n4", "n5");
        one.places().learn(step);
        assertThrows(Replacement.Unfinished.class, () -> six.replace(voter("n6"), step.successor(), "n4",
                Duration.ofSeconds(3)));
        assertEquals(step, six.places().newest(LEFT));
    }

    private RatisPointHost.Voter voter(String node) {
        var peers = FIRST.stream().map(first -> RaftPeer.newBuilder().setId(first).setAddress(addresses.get(first))
                .build()).toList();
        return new RatisPointHost.Voter(directory.resolve(node).resolve("left"), RaftGroup.valueOf(
                RaftGroupId.valueOf(LEFT), peers), incarnation, Ownership.of(map(incarnation), LEFT));
    }

    /** None of the first voters is left, and only a node that never had one knows it. */
    @Test
    void aFoundingAsksEveryNodeThatThisOneWasToldOf() throws Exception {
        var one = open("n1", incarnation);
        var six = open("n6", incarnation);
        six.places().learn(step(LEFT, 4, "n4", "n5", "n6"));
        one.introduce(addresses);
        var refused = assertThrows(StorageErrors.CheckFailed.class, () -> one.found(voter("n1")));
        assertTrue(refused.getMessage().contains("has gone on in the group 4"), refused.getMessage());
        assertTrue(Files.notExists(directory.resolve("n1").resolve("left")));
    }
}
