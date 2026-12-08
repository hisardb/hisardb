package io.github.sefamertkaya.hisardb.point;

import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.NOW;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.get;
import static io.github.sefamertkaya.hisardb.point.PointFaultCluster.uuidV7;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.ratis.proto.RaftProtos.RaftGroupProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.util.ProtoUtils;

/**
 * Research harness for M1-05: does a build restart a three-voter group from the data another build left behind?
 *
 * <p>{@code create DIR} starts three child voters with the purging and install profile, writes 200 keys, publishes a
 * checkpoint on every voter (Ratis takes a snapshot at the base and purges the log before it), writes 100 more keys
 * into the retained log, waits until every voter applied them, stops all voters in order and records the group in
 * {@code DIR/manifest.properties}. {@code verify DIR} restarts the same voters from those directories, requires each to
 * restore from its published base, reads every key through a committed read, writes 50 more keys, waits until every
 * voter applied them, stops the voters and requires equal stores holding the expected values. It prints
 * {@code COMPATIBLE} or throws.
 *
 * <p>Run each phase with the test classpath of the build under test, for example:
 *
 * <pre>
 * mvn -B -o -q -pl server -am test-compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
 * java --enable-native-access=ALL-UNNAMED \
 *     -cp server/target/test-classes:server/target/classes:"$(cat /tmp/cp.txt)" \
 *     io.github.sefamertkaya.hisardb.point.PointRestartCompatibilityProbe create /tmp/compat
 * </pre>
 *
 * <p>Not a test: it does not run in the Maven build. See docs/research/2026-12-08-ratis-skipped-append.md.
 */
public final class PointRestartCompatibilityProbe {
    private static final HexFormat HEX = HexFormat.of();
    private static final ByteString PROBE_KEY = ByteString.copyFromUtf8("probe");
    private static final int VOTERS = 3;

    private PointRestartCompatibilityProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[1]).toAbsolutePath();
        switch (args[0]) {
            case "create" -> create(directory);
            case "verify" -> verify(directory);
            default -> throw new IllegalArgumentException("Use create or verify");
        }
        // Child voters are stopped; exit even if a non-daemon thread of the parent's channels lingers.
        System.exit(0);
    }

    private static void create(Path directory) throws Exception {
        Files.createDirectories(directory);
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), PointFaultCluster.newPeers());
        var incarnation = PointFaultCluster.newIncarnation();
        var voters = start(directory, group, incarnation, false, "create");
        try {
            for (var voter : voters) {
                voter.requestBootstrap();
            }
            int leader = awaitLeader(voters);
            write(voters.get(leader), incarnation, 0, 200);
            long bases = 0;
            for (var voter : voters) {
                voter.requestCheckpoint();
                String result = voter.awaitCheckpointResult();
                if (!result.startsWith("OK ")) {
                    throw new IllegalStateException("A checkpoint was not published: " + result);
                }
                bases = Math.max(bases, Long.parseLong(result.substring(3)));
            }
            write(voters.get(awaitLeader(voters)), incarnation, 200, 300);
            long committed = awaitAllApplied(voters);
            System.out.println("created: highest base " + bases + ", committed " + committed);
        } finally {
            stop(voters);
        }
        var manifest = new Properties();
        manifest.setProperty("group", Base64.getEncoder().encodeToString(
                ProtoUtils.toRaftGroupProtoBuilder(group).build().toByteArray()));
        manifest.setProperty("incarnation", HEX.formatHex(incarnation.toByteArray()));
        try (var out = Files.newBufferedWriter(directory.resolve("manifest.properties"))) {
            manifest.store(out, "PointRestartCompatibilityProbe");
        }
    }

    private static void verify(Path directory) throws Exception {
        var manifest = new Properties();
        try (var in = Files.newBufferedReader(directory.resolve("manifest.properties"))) {
            manifest.load(in);
        }
        var group = ProtoUtils.toRaftGroup(RaftGroupProto.parseFrom(
                Base64.getDecoder().decode(manifest.getProperty("group"))));
        var incarnation = ByteString.copyFrom(HEX.parseHex(manifest.getProperty("incarnation")));
        var voters = start(directory, group, incarnation, true, "verify");
        List<Map<String, Map<String, String>>> states = new ArrayList<>();
        try {
            for (int slot = 0; slot < VOTERS; slot++) {
                var restored = voters.get(slot).restoredFrom();
                if (restored.isEmpty()) {
                    throw new IllegalStateException("voter " + slot + " replayed from genesis, not from its base");
                }
                System.out.println("voter " + slot + " restored from base " + restored.getAsLong());
            }
            var leader = voters.get(awaitLeader(voters));
            for (int key = 0; key < 300; key++) {
                var answer = leader.stub().withDeadlineAfter(20, TimeUnit.SECONDS).get(get(key(key)));
                if (!answer.hasValue() || !answer.getValue().equals(value(key))) {
                    throw new IllegalStateException("key " + key + " reads " + answer);
                }
            }
            write(voters.get(awaitLeader(voters)), incarnation, 300, 350);
            long committed = awaitAllApplied(voters);
            System.out.println("verified 300 keys, wrote 50 more, committed " + committed);
        } finally {
            stop(voters);
        }
        var expected = new TreeMap<String, String>();
        for (int key = 0; key < 350; key++) {
            expected.put(HEX.formatHex(key(key).toByteArray()), HEX.formatHex(value(key).toByteArray()));
        }
        for (int slot = 0; slot < VOTERS; slot++) {
            states.add(dump(newestGeneration(voterPath(directory, group, slot))));
        }
        for (int slot = 0; slot < VOTERS; slot++) {
            if (!states.get(slot).equals(states.getFirst())) {
                throw new IllegalStateException("voter " + slot + " differs from voter 0");
            }
        }
        if (!expected.equals(states.getFirst().get("values"))) {
            throw new IllegalStateException("the stores do not hold the 350 written values");
        }
        System.out.println("COMPATIBLE: three equal stores with 350 values");
    }

    private static List<PointVoterProcess> start(Path directory, RaftGroup group, ByteString incarnation,
            boolean recover, String phase) throws Exception {
        var voters = new ArrayList<PointVoterProcess>();
        for (int slot = 0; slot < VOTERS; slot++) {
            voters.add(PointVoterProcess.start(voterPath(directory, group, slot),
                    directory.resolve(phase + "-control-" + slot), id(group, slot), group, incarnation, recover,
                    PointVoterProcess.Cut.NONE, ByteString.EMPTY, PointVoterProcess.Options.INSTALLING));
        }
        for (var voter : voters) {
            voter.awaitReady();
        }
        return voters;
    }

    private static void stop(List<PointVoterProcess> voters) throws Exception {
        for (var voter : voters) {
            if (voter.isAlive()) {
                voter.stopGracefully();
            }
        }
        for (var voter : voters) {
            voter.close();
        }
    }

    private static org.apache.ratis.protocol.RaftPeerId id(RaftGroup group, int slot) {
        return org.apache.ratis.protocol.RaftPeerId.valueOf("point-" + slot);
    }

    private static Path voterPath(Path directory, RaftGroup group, int slot) {
        return directory.resolve(id(group, slot).toString());
    }

    private static int awaitLeader(List<PointVoterProcess> voters) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < voters.size(); slot++) {
                if (voters.get(slot).answersCommittedRead(get(PROBE_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        throw new IllegalStateException("No voter answered a committed read");
    }

    private static long awaitAllApplied(List<PointVoterProcess> voters) throws Exception {
        long committed = voters.get(awaitLeader(voters)).sampleProgress().committed();
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        for (var voter : voters) {
            while (voter.sampleProgress().applied() < committed) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("A voter never applied " + committed + ": " + voter.describe());
                }
                TimeUnit.MILLISECONDS.sleep(50);
            }
        }
        return committed;
    }

    private static void write(PointVoterProcess leader, ByteString incarnation, int from, int to) {
        var stub = leader.stub();
        for (int key = from; key < to; key++) {
            var request = PutRequest.newBuilder().setKey(key(key)).setValue(value(key))
                    .setClusterIncarnation(incarnation).setMutationId(uuidV7(NOW, key)).build();
            if (!PutResponse.getDefaultInstance().equals(stub.withDeadlineAfter(20, TimeUnit.SECONDS).put(request))) {
                throw new IllegalStateException("Put of key " + key + " failed");
            }
        }
    }

    private static ByteString key(int key) {
        return ByteString.copyFromUtf8("compat-" + key);
    }

    private static ByteString value(int key) {
        return ByteString.copyFrom(ByteBuffer.allocate(64).putInt(key).putInt(~key).array());
    }

    private static Path newestGeneration(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            var all = entries.filter(path -> path.getFileName().toString().equals("points")
                    || path.getFileName().toString().startsWith("points-replay-")).toList();
            Path newest = all.getFirst();
            for (Path candidate : all) {
                if (Files.getLastModifiedTime(candidate).compareTo(Files.getLastModifiedTime(newest)) > 0) {
                    newest = candidate;
                }
            }
            return newest;
        }
    }

    private static Map<String, Map<String, String>> dump(Path store) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        PointStoreInspection.readStore(store, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HEX.formatHex(iterator.key()), HEX.formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                if (names[i].equals("default")) {
                    // Term and index differ by voter, because each applied its own metadata entries.
                    var marker = ByteBuffer.wrap(HEX.parseHex(entries.get(PointStoreInspection.hex("point-state"))));
                    marker.getInt();
                    marker.position(marker.position() + PointCommand.IDENTITY_BYTES);
                    marker.getLong();
                    marker.getLong();
                    result.put("marker", new TreeMap<>(Map.of("watermark", Long.toString(marker.getLong()),
                            "retries", Long.toString(marker.getInt()))));
                } else {
                    result.put(names[i], entries);
                }
            }
        });
        return result;
    }
}
