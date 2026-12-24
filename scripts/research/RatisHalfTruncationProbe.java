import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.SizeInBytes;

/**
 * What an unpatched Apache Ratis does with a closed log segment whose truncation stopped between the shortening of the
 * file and its rename (HisarDB task M1-43). It needs only the Ratis jars; the version is the one on the class path.
 *
 * <p>{@code RatisHalfTruncationProbe DIRECTORY} stops the log worker with a file that has the new name already, which
 * leaves the files of a process that died there. {@code RatisHalfTruncationProbe DIRECTORY KILLS} instead kills a
 * process that truncates all the time, and counts how often its files look like that.
 *
 * <p>Compile and run it with ratis-server, ratis-server-api, ratis-common, ratis-proto, ratis-client, ratis-metrics-api,
 * ratis-thirdparty-misc and slf4j-api on the class path. Lines that begin with RESULT are the output.
 */
public final class RatisHalfTruncationProbe {
    private static final ByteString DATA = ByteString.copyFrom(new byte[10_000]);

    public static void main(String[] arguments) throws Exception {
        var directory = Path.of(arguments[0]);
        if (arguments.length == 1) {
            stopped(directory);
        } else if (arguments[1].equals("child")) {
            child(directory);
        } else {
            kills(directory, Integer.parseInt(arguments[1]));
        }
    }

    private static void stopped(Path directory) throws Exception {
        for (boolean renamed : List.of(true, false)) {
            System.out.println("RESULT --- " + (renamed ? "control: the segment then gets its new name by hand"
                    : "the segment keeps its old name"));
            stopped(directory.resolve(renamed ? "control" : "stopped"), renamed);
        }
    }

    private static void stopped(Path directory, boolean renamed) throws Exception {
        for (String then : List.of("read", "truncate", "delete")) {
            var raft = directory.resolve(then);
            halfTruncated(raft);
            if (renamed) {
                Files.move(raft.resolve("current/log_5-9"), raft.resolve("current/log_5-6"));
            }
            System.out.println("RESULT files after the stop: " + files(raft));
            try (var storage = storage(raft, RaftStorage.StartupOption.RECOVER);
                    var log = log(storage, new BaseStateMachine())) {
                System.out.println("RESULT the log opens, last entry " + log.getLastEntryTermIndex() + ", " + files(raft));
                if (then.equals("read")) {
                    // A segment for each entry, so that the short one leaves the cache at the next start (it keeps 6).
                    attempt("append", () -> {
                        for (long index = 7; index < 20; index++) {
                            log.appendEntry(entry(index, index)).get(10, TimeUnit.SECONDS);
                        }
                    });
                } else {
                    attempt(then, () -> step(then, log));
                }
            } catch (Throwable refused) {
                System.out.println("RESULT the log does not open: " + message(refused));
            }
            attempt("the next open after " + then, () -> {
                // The same requests again after a restart: does the state heal?
                try (var storage = storage(raft, RaftStorage.StartupOption.RECOVER);
                        var log = log(storage, new BaseStateMachine())) {
                    System.out.println("RESULT last entry at the next open: " + log.getLastEntryTermIndex());
                    step(then, log);
                }
            });
        }
    }

    private static void step(String then, SegmentedRaftLog log) throws Exception {
        switch (then) {
            // What the server does to apply an entry after a restart, and to send it to a follower.
            case "read" -> log.get(5);
            // A new leader replaces an entry in the short segment, or all of it.
            case "truncate" -> append(log, entry(6, 9));
            default -> append(log, entry(5, 9));
        }
    }

    private static void append(SegmentedRaftLog log, LogEntryProto entry) throws Exception {
        // Nothing is written if the log has the entry already.
        for (var write : log.append(List.of(entry))) {
            write.get(5, TimeUnit.SECONDS);
        }
    }

    /** Closed segments 0-4 and 5-9 and an open one from 10; then an entry of a new leader replaces the one at 7. */
    private static void halfTruncated(Path raft) throws Exception {
        try (var storage = storage(raft, RaftStorage.StartupOption.FORMAT);
                var log = log(storage, new BaseStateMachine())) {
            for (long index = 0; index <= 14; index++) {
                log.appendEntry(entry(index, 1 + index / 5)).get(10, TimeUnit.SECONDS);
            }
        }
        var obstacle = raft.resolve("current/log_5-6");
        try (var storage = storage(raft, RaftStorage.StartupOption.RECOVER); var log = log(storage, new BaseStateMachine())) {
            Files.createFile(obstacle);
            var segment = raft.resolve("current/log_5-9");
            long whole = Files.size(segment);
            log.append(List.of(entry(7, 9)));
            for (int wait = 0; Files.size(segment) == whole; wait++) {
                if (wait == 1_000) {
                    throw new IllegalStateException("The worker did not shorten the segment");
                }
                Thread.sleep(10);
            }
            // The worker finds the new name taken and ends.
            Thread.sleep(200);
        }
        Files.delete(obstacle);
    }

    private static void kills(Path directory, int kills) throws Exception {
        int half = 0;
        for (int kill = 0; kill < kills; kill++) {
            var raft = directory.resolve("kill-" + kill);
            var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                    System.getProperty("java.class.path"), RatisHalfTruncationProbe.class.getName(), raft.toString(),
                    "child").redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            var ready = raft.resolveSibling(raft.getFileName() + ".ready");
            while (!Files.exists(ready) && process.isAlive()) {
                Thread.sleep(5);
            }
            Thread.sleep(200 + (long) (Math.random() * 300));
            process.destroyForcibly().waitFor();
            for (var file : files(raft)) {
                var name = file.split(":")[0];
                if (name.matches("log_\\d+-\\d+")) {
                    var bounds = name.substring(4).split("-");
                    long entries = Long.parseLong(bounds[1]) - Long.parseLong(bounds[0]) + 1;
                    if (Long.parseLong(file.split(":")[1]) < entries * DATA.size()) {
                        half++;
                        System.out.println("RESULT kill " + kill + " left " + files(raft));
                        attempt("the open after kill " + kill, () -> {
                            try (var storage = storage(raft, RaftStorage.StartupOption.RECOVER);
                                    var log = log(storage, new BaseStateMachine())) {
                                System.out.println("RESULT opens with last entry " + log.getLastEntryTermIndex());
                                log.get(log.getLastEntryTermIndex().getIndex());
                            }
                        });
                    }
                }
            }
        }
        System.out.println("RESULT " + half + " of " + kills + " kills left a closed segment with too few entries");
    }

    /** Closes a segment of five entries with each term and lets the next term replace its last three. */
    private static void child(Path raft) throws Exception {
        try (var storage = storage(raft, RaftStorage.StartupOption.FORMAT);
                var log = log(storage, new BaseStateMachine())) {
            Files.createFile(raft.resolveSibling(raft.getFileName() + ".ready"));
            long next = 0;
            for (long term = 1;; term++) {
                for (int count = 0; count < 5; count++) {
                    log.append(List.of(entry(next++, term))).getLast().get(10, TimeUnit.SECONDS);
                }
                log.append(List.of(entry(next, ++term))).getLast().get(10, TimeUnit.SECONDS);
                next -= 3;
                log.append(List.of(entry(next++, ++term))).getLast().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private interface Step {
        void run() throws Exception;
    }

    private static void attempt(String name, Step step) {
        try {
            step.run();
            System.out.println("RESULT " + name + ": ok");
        } catch (Throwable failure) {
            System.out.println("RESULT " + name + ": FAILED " + message(failure));
        }
    }

    private static String message(Throwable failure) {
        var text = new StringBuilder(failure.toString());
        for (var cause = failure.getCause(); cause != null; cause = cause.getCause()) {
            text.append(" <- ").append(cause);
        }
        return text.toString().replaceAll("\\s+", " ");
    }

    private static List<String> files(Path raft) throws Exception {
        try (var files = Files.list(raft.resolve("current"))) {
            return files.filter(file -> file.getFileName().toString().startsWith("log_")).sorted()
                    .map(file -> file.getFileName() + ":" + file.toFile().length()).toList();
        }
    }

    private static LogEntryProto entry(long index, long term) {
        return LogEntryProto.newBuilder().setTerm(term).setIndex(index)
                .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(DATA)).build();
    }

    private static RaftStorage storage(Path raft, RaftStorage.StartupOption option) throws Exception {
        var storage = RaftStorage.newBuilder().setDirectory(raft.toFile()).setOption(option)
                .setStorageFreeSpaceMin(SizeInBytes.ONE_MB).build();
        storage.initialize();
        return storage;
    }

    private static SegmentedRaftLog log(RaftStorage storage, BaseStateMachine machine) throws Exception {
        var server = (RaftServer.Division) Proxy.newProxyInstance(RatisHalfTruncationProbe.class.getClassLoader(),
                new Class<?>[] {RaftServer.Division.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "getStateMachine" -> machine;
                    case "getId" -> RaftPeerId.valueOf("test");
                    case "close" -> {
                        // The log worker closes its server after an unexpected exception.
                        System.out.println("RESULT the log worker closes the server");
                        yield null;
                    }
                    default -> throw new UnsupportedOperationException(method.toString());
                });
        var log = SegmentedRaftLog.newBuilder()
                .setMemberId(RaftGroupMemberId.valueOf(RaftPeerId.valueOf("test"), RaftGroupId.randomId()))
                .setNotifyTruncatedLogEntry(entry -> {}).setGetTransactionContext((entry, create) -> null)
                .setSubmitUpdateCommitEvent(() -> {}).setStateMachine(machine).setStorage(storage)
                .setSnapshotIndexSupplier(() -> -1).setProperties(new RaftProperties()).setServer(server).build();
        log.open(-1, null);
        return log;
    }
}
