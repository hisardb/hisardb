package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RaftGroupProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.apache.ratis.util.ProtoUtils;

/** Runs one real voter in an independently killable JVM for process crash tests. */
final class PointVoterProcess implements AutoCloseable {
    enum Cut { NONE, BEFORE_COMMIT, BEFORE_BATCH, BEFORE_REPLY }

    /** The reserve and the headroom of every voter process: the provisional sizes before M1-03e2. */
    static final long TEST_VOLUME_RESERVE_BYTES = 64L << 20;

    /**
     * Extra behavior of a child voter. {@code publisherCut} holds the checkpoint publication at that cut point once
     * the parent arms it. {@code purging} shrinks log segments and purges as soon as a base is published.
     * {@code installing} adds the follower install and checkpoint transfer switches to the purging profile, also on
     * restart, and lets the parent hold an install at a step.
     */
    record Options(CheckpointPublisher.Cut publisherCut, boolean purging, boolean installing, String properties) {
        static final Options NONE = new Options(null, false, false);
        static final Options INSTALLING = new Options(null, true, true);

        Options(CheckpointPublisher.Cut publisherCut, boolean purging) {
            this(publisherCut, purging, false);
        }

        Options(CheckpointPublisher.Cut publisherCut, boolean purging, boolean installing) {
            this(publisherCut, purging, installing, "");
        }

        /** These options with one more Ratis property, applied last, also on restart. */
        Options with(String key, Object value) {
            String entry = key + "=" + value;
            if (entry.contains(",") || key.contains("=")) {
                throw new IllegalArgumentException("Invalid property " + entry);
            }
            return new Options(publisherCut, purging, installing, properties.isEmpty() ? entry
                    : properties + "," + entry);
        }
    }

    record Progress(long flushed, long committed, long applied, boolean leader, long term) {}

    // The before-commit log-worker hook has an index but no term.
    record CutPoint(long term, long index, long flushed, long committed, long applied) {}

    private static final HexFormat HEX = HexFormat.of();
    private static final Duration CONTROL_TIMEOUT = Duration.ofSeconds(20);
    // A research probe may run longer (M1-11): it sets this property, and the parent passes it on to each child.
    static final String WATCHDOG_PROPERTY = "hisardb.probe.child-watchdog-seconds";
    private static final Duration CHILD_WATCHDOG = Duration.ofSeconds(Long.getLong(WATCHDOG_PROPERTY, 180));
    private static final Duration INSTALL_TIMEOUT = Duration.ofSeconds(90);

    private int slowers;
    private final Path control;
    private final Path console;
    private final Process process;
    private ManagedChannel channel;

    private PointVoterProcess(Path control, Path console, Process process) {
        this.control = control;
        this.console = console;
        this.process = process;
    }

    static PointVoterProcess start(Path voterDirectory, Path controlDirectory, RaftPeerId id,
            RaftGroup group, ByteString incarnation, boolean recover, Cut cut, ByteString key) throws IOException {
        return start(voterDirectory, controlDirectory, id, group, incarnation, recover, cut, key, Options.NONE);
    }

    static PointVoterProcess start(Path voterDirectory, Path controlDirectory, RaftPeerId id,
            RaftGroup group, ByteString incarnation, boolean recover, Cut cut, ByteString key, Options options)
            throws IOException {
        return start(voterDirectory, controlDirectory, id, group, incarnation, recover, cut, key, options, List.of());
    }

    /** The system time at which the children's clocks show {@link PointFaultCluster#NOW}; without it they stand still. */
    static final String CLOCK_ORIGIN_PROPERTY = "hisardb.child.clock-origin-ms";
    /** How far a running child clock may be off, in both directions. */
    static final long CLOCK_SKEW_MILLIS = 1_500;

    /** A library that Linux loads into every child before its own, to put a fault below the JVM. */
    static final String PRELOAD_PROPERTY = "hisardb.child.preload";

    /** Like the variant above, with extra options for the child JVM, such as a heap limit. */
    static PointVoterProcess start(Path voterDirectory, Path controlDirectory, RaftPeerId id,
            RaftGroup group, ByteString incarnation, boolean recover, Cut cut, ByteString key, Options options,
            List<String> jvmOptions) throws IOException {
        if (recover && options.publisherCut() != null) {
            throw new IllegalArgumentException("A replay process does not inject a publication cut");
        }
        if (recover && cut != Cut.NONE) {
            throw new IllegalArgumentException("A replay process does not inject a cut");
        }
        if (cut != Cut.NONE && key.isEmpty()) {
            throw new IllegalArgumentException("A crash cut requires a target key");
        }
        Path control = Files.createDirectory(controlDirectory.toAbsolutePath());
        Path console = control.resolve("console.log");
        Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        String groupProto = Base64.getEncoder().encodeToString(ProtoUtils.toRaftGroupProtoBuilder(group)
                .build().toByteArray());
        var command = new java.util.ArrayList<String>();
        command.add(java.toString());
        command.add("--enable-native-access=ALL-UNNAMED");
        command.add("-D" + WATCHDOG_PROPERTY + "=" + CHILD_WATCHDOG.toSeconds());
        // Ratis and the node log at INFO to the console (ChildLogProvider); the test JVM itself stays silent.
        command.add("-D" + io.github.hisardb.testlog.ChildLogProvider.LEVEL_PROPERTY + "=INFO");
        // After the default watchdog, so that an option may override it: the last definition wins.
        command.addAll(jvmOptions);
        command.addAll(List.of("-cp", classpath, Child.class.getName(), voterDirectory.toAbsolutePath().toString(),
                control.toString(), HEX.formatHex(id.toByteString().toByteArray()), groupProto,
                HEX.formatHex(incarnation.toByteArray()), Boolean.toString(recover), cut.name(),
                HEX.formatHex(key.toByteArray()),
                options.publisherCut() == null ? "NONE" : options.publisherCut().name(),
                Boolean.toString(options.purging()), Boolean.toString(options.installing()),
                options.properties().isEmpty() ? "-" : options.properties()));
        var builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(console.toFile());
        if (DiskFaultDevice.meetsTheRule(voterDirectory.toAbsolutePath())) {
            // The other voters are on the disk of the machine, which a voter refuses (ADR 0006, M2-10).
            builder.environment().remove(VolumeCheck.OFF_VARIABLE);
        }
        String preload = System.getProperty(PRELOAD_PROPERTY);
        if (preload != null) {
            builder.environment().put("LD_PRELOAD", preload);
        }
        return new PointVoterProcess(control, console, builder.start());
    }

    void awaitReady() throws IOException, InterruptedException {
        awaitReady(CONTROL_TIMEOUT);
    }

    /** Like {@link #awaitReady()}, for a restart that restores a large store (research probes). */
    void awaitReady(Duration timeout) throws IOException, InterruptedException {
        int port = Integer.parseInt(awaitFile("ready", timeout));
        if (channel == null) {
            channel = ManagedChannelBuilder.forAddress(InetAddress.getLoopbackAddress().getHostAddress(), port)
                    .disableRetry().usePlaintext().build();
        }
    }

    PointServiceGrpc.PointServiceBlockingStub stub() {
        ensureChannel();
        return PointServiceGrpc.newBlockingStub(channel);
    }

    /**
     * Whether this voter answers a committed read within 500 ms, the probe that finds a serving leader. A voter that is
     * not serving answers UNAVAILABLE or times out. A voter that is not running answers nothing: the test may have
     * killed it, and a call on its still-open channel can fail with UNKNOWN ("channel closed") before the channel sees
     * the connection close. Any other failure of a running voter is thrown.
     */
    boolean answersCommittedRead(GetRequest probe) throws InterruptedException {
        if (!process.isAlive()) {
            return false;
        }
        try {
            stub().withDeadlineAfter(500, TimeUnit.MILLISECONDS).get(probe);
            return true;
        } catch (StatusRuntimeException failed) {
            return switch (failed.getStatus().getCode()) {
                case UNAVAILABLE, DEADLINE_EXCEEDED -> false;
                default -> {
                    if (process.waitFor(200, TimeUnit.MILLISECONDS)) {
                        yield false;
                    }
                    throw failed;
                }
            };
        }
    }

    PointServiceGrpc.PointServiceFutureStub futureStub() {
        ensureChannel();
        return PointServiceGrpc.newFutureStub(channel);
    }

    CutPoint awaitCut() throws IOException, InterruptedException {
        String[] values = awaitFile("cut").split(" ");
        return new CutPoint(Long.parseLong(values[0]), Long.parseLong(values[1]), Long.parseLong(values[2]),
                Long.parseLong(values[3]), Long.parseLong(values[4]));
    }

    /** The child's last published Raft state (at most about a second old), or why it is not available. */
    String raftState() {
        try {
            return Files.readString(control.resolve("raft-state"));
        } catch (IOException | RuntimeException unavailable) {
            return "(no Raft state: " + unavailable + ")";
        }
    }

    /**
     * Copies the child's console to {@code target/child-consoles} under {@code label}, so that CI keeps it with the
     * test reports, and returns the copy. A failing test calls it before the temporary directory is removed.
     */
    Path keepConsole(String label) {
        try {
            Path kept = Path.of(System.getProperty("basedir", ".")).resolve("target").resolve("child-consoles");
            Files.createDirectories(kept);
            Path copy = kept.resolve(label.replaceAll("[^A-Za-z0-9._-]", "_") + "-" + control.getFileName() + ".log");
            Files.copy(console, copy, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            return copy;
        } catch (IOException | RuntimeException failed) {
            System.out.println("Could not keep the console " + console + ": " + failed);
            return console;
        }
    }

    Progress progress() throws IOException {
        return parseProgress(Files.readString(control.resolve("progress")));
    }

    Progress sampleProgress() throws IOException, InterruptedException {
        Files.deleteIfExists(control.resolve("sampled-progress"));
        Files.createFile(control.resolve("sample-progress"));
        return parseProgress(awaitFile("sampled-progress"));
    }

    private static Progress parseProgress(String encoded) {
        String[] values = encoded.split(" ");
        return new Progress(Long.parseLong(values[0]), Long.parseLong(values[1]), Long.parseLong(values[2]),
                Boolean.parseBoolean(values[3]), Long.parseLong(values[4]));
    }

    void requestBootstrap() throws IOException {
        Files.writeString(control.resolve("bootstrap-requested"), "");
    }

    /** The index of the base this process restored its store from at start, or empty when it replayed from genesis. */
    java.util.OptionalLong restoredFrom() throws IOException, InterruptedException {
        String value = awaitFile("restored");
        return value.equals("NONE") ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(Long.parseLong(value));
    }

    /** The usable bytes the child saw at its restart reserve check, and the wall-clock time of that check. */
    record RestartCheck(long usableBytes, long atMillis) {}

    /** The restart reserve check of this start; fails if the child ran none (a first start, or no reserve). */
    RestartCheck restartCheck() throws IOException, InterruptedException {
        String value = awaitFile("restart-check");
        if (value.equals("NONE")) {
            throw new AssertionError("the voter ran no restart reserve check");
        }
        String[] parts = value.split(" ");
        return new RestartCheck(Long.parseLong(parts[0]), Long.parseLong(parts[1]));
    }

    /**
     * Asks the child to stop its store's background flushes and compactions and to switch the memtable of its values
     * family, so that the closed WAL file stays unsynced until the process ends (ADR 0010 acceptance test 2). Returns
     * the number of WAL files after the switch. The child takes no checkpoint afterwards: its flush would wait forever.
     */
    int switchStoreMemtableWithoutFlush() throws IOException, InterruptedException {
        Files.deleteIfExists(control.resolve("store-switch"));
        Files.writeString(control.resolve("store-switch-requested"), "");
        String result = awaitFile("store-switch");
        if (!result.startsWith("OK ")) {
            throw new IOException("The child could not switch its memtable: " + result);
        }
        return Integer.parseInt(result.substring(3).strip());
    }

    /** Asks the child to take a local checkpoint on its own thread. */
    void requestCheckpoint() throws IOException {
        Files.deleteIfExists(control.resolve("checkpoint-result"));
        Files.writeString(control.resolve("checkpoint-requested"), "");
    }

    /** The outcome of the requested checkpoint: {@code OK <index>}, {@code EMPTY} or {@code FAILED <message>}. */
    String awaitCheckpointResult() throws IOException, InterruptedException {
        return awaitFile("checkpoint-result");
    }

    String awaitCheckpointResult(Duration timeout) throws IOException, InterruptedException {
        return awaitFile("checkpoint-result", timeout);
    }

    void armPublisherCut() throws IOException {
        Files.writeString(control.resolve("publisher-armed"), "");
    }

    /** Arms a hold at a local cut in a child started without a fixed publisher cut. */
    void armLocalCut(LocalCheckpoints.Cut cut) throws IOException {
        Files.writeString(control.resolve("publisher-armed"), cut.name());
    }

    /** Waits until the child holds a checkpoint at the cut it was armed with, and returns that cut's name. */
    String awaitCutName() throws IOException, InterruptedException {
        return awaitFile("publisher-cut", INSTALL_TIMEOUT);
    }

    /** Arms a hold at {@code cut} in a child started without a fixed publisher cut. */
    void armPublisherCut(CheckpointPublisher.Cut cut) throws IOException {
        Files.writeString(control.resolve("publisher-armed"), cut.name());
    }

    /** Holds the child's next install at {@code step} (children started with {@code installing}). */
    void armInstallStep(FollowerInstall.Step step) throws IOException {
        publish(control, "install-step", step.name());
    }

    /** Like {@link #armInstallStep} for a child whose earlier hold was released; a null step holds nothing. */
    void rearmInstallStep(FollowerInstall.Step step) throws IOException {
        Files.deleteIfExists(control.resolve("install-step"));
        Files.deleteIfExists(control.resolve("install-step-reached"));
        Files.deleteIfExists(control.resolve("install-release"));
        if (step != null) {
            armInstallStep(step);
        }
    }

    boolean heldAtInstallStep() {
        return Files.exists(control.resolve("install-step-reached")) && !Files.exists(control.resolve("install-release"));
    }

    FollowerInstall.Step awaitInstallStep() throws IOException, InterruptedException {
        return FollowerInstall.Step.valueOf(awaitFile("install-step-reached", INSTALL_TIMEOUT));
    }

    /** Lets an install held at its armed step continue. */
    void releaseInstallStep() throws IOException {
        Files.writeString(control.resolve("install-release"), "");
    }

    /**
     * Makes every sync of the Raft log and every vote of this child take {@code extra} longer, until
     * {@link #endSlowSyncs} (M1-38).
     */
    synchronized void slowSyncs(Duration extra) throws IOException {
        publish(control, "slow-sync", Long.toString(extra.toMillis()));
        slowers++;
    }

    /** Ends one {@link #slowSyncs}; the syncs stay slow until each has ended. */
    synchronized void endSlowSyncs() throws IOException {
        if (--slowers == 0) {
            Files.deleteIfExists(control.resolve("slow-sync"));
        }
    }

    /** Work of this child's node that {@link #hang} keeps from returning (M1-40). */
    enum Hang {
        /** The next apply of a Put, under the state machine's monitor. */
        APPLY,
        /** The next flush of the Raft log. */
        LOG,
        /** The next checkpoint capture, at its WAL sync under the store's monitor. */
        CAPTURE,
        /** The state machine's monitor, taken at once by a thread that does nothing else. */
        ADMISSION
    }

    /**
     * Keeps {@code work} from returning until {@link #endHang} (children that did not recover). Returns once the lock is
     * taken for {@link Hang#ADMISSION}; the other work hangs when it runs next.
     */
    void hang(Hang work) throws IOException, InterruptedException {
        Files.deleteIfExists(control.resolve("lock-held"));
        publish(control, "hang-" + work, "");
        if (work == Hang.ADMISSION) {
            awaitFile("lock-held");
        }
    }

    void endHang(Hang work) throws IOException {
        Files.delete(control.resolve("hang-" + work));
    }

    /** Asks the child for an orderly stop and does not wait for it. */
    void requestStop() throws IOException {
        Files.writeString(control.resolve("stop"), "");
    }

    /** Whether this child refused a message of a peer since the last call. */
    boolean refusedMessage() throws IOException {
        return Files.deleteIfExists(control.resolve("refused-message"));
    }

    /** How many syncs and votes this child slowed down. */
    long slowedSyncs() throws IOException {
        Path log = control.resolve("slowed-syncs");
        return Files.exists(log) ? Files.size(log) : 0;
    }

    /** The install steps this child passed, in order (children started with {@code installing}). */
    List<String> installSteps() throws IOException {
        Path log = control.resolve("install-steps");
        return Files.exists(log) ? Files.readAllLines(log) : List.of();
    }

    /** Holds the child's next leader handover at {@code step} (ADR 0009, M1-15). */
    void armHandoverStep(LeaderHandover.Step step) throws IOException {
        publish(control, "handover-step", step.name());
    }

    LeaderHandover.Step awaitHandoverStep() throws IOException, InterruptedException {
        return LeaderHandover.Step.valueOf(awaitFile("handover-step-reached", INSTALL_TIMEOUT));
    }

    /** Holds the next chunk that this child serves as a checkpoint transfer source. */
    void holdNextTransferChunk() throws IOException {
        Files.writeString(control.resolve("transfer-hold"), "");
    }

    /** Waits until this child holds a transfer chunk and returns {@code <file> <offset>}. */
    String awaitTransferHeld() throws IOException, InterruptedException {
        return awaitFile("transfer-held", INSTALL_TIMEOUT);
    }

    /** Waits for the child to end on its own and returns its status and console. */
    record Exit(int status, String console) {}

    Exit awaitExit(Duration timeout) throws IOException, InterruptedException {
        if (!process.waitFor(timeout.toNanos(), TimeUnit.NANOSECONDS)) {
            throw new IOException("Child voter kept running. " + describeFailure());
        }
        return new Exit(process.exitValue(), Files.readString(console));
    }

    /** Everything the child wrote to its console so far. */
    String console() throws IOException {
        return Files.readString(console);
    }

    boolean isAlive() {
        return process.isAlive();
    }

    /**
     * Whether the child exited before reaching the ready state, with its console, for a refused restart. One that did
     * not is killed, but a process that waits for a device ends only once that answers.
     */
    String awaitExitBeforeReady() throws IOException, InterruptedException {
        if (!process.waitFor(CONTROL_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)) {
            process.destroyForcibly();
            throw new IOException("Child voter kept running. Console: " + console);
        }
        if (Files.exists(control.resolve("ready"))) {
            throw new IOException("Child voter became ready before it exited. Console: " + console);
        }
        return Files.readString(console);
    }

    /** Waits until the child holds a checkpoint publication at its cut point. */
    CheckpointPublisher.Cut awaitPublisherCut() throws IOException, InterruptedException {
        return CheckpointPublisher.Cut.valueOf(awaitFile("publisher-cut", INSTALL_TIMEOUT));
    }

    void armCut() throws IOException {
        Files.writeString(control.resolve("armed"), "");
    }

    void isolateInbound() throws IOException {
        Files.writeString(control.resolve("isolate"), "");
    }

    void blockSender(RaftPeerId sender) throws IOException {
        Files.writeString(control.resolve(senderFile(sender)), "");
    }

    /** Refuses AppendEntries from every peer and keeps answering vote requests, until {@link #healInbound}. */
    void blockAppends() throws IOException {
        Files.writeString(control.resolve(BLOCK_APPENDS), "");
    }

    void healInbound() throws IOException {
        Files.deleteIfExists(control.resolve("isolate"));
        try (var entries = Files.newDirectoryStream(control, "block-*")) {
            for (Path entry : entries) {
                Files.deleteIfExists(entry);
            }
        }
    }

    /** {@link #describe}, with the console kept for CI ({@link #keepConsole}): for a failure. */
    String describeFailure() {
        return "kept=" + keepConsole("failed") + " " + describe();
    }

    /** What a failing test needs to tell a crashed child from a slow one. */
    String describe() {
        String tail;
        try (var lines = Files.lines(console)) {
            var all = lines.toList();
            tail = String.join("\n", all.subList(Math.max(0, all.size() - 40), all.size()));
        } catch (IOException | RuntimeException unreadable) {
            tail = "(console unreadable: " + unreadable + ")";
        }
        return "alive=" + process.isAlive() + (process.isAlive() ? "" : " exit=" + process.exitValue())
                + " console=" + console + "\nraft: " + raftState() + "\n" + tail;
    }

    /**
     * Every voter's progress and Raft state, with its console kept under {@code label}: what a test prints when a voter
     * stalls, since the leader's next and match indexes for the stalled voter are on another process.
     */
    static String describeAll(String label, int voters, java.util.function.IntFunction<PointVoterProcess> voter) {
        var report = new StringBuilder();
        for (int slot = 0; slot < voters; slot++) {
            var process = voter.apply(slot);
            String progress;
            try {
                progress = process.progress().toString();
            } catch (IOException | RuntimeException unavailable) {
                progress = "(no progress: " + unavailable + ")";
            }
            report.append("Stuck: voter ").append(slot).append(" alive=").append(process.process.isAlive()).append(' ')
                    .append(progress).append("\n  raft: ").append(process.raftState()).append("\n  console: ")
                    .append(process.keepConsole(label + "-voter" + slot)).append('\n');
            report.append("  threads: ").append(process.keepThreadDump(label + "-voter" + slot)).append('\n');
        }
        return report.toString();
    }

    void kill() throws IOException, InterruptedException {
        process.destroyForcibly();
        awaitExit("forced kill");
    }

    /** Stops the process without ending it, so that it answers nothing, until {@link #resume}. */
    void pause() throws IOException, InterruptedException {
        signal("-STOP");
    }

    void resume() throws IOException, InterruptedException {
        signal("-CONT");
    }

    private void signal(String signal) throws IOException, InterruptedException {
        int status = new ProcessBuilder("kill", signal, Long.toString(process.pid())).inheritIO().start().waitFor();
        if (status != 0) {
            throw new IOException("kill " + signal + " failed with status " + status);
        }
    }

    void stopGracefully() throws IOException, InterruptedException {
        Files.writeString(control.resolve("stop"), "");
        awaitExit("orderly stop");
        if (process.exitValue() != 0) {
            throw new IOException("Child voter shutdown failed with status " + process.exitValue()
                    + ". Console: " + console);
        }
    }

    /** Writes the child's thread dump next to its kept console ({@link #keepConsole}) and returns where. */
    String keepThreadDump(String label) {
        if (!process.isAlive()) {
            return "(exited)";
        }
        try {
            Path kept = Path.of(System.getProperty("basedir", ".")).resolve("target").resolve("child-consoles");
            Files.createDirectories(kept);
            Path dump = kept.resolve(label.replaceAll("[^A-Za-z0-9._-]", "_") + "-" + control.getFileName()
                    + "-threads.txt");
            Files.writeString(dump, threadDump());
            return dump.toString();
        } catch (IOException | RuntimeException failed) {
            return "(no thread dump: " + failed + ")";
        }
    }

    /** The child's thread dump through jcmd, or why it could not be taken. */
    private String threadDump() {
        try {
            var jcmd = Path.of(System.getProperty("java.home"), "bin", "jcmd").toString();
            var dump = new ProcessBuilder(jcmd, Long.toString(process.pid()), "Thread.print")
                    .redirectErrorStream(true).start();
            var output = CompletableFuture.supplyAsync(() -> {
                try {
                    return new String(dump.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
                } catch (IOException e) {
                    return "Reading the thread dump failed: " + e;
                }
            });
            if (!dump.waitFor(20, TimeUnit.SECONDS)) {
                dump.destroyForcibly();
                return "jcmd did not answer in 20 s";
            }
            return output.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            return "No thread dump: " + e;
        }
    }

    private void awaitExit(String reason) throws IOException, InterruptedException {
        if (!process.waitFor(CONTROL_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)) {
            // The console is not kept by CI, so print where the child's threads stand before reporting.
            System.out.println("Threads of the child voter that did not exit after " + reason + ":\n" + threadDump());
            throw new IOException("Child voter did not exit after " + reason + ". Console: "
                    + keepConsole("no-exit"));
        }
    }

    @Override
    public void close() throws IOException {
        process.destroyForcibly();
        if (channel != null) {
            channel.shutdownNow();
        }
        try {
            awaitExit("forced kill");
            if (channel != null && !channel.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new IOException("Child voter's gRPC channel did not shut down");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while cleaning up the child voter. Console: " + console, interrupted);
        }
    }

    private void ensureChannel() {
        if (channel == null) {
            throw new IllegalStateException("Wait for the child voter before creating a stub");
        }
    }

    /** The property that makes a restarting child hold its base rebuild at a step (ADR 0011 acceptance test 8). */
    static final String REBUILD_HOLD = "hisardb.test.rebuild-hold";

    /** Waits until a child started with {@link #REBUILD_HOLD} holds its rebuild, and returns the step. */
    String awaitRebuildStep() throws IOException, InterruptedException {
        return awaitFile("rebuild-step-reached", INSTALL_TIMEOUT);
    }

    private String awaitFile(String name) throws IOException, InterruptedException {
        return awaitFile(name, CONTROL_TIMEOUT);
    }

    private String awaitFile(String name, Duration timeout) throws IOException, InterruptedException {
        Path signal = control.resolve(name);
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (Files.exists(signal)) {
                return Files.readString(signal);
            }
            if (!process.isAlive()) {
                throw new IOException("Child voter exited with status " + process.exitValue()
                        + " before publishing " + name + ". Console: " + console);
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        throw new IOException("Child voter did not publish " + name + ". Console: " + console);
    }

    /** Named like the sender blocks, so that {@link #healInbound} removes it; a peer id's hex never spells it. */
    private static final String BLOCK_APPENDS = "block-appends";

    private static String senderFile(RaftPeerId id) {
        return "block-" + HEX.formatHex(id.toByteString().toByteArray());
    }

    private static void publish(Path control, String name, String value) throws IOException {
        Path staged = control.resolve(name + ".tmp");
        Files.writeString(staged, value);
        Files.move(staged, control.resolve(name), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    /** Entry point launched by the test runner. */
    public static final class Child {
        private Child() {}

        public static void main(String[] args) throws Exception {
            Path directory = Path.of(args[0]);
            Path control = Path.of(args[1]);
            var id = RaftPeerId.valueOf(org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(
                    HEX.parseHex(args[2])));
            var group = readGroup(args[3]);
            var incarnation = ByteString.copyFrom(HEX.parseHex(args[4]));
            boolean recover = Boolean.parseBoolean(args[5]);
            var cut = Cut.valueOf(args[6]);
            var gate = new Gate(cut, ByteString.copyFrom(HEX.parseHex(args[7])), control.resolve("armed"));
            var publisherCut = args[8].equals("NONE") ? null : CheckpointPublisher.Cut.valueOf(args[8]);
            boolean purging = Boolean.parseBoolean(args[9]);
            boolean installing = Boolean.parseBoolean(args[10]);
            var publication = new PublicationGate(publisherCut, control);
            var allowed = new RatisPointNode.PeerMessageFilter() {
                @Override
                public boolean test(RaftPeerId sender, RaftPeerId receiver) {
                    if (!Files.exists(control.resolve("isolate")) && !Files.exists(control.resolve(senderFile(sender)))) {
                        return true;
                    }
                    try {
                        Files.write(control.resolve("refused-message"), new byte[0]);
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                    return false;
                }

                @Override
                public boolean allowAppend(RaftPeerId sender, RaftPeerId receiver) {
                    return test(sender, receiver) && !Files.exists(control.resolve(BLOCK_APPENDS));
                }
            };
            java.util.function.Consumer<RaftProperties> extra = properties -> {
                // The disk fault devices hold 256 to 1,024 MiB, less than the production R + H of 2 GiB. A test that
                // studies the levels sets its own sizes below.
                properties.setLong(RatisPointNode.STORAGE_RESERVE_KEY, TEST_VOLUME_RESERVE_BYTES);
                properties.setLong(RatisPointNode.STORAGE_HEADROOM_KEY, TEST_VOLUME_RESERVE_BYTES);
                // Nor the replay debt bound of ADR 0009 decision C4, which needs a reserve of at least 280 MiB plus 2.5
                // times D_max with the default Ratis limits. A test of the bound sets its own sizes below.
                properties.setBoolean(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, false);
                if (!args[11].equals("-")) {
                    for (String entry : args[11].split(",")) {
                        int split = entry.indexOf('=');
                        properties.set(entry.substring(0, split), entry.substring(split + 1));
                    }
                }
            };
            if (!args[11].equals("-")) {
                for (String entry : args[11].split(",")) {
                    if (entry.startsWith(REBUILD_HOLD + "=")) {
                        String hold = entry.substring(REBUILD_HOLD.length() + 1);
                        RatisPointNode.REBUILD_SEAMS.put(directory.toAbsolutePath().normalize(),
                                new RatisPointNode.RebuildSeam(step -> {
                                    if (step.name().equals(hold)) {
                                        publish(control, "rebuild-step-reached", step.name());
                                        try {
                                            Thread.sleep(CHILD_WATCHDOG.toMillis());
                                        } catch (InterruptedException interrupted) {
                                            Thread.currentThread().interrupt();
                                        }
                                        throw new IOException("Rebuild hold watchdog expired at " + step);
                                    }
                                }, line -> {}));
                    }
                }
            }
            java.util.function.Consumer<RaftProperties> profile = installing ? PointVoterProcess::installingTuning
                    : purging ? PointVoterProcess::purgingTuning : properties -> {};
            java.util.function.Consumer<RaftProperties> tuning = profile.andThen(extra);
            // A voter syncs its term and vote before it answers a vote request.
            org.apache.ratis.util.CodeInjectionForTesting.put("RaftServerImpl.requestVote",
                    (local, remote, arguments) -> {
                        slowDown(control);
                        return true;
                    });
            try (var node = recover && installing
                    ? RatisPointNode.recover(directory, id, group, incarnation, index -> slowDown(control),
                            (t, i, c) -> {}, allowed, tuning)
                    // A plain restart keeps the Ratis defaults but honors the parent's isolation files.
                    : recover ? RatisPointNode.recover(directory, id, group, incarnation, (t, i, c) -> {}, allowed,
                            extra)
                    : RatisPointNode.start(directory, id, group, incarnation, index -> {
                        gate.beforeLogFlush(index);
                        slowDown(control);
                        hangWhileAsked(control, Hang.LOG);
                    },
                            new RocksPointStore.BeforeWrite() {
                                @Override
                                public void beforeWrite(long term, long index, PointCommand command)
                                        throws IOException {
                                    gate.beforeWrite(term, index, command);
                                    if (command instanceof PointCommand.Put) {
                                        hangWhileAsked(control, Hang.APPLY);
                                    }
                                }

                                @Override
                                public void beforeSync(RocksPointStore.SyncPoint point) {
                                    if (point == RocksPointStore.SyncPoint.CAPTURE) {
                                        hangWhileAsked(control, Hang.CAPTURE);
                                    }
                                }
                            }, allowed, tuning, publication::at)) {
                gate.node = node;
                // ADR 0009 acceptance test 3: the cuts of a local checkpoint before the publisher's own.
                node.onLocalCheckpointCut(local -> publication.atName(local.name()));
                node.handover().ifPresent(handover -> handover.onStep(step -> {
                    try {
                        Path armed = control.resolve("handover-step");
                        if (Files.exists(armed) && Files.readString(armed).equals(step.name())) {
                            publish(control, "handover-step-reached", step.name());
                            holdUntil(control.resolve("handover-release"), publication.released);
                        }
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }));
                if (installing) {
                    node.onInstallStep(step -> {
                        Files.writeString(control.resolve("install-steps"), step.name() + "\n",
                                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
                        Path armed = control.resolve("install-step");
                        if (Files.exists(armed) && Files.readString(armed).equals(step.name())) {
                            publish(control, "install-step-reached", step.name());
                            holdUntil(control.resolve("install-release"), publication.released);
                        }
                    });
                    node.onTransferChunk((file, offset) -> {
                        if (Files.deleteIfExists(control.resolve("transfer-hold"))) {
                            publish(control, "transfer-held", file + " " + offset);
                            try {
                                holdUntil(control.resolve("transfer-release"), publication.released);
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new IOException("Interrupted during a held transfer", interrupted);
                            }
                        }
                    });
                }
                var server = PointRpcService.startLoopback(node, clock(id), gate);
                try {
                    var previous = reportProgress(node, control, null);
                    publish(control, "restored", node.restoredFrom().map(base -> Long.toString(base.getIndex()))
                            .orElse("NONE"));
                    var storage = node.storage();
                    publish(control, "restart-check", storage == null ? "NONE" : storage.restartCheck()
                            .map(check -> check.usableBytes() + " " + check.atMillis()).orElse("NONE"));
                    publish(control, "ready", Integer.toString(server.getPort()));
                    report(node, control, incarnation, gate, recover, previous);
                } finally {
                    gate.released.countDown();
                    publication.released.countDown();
                    server.shutdownNow();
                    server.awaitTermination(5, TimeUnit.SECONDS);
                }
            }
        }

        /** The clock that stands still, or one that runs from there, ahead or behind by a time that the ID decides. */
        private static java.time.Clock clock(RaftPeerId id) {
            Long origin = Long.getLong(CLOCK_ORIGIN_PROPERTY);
            if (origin == null) {
                return PointFaultCluster.CLOCK;
            }
            long skew = switch (Math.floorMod(id.toString().hashCode(), 3)) {
                case 0 -> 0;
                case 1 -> CLOCK_SKEW_MILLIS;
                default -> -CLOCK_SKEW_MILLIS;
            };
            return java.time.Clock.offset(java.time.Clock.systemUTC(),
                    Duration.ofMillis(PointFaultCluster.NOW - origin + skew));
        }

        /** See {@link PointVoterProcess#slowSyncs}. */
        private static void slowDown(Path control) {
            try {
                String extra = Files.readString(control.resolve("slow-sync"));
                Files.writeString(control.resolve("slowed-syncs"), ".", java.nio.file.StandardOpenOption.CREATE,
                        java.nio.file.StandardOpenOption.APPEND);
                Thread.sleep(Long.parseLong(extra));
            } catch (java.nio.file.NoSuchFileException normal) {
                // Not slowed down.
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        private static void hangWhileAsked(Path control, Hang work) {
            Path asked = control.resolve("hang-" + work);
            long deadline = System.nanoTime() + CHILD_WATCHDOG.toNanos();
            while (Files.exists(asked) && System.nanoTime() < deadline) {
                try {
                    TimeUnit.MILLISECONDS.sleep(5);
                } catch (InterruptedException ignored) {
                    // A storage operation that hangs does not answer an interrupt either.
                }
            }
        }

        /** Holds until the parent writes {@code release}, the process ends or the watchdog expires. */
        private static void holdUntil(Path release, CountDownLatch ended) throws InterruptedException {
            long deadline = System.nanoTime() + CHILD_WATCHDOG.toNanos();
            while (!Files.exists(release) && System.nanoTime() < deadline) {
                if (ended.await(10, TimeUnit.MILLISECONDS)) {
                    return;
                }
            }
        }

        static RaftGroup readGroup(String encoded) throws IOException {
            var proto = RaftGroupProto.parseFrom(Base64.getDecoder().decode(encoded));
            var peers = proto.getPeersList().stream().map(peer -> RaftPeer.newBuilder(ProtoUtils.toRaftPeer(peer))
                    .setAdminAddress(optionalAddress(peer.getAdminAddress()))
                    .setClientAddress(optionalAddress(peer.getClientAddress()))
                    .setDataStreamAddress(optionalAddress(peer.getDataStreamAddress()))
                    .build()).toList();
            return RaftGroup.valueOf(ProtoUtils.toRaftGroupId(proto.getGroupId()), peers);
        }

        private static String optionalAddress(String address) {
            // RaftPeer uses null for an unset endpoint. The corresponding proto fields default to empty.
            return address.isEmpty() ? null : address;
        }

        /** See {@link PointVoterProcess#switchStoreMemtableWithoutFlush()}. Reaches the store through reflection. */
        private static String switchStoreMemtable(RatisPointNode node) {
            try {
                Object machine = field(node, "stateMachine");
                var store = (RocksPointStore) field(machine, "store");
                var db = (org.rocksdb.RocksDB) field(store, "db");
                @SuppressWarnings("unchecked")
                var families = (java.util.List<org.rocksdb.ColumnFamilyHandle>) field(store, "families");
                db.pauseBackgroundWork();
                try (var flush = new org.rocksdb.FlushOptions().setWaitForFlush(false).setAllowWriteStall(true)) {
                    db.flush(flush, families.get(1));
                }
                return "OK " + WalFraming.walFiles(store.directory()).size();
            } catch (ReflectiveOperationException | org.rocksdb.RocksDBException | IOException | RuntimeException e) {
                return "FAILED " + e;
            }
        }

        private static Object field(Object owner, String name) throws ReflectiveOperationException {
            var field = owner.getClass().getDeclaredField(name);
            field.setAccessible(true);
            return field.get(owner);
        }

        private static void checkpoint(RatisPointNode node, Path control) {
            String result;
            try {
                result = node.takeCheckpoint(60).map(base -> "OK " + base.getIndex()).orElse("EMPTY");
            } catch (IOException | RuntimeException failure) {
                result = "FAILED " + failure.getMessage();
            }
            try {
                publish(control, "checkpoint-result", result);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        private static Progress reportProgress(RatisPointNode node, Path control, Progress previous)
                throws IOException {
            var log = node.logProgress();
            var update = new Progress(log.flushed(), log.committed(), log.applied(), node.isLeader(),
                    node.currentTerm());
            if (previous == null || !update.equals(previous)) {
                publish(control, "progress", encodeProgress(update));
            }
            return update;
        }

        private static String encodeProgress(Progress progress) {
            return "%d %d %d %s %d".formatted(progress.flushed(), progress.committed(),
                    progress.applied(), progress.leader(), progress.term());
        }

        private static void report(RatisPointNode node, Path control, ByteString incarnation, Gate gate,
                boolean recover, Progress previous) throws Exception {
            boolean bootstrapped = recover;
            boolean cutReported = false;
            CompletableFuture<PointResult> bootstrap = null;
            CompletableFuture<Void> checkpoint = null;
            var raftState = new RaftStateReport();
            boolean lockHeld = false;
            long deadline = System.nanoTime() + CHILD_WATCHDOG.toNanos();
            while (System.nanoTime() < deadline) {
                if (Files.exists(control.resolve("stop"))) {
                    return;
                }
                boolean holdLock = Files.exists(control.resolve("hang-" + Hang.ADMISSION));
                if (holdLock && !lockHeld) {
                    Thread.ofPlatform().daemon().name("test-lock-holder").start(() -> {
                        synchronized (node.machine()) {
                            try {
                                publish(control, "lock-held", "");
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                            hangWhileAsked(control, Hang.ADMISSION);
                        }
                    });
                }
                lockHeld = holdLock;
                if (Files.deleteIfExists(control.resolve("store-switch-requested"))) {
                    publish(control, "store-switch", switchStoreMemtable(node));
                }
                if (checkpoint == null && Files.deleteIfExists(control.resolve("checkpoint-requested"))) {
                    checkpoint = CompletableFuture.runAsync(() -> checkpoint(node, control));
                } else if (checkpoint != null && checkpoint.isDone()) {
                    checkpoint = null;
                }
                boolean sampling = Files.deleteIfExists(control.resolve("sample-progress"));
                previous = reportProgress(node, control, previous);
                if (sampling) {
                    publish(control, "sampled-progress", encodeProgress(previous));
                }
                if (!bootstrapped && previous.leader() && Files.exists(control.resolve("bootstrap-requested"))
                        && (bootstrap == null || bootstrap.isDone())) {
                    if (bootstrap != null && !bootstrap.isCompletedExceptionally()
                            && bootstrap.join() == PointResult.Ack.OK) {
                        bootstrapped = true;
                    } else {
                        bootstrap = node.submit(new PointCommand.Bootstrap(incarnation, PointFaultCluster.NOW,
                                node.clusterProfile()));
                    }
                }
                raftState.report(node, control);
                Position reached = gate.reached.get();
                if (!cutReported && reached != null && gate.canReport(reached, previous)) {
                    publish(control, "cut", "%d %d %d %d %d".formatted(reached.term(), reached.index(),
                            previous.flushed(), previous.committed(), previous.applied()));
                    cutReported = true;
                }
                TimeUnit.MILLISECONDS.sleep(20);
            }
            throw new IOException("Child voter reached its watchdog timeout");
        }
    }

    private record Position(long term, long index) {}

    /**
     * Publishes the voter's Raft state ({@link RatisPointNode#raftStateSummary}) about once a second for a stalled
     * test to read, and prints it to the console when it changes, ignoring the RPC ages, or every ten seconds, so that
     * a kept console shows how the indexes moved.
     */
    private static final class RaftStateReport {
        private static final long PUBLISH_NANOS = TimeUnit.SECONDS.toNanos(1);
        private static final long PRINT_NANOS = TimeUnit.SECONDS.toNanos(10);
        private long publishedAt = Long.MIN_VALUE;
        private long printedAt = Long.MIN_VALUE;
        private String printed = "";

        void report(RatisPointNode node, Path control) {
            long now = System.nanoTime();
            if (publishedAt != Long.MIN_VALUE && now - publishedAt < PUBLISH_NANOS) {
                return;
            }
            publishedAt = now;
            String state;
            try {
                state = node.raftStateSummary();
                publish(control, "raft-state", state);
            } catch (IOException | RuntimeException unavailable) {
                state = "unavailable: " + unavailable;
            }
            String comparable = state.replaceAll("@\\d+ms", "");
            if (!comparable.equals(printed) || now - printedAt >= PRINT_NANOS) {
                System.out.println(java.time.LocalTime.now() + " RAFT-STATE " + state);
                printed = comparable;
                printedAt = now;
            }
        }
    }

    /** Shrinks log segments so that a few dozen writes span many, and purges as soon as a base is published. */
    static void purgingTuning(RaftProperties properties) {
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
    }

    /**
     * The purging profile with both follower install switches on. A fail stop ends the child process, as in
     * production. An answer has the default time to be consumed. Ten seconds were too few: a leader that lost its majority
     * stands for no election for ten seconds, and until then there may be no leader to consume it (M1-32).
     */
    static void installingTuning(RaftProperties properties) {
        purgingTuning(properties);
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
        properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
        properties.set(RatisPointNode.FAIL_STOP_KEY, "exit");
    }

    /** Holds the checkpoint publication at one cut point, once armed, until the parent kills the process. */
    private static final class PublicationGate {
        private final CheckpointPublisher.Cut cut;
        private final Path control;
        private final CountDownLatch released = new CountDownLatch(1);

        private PublicationGate(CheckpointPublisher.Cut cut, Path control) {
            this.cut = cut;
            this.control = control;
        }

        void at(CheckpointPublisher.Cut reached) throws IOException {
            atName(reached.name());
        }

        /** Holds at a publisher cut or at a local cut ({@link LocalCheckpoints.Cut}), named as armed. */
        void atName(String reached) throws IOException {
            Path armed = control.resolve("publisher-armed");
            if (!Files.exists(armed)) {
                return;
            }
            String named = Files.readString(armed);
            String wanted = cut != null ? cut.name() : named.isEmpty() ? null : named;
            if (!reached.equals(wanted)) {
                return;
            }
            publish(control, "publisher-cut", reached);
            try {
                if (!released.await(CHILD_WATCHDOG.toNanos(), TimeUnit.NANOSECONDS)) {
                    throw new IOException("Publication cut watchdog expired");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Publication cut was interrupted", interrupted);
            }
        }
    }

    private static final class Gate implements ServerInterceptor {
        private final Cut cut;
        private final ByteString key;
        private final Path armed;
        private final AtomicReference<Position> reached = new AtomicReference<>();
        private final CountDownLatch released = new CountDownLatch(1);
        private volatile RatisPointNode node;
        private volatile Position replyPosition;

        private Gate(Cut cut, ByteString key, Path armed) {
            this.cut = cut;
            this.key = key;
            this.armed = armed;
        }

        void beforeLogFlush(long index) {
            var current = node;
            if (cut != Cut.BEFORE_COMMIT || current == null || reached.get() != null || !Files.exists(armed)) {
                return;
            }
            try {
                if (current.commandAt(index).filter(this::matches).isPresent()) {
                    reached.compareAndSet(null, new Position(-1, index));
                }
            } catch (IOException failure) {
                throw new UncheckedIOException("Could not identify the target log entry", failure);
            }
        }

        void beforeWrite(long term, long index, PointCommand command) throws IOException {
            if ((cut != Cut.BEFORE_BATCH && cut != Cut.BEFORE_REPLY)
                    || !matches(command) || !Files.exists(armed)) {
                return;
            }
            var position = new Position(term, index);
            if (cut == Cut.BEFORE_BATCH && reached.compareAndSet(null, position)) {
                hold();
            } else if (cut == Cut.BEFORE_REPLY) {
                replyPosition = position;
            }
        }

        private boolean matches(PointCommand command) {
            return command instanceof PointCommand.Put put && key.equals(put.key());
        }

        boolean canReport(Position position, Progress progress) {
            long index = position.index();
            return switch (cut) {
                case NONE -> false;
                case BEFORE_COMMIT -> progress.flushed() >= index && progress.committed() < index
                        && progress.applied() < index;
                case BEFORE_BATCH -> progress.committed() >= index && progress.applied() < index;
                case BEFORE_REPLY -> progress.applied() >= index;
            };
        }

        private void hold() throws IOException {
            try {
                if (!released.await(CHILD_WATCHDOG.toNanos(), TimeUnit.NANOSECONDS)) {
                    throw new IOException("Crash cut watchdog expired");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Crash cut was interrupted", interrupted);
            }
        }

        @Override
        public <Req, Resp> ServerCall.Listener<Req> interceptCall(ServerCall<Req, Resp> call,
                Metadata headers, ServerCallHandler<Req, Resp> next) {
            if (cut != Cut.BEFORE_REPLY
                    || !PointServiceGrpc.getPutMethod().getFullMethodName()
                            .equals(call.getMethodDescriptor().getFullMethodName())) {
                return next.startCall(call, headers);
            }
            var intercepted = new SimpleForwardingServerCall<Req, Resp>(call) {
                volatile boolean selected;

                @Override
                public void sendMessage(Resp message) {
                    var position = replyPosition;
                    if (selected && position != null && reached.compareAndSet(null, position)) {
                        try {
                            hold();
                        } catch (IOException failure) {
                            throw new UncheckedIOException("Could not hold the target acknowledgement", failure);
                        }
                    }
                    super.sendMessage(message);
                }
            };
            return new SimpleForwardingServerCallListener<Req>(next.startCall(intercepted, headers)) {
                @Override
                public void onMessage(Req request) {
                    intercepted.selected = request instanceof PutRequest put && key.equals(put.getKey())
                            && Files.exists(armed);
                    super.onMessage(request);
                }
            };
        }
    }
}
