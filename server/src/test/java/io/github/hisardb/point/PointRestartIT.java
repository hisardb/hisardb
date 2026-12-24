package io.github.hisardb.point;

import static io.github.hisardb.point.PointFaultCluster.NOW;
import static io.github.hisardb.point.PointFaultCluster.get;
import static io.github.hisardb.point.PointFaultCluster.uuidV7;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import io.grpc.Status;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.RaftServerConfigKeys.Log.CorruptionPolicy;
import org.apache.ratis.server.raftlog.segmented.LogMark;
import org.apache.ratis.server.raftlog.segmented.LogSegment;
import org.apache.ratis.server.raftlog.segmented.LogSegmentPath;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogFormat;
import org.apache.ratis.thirdparty.com.google.protobuf.CodedOutputStream;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class PointRestartIT {
    private static final ByteString SEED_KEY = ByteString.copyFromUtf8("seed");
    private static final ByteString TARGET_KEY = ByteString.copyFrom(new byte[]{0, (byte) 0xff});
    private static final ByteString SEED = ByteString.copyFrom(new byte[]{(byte) 0xfe});
    private static final ByteString A = ByteString.EMPTY;
    private static final ByteString B = ByteString.copyFrom(new byte[]{(byte) 0x80, 1});

    @ParameterizedTest
    @EnumSource(value = PointVoterProcess.Cut.class, names = {"BEFORE_COMMIT", "BEFORE_BATCH", "BEFORE_REPLY"})
    @Timeout(110)
    void rebuildsFromTheCommittedPrefixAfterProcessTermination(PointVoterProcess.Cut cut, @TempDir Path directory)
            throws Exception {
        try (var cluster = new Processes(directory, disks(directory, PointFaultCluster.VOTERS))) {
            cluster.startVoters(cut);
            int oldSlot = awaitLeader(cluster, -1);
            var old = cluster.voters.get(oldSlot);
            var seed = cluster.put(SEED_KEY, SEED, 1);
            var first = cluster.put(TARGET_KEY, A, 2);
            var second = cluster.put(TARGET_KEY, B, 3);
            assertEquals(PutResponse.getDefaultInstance(), deadline(old.stub()).put(seed));
            assertEquals(SEED, deadline(old.stub()).get(get(SEED_KEY)).getValue());
            old.armCut();

            if (cut == PointVoterProcess.Cut.BEFORE_COMMIT) {
                old.isolateInbound();
                for (int slot = 0; slot < cluster.peers.size(); slot++) {
                    if (slot != oldSlot) {
                        cluster.voters.get(slot).blockSender(cluster.peers.get(oldSlot).getId());
                    }
                }
            }
            var inFlight = old.futureStub().withDeadlineAfter(15, TimeUnit.SECONDS).put(first);
            var reached = old.awaitCut();
            assertCut(cut, reached);
            System.out.printf("Verified restart cut %s at index %d (flushed=%d, committed=%d, applied=%d)%n",
                    cut, reached.index(), reached.flushed(), reached.committed(), reached.applied());
            assertThrows(TimeoutException.class, () -> inFlight.get(75, TimeUnit.MILLISECONDS),
                    "First Put must still have no response at the process cut");
            old.kill();
            cluster.disks.afterKill(oldSlot);
            var interrupted = assertThrows(ExecutionException.class,
                    () -> inFlight.get(8, TimeUnit.SECONDS));
            assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(interrupted.getCause()).getCode());

            for (int slot = 0; slot < cluster.voters.size(); slot++) {
                if (slot != oldSlot) {
                    cluster.voters.get(slot).healInbound();
                }
            }
            int replacementSlot = awaitLeader(cluster, oldSlot);
            var majority = cluster.voters.get(replacementSlot);
            assertEquals(SEED, deadline(majority.stub()).get(get(SEED_KEY)).getValue());
            GetResponse recovered = deadline(majority.stub()).get(get(TARGET_KEY));
            boolean committed = cut != PointVoterProcess.Cut.BEFORE_COMMIT;
            if (committed) {
                assertEquals(GetResponse.ResultCase.VALUE, recovered.getResultCase());
                assertEquals(A, recovered.getValue());
                assertEquals(PutResponse.getDefaultInstance(), deadline(majority.stub()).put(second));
                assertEquals(PutResponse.getDefaultInstance(), deadline(majority.stub()).put(first));
                assertEquals(B, deadline(majority.stub()).get(get(TARGET_KEY)).getValue());
            } else {
                assertEquals(GetResponse.ResultCase.MISSING, recovered.getResultCase());
            }

            long barrier = majority.sampleProgress().applied();
            var restarted = cluster.recover(oldSlot);
            assertTrue(barrier >= reached.index(), "Majority wrote a fresh marker after the cut");
            awaitApplied(restarted, barrier);
            restarted.stopGracefully();
            assertRebuiltStore(cluster.replayDirectory(oldSlot), cluster.incarnation, barrier, seed, first, second,
                    committed);
        }
    }

    /**
     * Where the voters live. Here a kill leaves the page cache; {@link PointRestartDiskFaultIT} cuts the power of the
     * killed voter's disk instead.
     */
    VoterDisks disks(Path directory, int slots) throws Exception {
        return VoterDisks.normal(directory);
    }

    private static void assertCut(PointVoterProcess.Cut cut, PointVoterProcess.CutPoint position) {
        if (cut != PointVoterProcess.Cut.BEFORE_COMMIT) {
            assertTrue(position.term() > 0, "Applied position belongs to an established term");
        }
        switch (cut) {
            case BEFORE_COMMIT -> {
                assertTrue(position.flushed() >= position.index(), "Target Put was flushed into the local log");
                assertTrue(position.committed() < position.index(), "Target Put was not committed");
                assertTrue(position.applied() < position.index(), "Uncommitted Put was not applied");
            }
            case BEFORE_BATCH -> {
                assertTrue(position.committed() >= position.index(), "Held Put was committed");
                assertEquals(position.index() - 1, position.applied(), "Held RocksDB batch had not applied");
            }
            case BEFORE_REPLY -> {
                assertTrue(position.committed() >= position.index(), "Held reply was for a committed Put");
                assertTrue(position.applied() >= position.index(), "Synchronous application preceded the held reply");
            }
            default -> throw new AssertionError("Unexpected process cut " + cut);
        }
    }

    /**
     * ADR 0006 decision 3, amended by ADR 0010 decision 4, on three voters: a killed follower whose active store WAL
     * was damaged in its middle restarts, accepts the batches before the damage as its witness, retires the damaged
     * generation and rebuilds the committed history from the log. Damage below a recorded synced size refuses
     * ({@code PointWitnessRestartIT}).
     */
    @Test
    @Timeout(110)
    void aFollowerRestartsOverADamagedUnsyncedStoreWal(@TempDir Path directory) throws Exception {
        try (var cluster = new Processes(directory, disks(directory, PointFaultCluster.VOTERS))) {
            cluster.startVoters(PointVoterProcess.Cut.NONE);
            int leaderSlot = awaitLeader(cluster, -1);
            var leader = cluster.voters.get(leaderSlot);
            var seed = cluster.put(SEED_KEY, SEED, 1);
            var first = cluster.put(TARGET_KEY, A, 2);
            var second = cluster.put(TARGET_KEY, B, 3);
            for (var request : List.of(seed, first, second)) {
                assertEquals(PutResponse.getDefaultInstance(), deadline(leader.stub()).put(request));
            }
            int victim = (leaderSlot + 1) % cluster.voters.size();
            long barrier = leader.sampleProgress().committed();
            awaitApplied(cluster.voters.get(victim), barrier);
            cluster.voters.get(victim).kill();
            cluster.disks.afterKill(victim);

            Path genesis = cluster.voterPath(victim).resolve(StoreGenerations.GENESIS);
            Path wal = WalFraming.walFiles(genesis).getLast();
            byte[] intact = Files.readAllBytes(wal);
            try (var file = FileChannel.open(wal, StandardOpenOption.WRITE)) {
                file.write(java.nio.ByteBuffer.wrap(new byte[] {(byte) ~intact[intact.length / 2]}), intact.length / 2);
            }
            var restarted = cluster.recover(victim);
            awaitApplied(restarted, barrier);
            restarted.stopGracefully();
            assertFalse(Files.exists(genesis), "the damaged generation was retired");
            String console = restarted.console();
            assertTrue(console.contains("unsynced WAL tail"), console);
            console.lines().filter(line -> line.contains("unsynced WAL tail")).findFirst()
                    .ifPresent(line -> System.out.println("Restart over a torn store WAL: " + line.strip()));
            assertRebuiltStore(cluster.replayDirectory(victim), cluster.incarnation, barrier, seed, first, second, true);
        }
    }

    @Test
    @Timeout(45)
    void replaysLocalLogAndRejectsMissingHistoryWithoutFormatting(@TempDir Path directory) throws Exception {
        var local = PointFaultCluster.newPeers().getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
        var incarnation = PointFaultCluster.newIncarnation();
        Path voter = directory.resolve("voter");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            var seed = new PointCommand.Put(SEED_KEY, SEED, incarnation, uuidV7(NOW, 1), NOW);
            assertEquals(PointResult.Ack.OK, node.submit(seed).get(5, TimeUnit.SECONDS));
            assertEquals(new PointResult.Found(SEED), node.submit(new PointCommand.Get(SEED_KEY))
                    .get(5, TimeUnit.SECONDS));
        }
        Path current = voter.resolve("raft").resolve(group.getGroupId().getUuid().toString()).resolve("current");
        rejectTruncatedAppliedSuffix(directory, voter, current, local, group, incarnation);
        try (var recovered = RatisPointNode.recover(voter, local.getId(), group, incarnation)) {
            assertEquals(new PointResult.Found(SEED), awaitRecoveredRead(recovered));
        }
        Path metadata = current.resolve("raft-meta");
        assertTrue(Files.isRegularFile(metadata));
        Path retainedMetadata = Files.move(metadata, directory.resolve("saved-raft-meta"));
        assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group, incarnation));
        assertFalse(Files.exists(metadata), "Recovery must never recreate missing Raft hard state");
        Files.move(retainedMetadata, metadata);

        List<Path> segments;
        try (var entries = Files.list(current)) {
            segments = entries.filter(path -> path.getFileName().toString().startsWith("log_")).toList();
        }
        assertFalse(segments.isEmpty());
        Path relocated = Files.createDirectory(directory.resolve("saved-segments"));
        for (Path segment : segments) {
            Files.move(segment, relocated.resolve(segment.getFileName()));
        }
        assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group, incarnation));
        for (Path segment : segments) {
            assertFalse(Files.exists(segment), "Recovery must never recreate a missing retained log");
        }
    }

    /** M1-44: a thread that may still write keeps the directory for this process, after a close and a failed start. */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(60)
    void aVoterWithAThreadLeftKeepsItsDirectory(boolean failedStart, @TempDir Path directory) throws Exception {
        var local = PointFaultCluster.newPeers().getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
        var incarnation = PointFaultCluster.newIncarnation();
        Path voter = directory.resolve("voter");
        Path lock = voter.resolve(VoterGenesis.LOCK_FILE);
        RatisPointNode.start(voter, local.getId(), group, incarnation).close();
        assertEquals(0, VoterGenesisTest.probeOtherProcess(lock), "a proven end frees the directory");

        var release = new java.util.concurrent.CountDownLatch(1);
        var left = Thread.ofPlatform().daemon().name(PeerServer.memberId(local.getId(), group.getGroupId()) + "-Left")
                .unstarted(() -> {
                    try {
                        release.await();
                    } catch (InterruptedException ended) {
                        Thread.currentThread().interrupt();
                    }
                });
        try {
            Throwable failure;
            if (failedStart) {
                // Refused after the server, the reporter and the handover run.
                org.junit.jupiter.api.function.Executable start = () -> RatisPointNode.recover(voter, local.getId(),
                        group, incarnation, (term, index, command) -> {}, (from, to) -> true,
                        properties -> properties.setLong(RatisPointNode.LEADER_STALL_LIMIT_KEY, -1));
                assertThrows(IllegalArgumentException.class, start);
                assertEquals(0, VoterGenesisTest.probeOtherProcess(lock), "a failed start that ended frees it too");
                left.start();
                failure = assertThrows(IllegalArgumentException.class, start);
            } else {
                var node = RatisPointNode.recover(voter, local.getId(), group, incarnation);
                left.start();
                failure = assertThrows(IOException.class, node::close);
            }
            var trace = new java.io.StringWriter();
            failure.printStackTrace(new java.io.PrintWriter(trace));
            assertTrue(trace.toString().contains("stays locked"), trace::toString);
            assertTrue(trace.toString().contains(left.getName()), trace::toString);
            assertEquals(2, VoterGenesisTest.probeOtherProcess(lock), "another process may not open the directory");
            assertThrows(IOException.class, () -> RatisPointNode.recover(voter, local.getId(), group, incarnation));
        } finally {
            release.countDown();
        }
    }

    /**
     * M1-44: Ratis closes the division on a thread of its own, which still cuts the last log file after the log worker
     * has ended. The close of the server does not wait for it if the caller is interrupted, or if another thread, such
     * as Ratis's pause monitor, closes the server already.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(120)
    void theDirectoryIsNotFreeBeforeRatisClosedTheDivision(boolean interrupt, @TempDir Path directory) throws Exception {
        for (int round = 0; round < 8; round++) {
            var local = PointFaultCluster.newPeers().getFirst();
            var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
            var incarnation = PointFaultCluster.newIncarnation();
            Path voter = directory.resolve("voter-" + round);
            var node = RatisPointNode.start(voter, local.getId(), group, incarnation, index -> {},
                    (term, index, command) -> {}, (sender, receiver) -> true,
                    properties -> properties.set(RatisPointNode.FAIL_STOP_KEY, "fence"));
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            for (int i = 1; i <= 20; i++) {
                node.submit(new PointCommand.Put(SEED_KEY, ByteString.copyFrom(new byte[4096]), incarnation,
                        uuidV7(NOW, i), NOW)).get(10, TimeUnit.SECONDS);
            }
            var division = node.division();
            if (interrupt) {
                var closer = Thread.currentThread();
                var worker = DivisionThreads.of(PeerServer.memberId(local.getId(), group.getGroupId())
                        + "-SegmentedRaftLogWorker").getFirst();
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        worker.join();
                        closer.interrupt();
                    } catch (InterruptedException unexpected) {
                        Thread.currentThread().interrupt();
                    }
                });
            } else {
                var server = division.getRaftServer();
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        server.close();
                    } catch (IOException ignored) {
                        // The close of the node says what matters.
                    }
                });
                while (server.getLifeCycleState() == org.apache.ratis.util.LifeCycle.State.RUNNING) {
                    Thread.onSpinWait();
                }
            }
            boolean freed;
            try {
                node.close();
                freed = true;
            } catch (IOException kept) {
                assertTrue(interrupt, () -> "only an interrupt may cut the proof short: " + kept);
                assertThrows(IOException.class, node::close, "a second close does not claim success");
                freed = false;
            }
            var state = division.getInfo().getLifeCycleState();
            Thread.interrupted();
            if (freed) {
                assertEquals(org.apache.ratis.util.LifeCycle.State.CLOSED, state, "round " + round);
                assertEquals(0, VoterGenesisTest.probeOtherProcess(voter.resolve(VoterGenesis.LOCK_FILE)));
            } else {
                assertEquals(2, VoterGenesisTest.probeOtherProcess(voter.resolve(VoterGenesis.LOCK_FILE)));
            }
        }
    }

    /** M1-44: Ratis waits for its updater without a limit. The directory stays locked meanwhile. */
    @Test
    @Timeout(60)
    void aCloseThatHangsKeepsTheDirectory(@TempDir Path directory) throws Exception {
        var local = PointFaultCluster.newPeers().getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
        var incarnation = PointFaultCluster.newIncarnation();
        Path voter = directory.resolve("voter");
        Path lock = voter.resolve(VoterGenesis.LOCK_FILE);
        var applying = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var node = RatisPointNode.start(voter, local.getId(), group, incarnation, index -> {},
                (term, index, command) -> {
            if (command instanceof PointCommand.Put) {
                applying.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    throw new IOException(interrupted);
                }
            }
        }, (sender, receiver) -> true, properties -> {});
        PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
        var closing = new java.util.concurrent.FutureTask<Void>(() -> {
            node.close();
            return null;
        });
        try {
            node.submit(new PointCommand.Put(SEED_KEY, SEED, incarnation, uuidV7(NOW, 1), NOW));
            assertTrue(applying.await(10, TimeUnit.SECONDS));
            Thread.ofPlatform().daemon().start(closing);
            assertThrows(TimeoutException.class, () -> closing.get(5, TimeUnit.SECONDS));
            assertEquals(2, VoterGenesisTest.probeOtherProcess(lock), "the close still runs");
        } finally {
            release.countDown();
        }
        closing.get(30, TimeUnit.SECONDS);
        assertEquals(0, VoterGenesisTest.probeOtherProcess(lock));
    }

    private static void rejectTruncatedAppliedSuffix(Path directory, Path voter, Path current, RaftPeer peer,
            RaftGroup group, ByteString incarnation) throws IOException {
        Path logFile = current.resolve("log_inprogress_0");
        Path fullLog = Files.copy(logFile, directory.resolve("full-log"));
        var entries = new ArrayList<LogEntryProto>();
        var segment = LogSegmentPath.matchLogSegment(logFile);
        LogSegment.readSegmentFile(logFile.toFile(), segment.getStartEnd(), SizeInBytes.valueOf("4MB"),
                CorruptionPolicy.EXCEPTION, null, entries::add);
        long length = SegmentedRaftLogFormat.getHeaderLength();
        boolean found = false;
        for (var entry : entries) {
            if (entry.hasStateMachineLogEntry()
                    && RatisPointStateMachine.decodeCommand(entry, null) instanceof PointCommand.Put) {
                found = true;
                break;
            }
            int entryBytes = entry.getSerializedSize();
            length += (long) CodedOutputStream.computeUInt32SizeNoTag(entryBytes) + entryBytes + Integer.BYTES;
        }
        assertTrue(found, "The complete log contains the acknowledged Put");
        try (var file = FileChannel.open(logFile, StandardOpenOption.WRITE)) {
            file.truncate(length);
        }
        Path mark = current.resolveSibling(LogMark.FILE_NAME);
        byte[] marked = Files.readAllBytes(mark);
        var unreached = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, peer.getId(), group,
                incarnation));
        assertTrue(unreached.getMessage().contains("does not hold what was synced"), unreached::toString);
        assertEquals(length, Files.size(logFile), "The rejected retained log was left untouched");
        // With a mark that names the shorter log, only what the store applied shows the loss.
        LogMarks.accept(current.getParent(), -1);
        var fenced = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, peer.getId(), group,
                incarnation));
        assertTrue(fenced.getMessage().contains("applied"), fenced::toString);
        assertEquals(length, Files.size(logFile), "The rejected retained log was left untouched");
        Files.move(fullLog, logFile, StandardCopyOption.REPLACE_EXISTING);
        Files.write(mark, marked);
    }

    private static PointResult awaitRecoveredRead(RatisPointNode node) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                return node.submit(new PointCommand.Get(SEED_KEY)).get(1, TimeUnit.SECONDS);
            } catch (ExecutionException failed) {
                if (!(failed.getCause() instanceof RatisPointNode.UnavailableException
                        || failed.getCause() instanceof TimeoutException)) {
                    throw failed;
                }
            } catch (TimeoutException pending) {
                // A replayed node can only answer after a fresh committed read.
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        return fail("A voter with its complete local log never served a fresh read");
    }

    private static int awaitLeader(Processes cluster, int excluded) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(18).toNanos();
        while (System.nanoTime() < deadline) {
            for (int slot = 0; slot < cluster.voters.size(); slot++) {
                if (slot == excluded) {
                    continue;
                }
                if (cluster.voters.get(slot).answersCommittedRead(get(SEED_KEY))) {
                    return slot;
                }
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
        return fail("No eligible voter answered a committed read");
    }

    private static void awaitApplied(PointVoterProcess voter, long index) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        long applied;
        do {
            applied = voter.progress().applied();
            if (applied >= index) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(25);
        } while (System.nanoTime() < deadline);
        fail("The restarted voter applied " + applied + " and never reached " + index + "\n" + voter.describeFailure());
    }

    private static void assertRebuiltStore(Path store, ByteString incarnation, long barrier, PutRequest seed,
            PutRequest first, PutRequest second, boolean committed) throws Exception {
        PointStoreInspection.readStore(store, (db, families) -> {
            var marker = PointStoreInspection.readMarker(db, families.get(0));
            assertEquals(1, marker.getInt());
            var recordedIncarnation = new byte[PointCommand.IDENTITY_BYTES];
            marker.get(recordedIncarnation);
            assertArrayEquals(incarnation.toByteArray(), recordedIncarnation);
            assertTrue(marker.getLong() > 0, "Recorded Raft term");
            assertTrue(marker.getLong() >= barrier, "Durable marker includes the known committed prefix");
            assertEquals(NOW, marker.getLong(), "Replay preserves the admission clock");
            assertEquals(committed ? 3 : 1, marker.getInt(), "Only admitted mutations consume retry rows");
            assertArrayEquals(SEED.toByteArray(), db.get(families.get(1), SEED_KEY.toByteArray()));
            assertArrayEquals(fingerprint(seed), db.get(families.get(2), identity(seed)));
            if (committed) {
                assertArrayEquals(B.toByteArray(), db.get(families.get(1), TARGET_KEY.toByteArray()));
                assertArrayEquals(fingerprint(first), db.get(families.get(2), identity(first)));
                assertArrayEquals(fingerprint(second), db.get(families.get(2), identity(second)));
            } else {
                assertNull(db.get(families.get(1), TARGET_KEY.toByteArray()));
                assertNull(db.get(families.get(2), identity(first)));
            }
        });
    }

    private static byte[] identity(PutRequest request) {
        return request.getKey().concat(request.getMutationId()).toByteArray();
    }

    private static byte[] fingerprint(PutRequest request) {
        return new PointCommand.Put(request.getKey(), request.getValue(), request.getClusterIncarnation(),
                request.getMutationId(), NOW).fingerprint().toByteArray();
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    private static final class Processes implements AutoCloseable {
        private final Path directory;
        private final VoterDisks disks;
        private final ByteString incarnation = PointFaultCluster.newIncarnation();
        private final List<RaftPeer> peers;
        private final RaftGroup group;
        private final List<PointVoterProcess> voters = new ArrayList<>();
        private PointVoterProcess restarted;

        Processes(Path directory, VoterDisks disks) throws IOException {
            this.directory = directory;
            this.disks = disks;
            this.peers = PointFaultCluster.newPeers();
            this.group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        }

        void startVoters(PointVoterProcess.Cut cut) throws Exception {
            for (int slot = 0; slot < peers.size(); slot++) {
                voters.add(start(slot, false, cut));
            }
            for (var voter : voters) {
                voter.awaitReady();
                voter.requestBootstrap();
            }
        }

        PointVoterProcess recover(int slot) throws Exception {
            restarted = start(slot, true, PointVoterProcess.Cut.NONE);
            restarted.awaitReady();
            return restarted;
        }

        private PointVoterProcess start(int slot, boolean recovery, PointVoterProcess.Cut cut) throws IOException {
            return PointVoterProcess.start(voterPath(slot), directory.resolve((recovery ? "recovery-" : "control-") + slot),
                    peers.get(slot).getId(), group, incarnation, recovery, cut, TARGET_KEY);
        }

        private Path voterPath(int slot) {
            return disks.parent(slot).resolve(peers.get(slot).getId().toString());
        }

        Path replayDirectory(int slot) throws IOException {
            assertFalse(Files.exists(voterPath(slot).resolve("points")), "The restart retired the genesis generation");
            assertTrue(Files.isRegularFile(voterPath(slot).resolve(WitnessLedger.FILE)), "The witness ledger replaces it");
            try (var paths = Files.list(voterPath(slot))) {
                var replayed = paths.filter(Files::isDirectory)
                        .filter(path -> path.getFileName().toString().startsWith("points-replay-")).toList();
                assertEquals(1, replayed.size(), "A new RocksDB generation was built");
                return replayed.getFirst();
            }
        }

        PutRequest put(ByteString key, ByteString value, int suffix) {
            return PutRequest.newBuilder().setKey(key).setValue(value).setClusterIncarnation(incarnation)
                    .setMutationId(uuidV7(NOW, suffix)).build();
        }

        @Override
        public void close() throws IOException {
            var owned = new ArrayList<>(voters);
            if (restarted != null) {
                owned.add(restarted);
            }
            IOException failure = null;
            for (var voter : owned.reversed()) {
                try {
                    voter.close();
                } catch (IOException closeFailed) {
                    if (failure == null) {
                        failure = closeFailed;
                    } else {
                        failure.addSuppressed(closeFailed);
                    }
                }
            }
            try {
                disks.close();
            } catch (IOException closeFailed) {
                if (failure == null) {
                    failure = closeFailed;
                } else {
                    failure.addSuppressed(closeFailed);
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
