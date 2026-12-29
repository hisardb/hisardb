package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The purge and checkpoint profile that the node derives from its switches (M1-02e7). */
class RatisPointNodePropertiesTest {
    @TempDir
    Path directory;

    private RaftProperties derive(Consumer<RaftProperties> tuning) {
        return RatisPointNode.properties(directory, 0, tuning);
    }

    @Test
    void theReferenceProfilePurgesUpToTheBaseAndCheckpointsAreTriggered() {
        // M1-08: follower install and checkpoint transfer are on by default.
        var properties = derive(p -> {});
        assertTrue(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(properties));
        assertTrue(RaftServerConfigKeys.Snapshot.autoTriggerEnabled(properties));
        assertEquals(RaftServerConfigKeys.Snapshot.AUTO_TRIGGER_THRESHOLD_DEFAULT,
                RaftServerConfigKeys.Snapshot.autoTriggerThreshold(properties));
        assertEquals(1, RaftServerConfigKeys.Log.purgeGap(properties), "a purge follows every published base");
        assertFalse(RaftServerConfigKeys.Log.Appender.installSnapshotEnabled(properties), "notification mode");
    }

    /** Its memory would grow with the rate of the writes (M1-65). */
    @Test
    void ratisKeepsNoReplies() {
        assertEquals(org.apache.ratis.util.TimeDuration.ZERO,
                RaftServerConfigKeys.RetryCache.expiryTime(derive(p -> {})));
    }

    @Test
    void installAndTransferTogetherPurgeUpToTheBase() {
        assertTrue(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(derive(p -> {
            p.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
            p.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
        })));
    }

    @Test
    void eitherSwitchOffKeepsThePeerBound() {
        assertFalse(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(
                derive(p -> p.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, false))));
        assertFalse(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(
                derive(p -> p.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, false))));
    }

    /** The profile that M1-28 measured. A tuning may still change it. */
    @Test
    void theRaftTimingIsPinnedToTheMeasuredProfile() {
        var properties = derive(p -> {});
        assertEquals(RaftServerConfigKeys.Rpc.REQUEST_TIMEOUT_DEFAULT,
                RaftServerConfigKeys.Rpc.requestTimeout(properties));
        assertEquals(500, RaftServerConfigKeys.Rpc.timeoutMin(properties).toLong(java.util.concurrent.TimeUnit.MILLISECONDS));
        assertEquals(1000, RaftServerConfigKeys.Rpc.timeoutMax(properties).toLong(java.util.concurrent.TimeUnit.MILLISECONDS));
        assertEquals(3000,
                RaftServerConfigKeys.Rpc.requestTimeout(properties).toLong(java.util.concurrent.TimeUnit.MILLISECONDS));
        var tuned = derive(p -> p.set(RaftServerConfigKeys.Rpc.TIMEOUT_MIN_KEY, "700ms"));
        assertEquals(700, RaftServerConfigKeys.Rpc.timeoutMin(tuned).toLong(java.util.concurrent.TimeUnit.MILLISECONDS));
        assertEquals(500, RaftServerConfigKeys.Rpc.firstElectionTimeoutMin(properties)
                .toLong(java.util.concurrent.TimeUnit.MILLISECONDS), "the first election too");
    }

    /** The limits that follow from the election timeouts. */
    @Test
    void theLimitsFollowTheElectionTimeouts() throws Exception {
        var unit = java.util.concurrent.TimeUnit.NANOSECONDS;
        long shortest = RatisPointNode.ELECTION_TIMEOUT_MIN.toLong(unit);
        long longest = RatisPointNode.ELECTION_TIMEOUT_MAX.toLong(unit);
        // A voter whose every write is just fast enough to vote is not taken for a slow one.
        assertTrue(RatisPointNode.SYNC_PROBE_LIMIT.toNanos() > SyncProbe.ROUNDS * longest);
        assertTrue(RatisPointNode.STATUS_DEADLINE.compareTo(RatisPointNode.SYNC_PROBE_LIMIT.plusSeconds(1)) > 0);
        for (var constant : java.util.Map.of(
                "org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogWorker", "SLOW_STEP_NANOS",
                "org.apache.ratis.server.storage.RaftStorageMetadataFileImpl", "SLOW_WRITE_NANOS").entrySet()) {
            var field = Class.forName(constant.getKey()).getDeclaredField(constant.getValue());
            field.setAccessible(true);
            assertEquals(shortest / 3, field.getLong(null), constant.getKey());
        }
    }

    /** ADR 0003 decision 9: a tuning cannot bind peer traffic outside loopback or open another server. */
    @Test
    void theLoopbackRuleCoversTheBindingAfterTheTuning() {
        java.util.List<java.util.function.Consumer<RaftProperties>> outside = java.util.List.of(
                p -> org.apache.ratis.grpc.GrpcConfigKeys.Server.setHost(p, "0.0.0.0"),
                p -> org.apache.ratis.grpc.GrpcConfigKeys.Server.setHost(p, "localhost"),
                p -> org.apache.ratis.grpc.GrpcConfigKeys.Server.setPort(p, 9999),
                p -> org.apache.ratis.grpc.GrpcConfigKeys.Admin.setPort(p, 9998),
                p -> org.apache.ratis.grpc.GrpcConfigKeys.Client.setPort(p, 9997),
                p -> org.apache.ratis.RaftConfigKeys.DataStream.setType(p,
                        org.apache.ratis.datastream.SupportedDataStreamType.NETTY),
                p -> org.apache.ratis.RaftConfigKeys.Rpc.setType(p, org.apache.ratis.rpc.SupportedRpcType.NETTY));
        for (var tuning : outside) {
            var refused = assertThrows(IllegalArgumentException.class, () -> derive(tuning));
            assertTrue(refused.getMessage().startsWith("Peer communication outside loopback requires mutual TLS"),
                    refused.getMessage());
        }
        // A shared admin or client port opens no separate server: the port of the server itself, 0 or -1.
        RatisPointNode.properties(directory, 5000, p -> {
            org.apache.ratis.grpc.GrpcConfigKeys.Admin.setPort(p, 5000);
            org.apache.ratis.grpc.GrpcConfigKeys.Client.setPort(p, 5000);
        });
        assertThrows(IllegalArgumentException.class, () -> RatisPointNode.properties(directory, 5000,
                p -> org.apache.ratis.grpc.GrpcConfigKeys.Admin.setPort(p, 5001)));
        derive(p -> {
            org.apache.ratis.grpc.GrpcConfigKeys.Admin.setPort(p, 0);
            org.apache.ratis.grpc.GrpcConfigKeys.Client.setPort(p, -1);
            org.apache.ratis.grpc.GrpcConfigKeys.Admin.setHost(p, "0.0.0.0");
        });
    }

    /** M1-08: the peer interceptor admits InstallSnapshot on every voter, so a tuning cannot turn on chunk mode. */
    @Test
    void chunkedSnapshotInstallationCannotBeTuned() {
        var refused = assertThrows(IllegalArgumentException.class,
                () -> derive(p -> RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(p, true)));
        assertEquals("Chunked snapshot installation is not supported", refused.getMessage());
    }

    /** M1-20: only an open segment can hold pages whose sync failed while the writes that wait are synced before any other task (M1-51). */
    @Test
    void aWeakerLogSyncCannotBeTuned() {
        for (Consumer<RaftProperties> tuning : java.util.List.<Consumer<RaftProperties>>of(
                p -> RaftServerConfigKeys.Log.setUnsafeFlushEnabled(p, true),
                p -> RaftServerConfigKeys.Log.setAsyncFlushEnabled(p, true),
                p -> RaftServerConfigKeys.Log.setForceSyncNum(p, 129))) {
            var refused = assertThrows(IllegalArgumentException.class, () -> derive(tuning));
            assertEquals("The Raft log must sync its writes before it counts them, at most 128 at once",
                    refused.getMessage());
        }
    }

    @Test
    void scansMayKeepFourPercentOfTheVolumeByDefault() throws Exception {
        var directory = java.nio.file.Path.of(System.getProperty("java.io.tmpdir"));
        long volume = java.nio.file.Files.getFileStore(directory).getTotalSpace();
        var properties = new RaftProperties();
        assertEquals(volume / 100 * 4, RatisPointNode.scanWrittenLimit(properties, directory));
        properties.setLong(RatisPointNode.SCAN_WRITTEN_KEY, 5);
        assertEquals(5, RatisPointNode.scanWrittenLimit(properties, directory));
    }

    @Test
    void anExplicitTestSettingIsKept() {
        assertTrue(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(
                derive(p -> RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(p, true))));
        assertFalse(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(derive(p -> {
            p.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
            p.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
            RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(p, false);
        })));
    }
}
