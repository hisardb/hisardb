package io.github.sefamertkaya.hisardb.point;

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
        assertEquals(RaftServerConfigKeys.Log.PURGE_GAP_DEFAULT, RaftServerConfigKeys.Log.purgeGap(properties));
        assertFalse(RaftServerConfigKeys.Log.Appender.installSnapshotEnabled(properties), "notification mode");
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

    /** M1-08: the peer interceptor admits InstallSnapshot on every voter, so a tuning cannot turn on chunk mode. */
    @Test
    void chunkedSnapshotInstallationCannotBeTuned() {
        var refused = assertThrows(IllegalArgumentException.class,
                () -> derive(p -> RaftServerConfigKeys.Log.Appender.setInstallSnapshotEnabled(p, true)));
        assertEquals("Chunked snapshot installation is not supported", refused.getMessage());
    }

    /** ADR 0003 decision 10: the image limit is 8 GiB unless configured, and must be a positive number of bytes. */
    @Test
    void theImageLimitIsConfigurable() {
        assertEquals(8L << 30, RatisPointNode.maxImageBytes(derive(p -> {})));
        assertEquals(1024, RatisPointNode.maxImageBytes(derive(p -> p.setLong(RatisPointNode.MAX_IMAGE_BYTES_KEY, 1024))));
        for (String invalid : java.util.List.of("0", "-1", "lots")) {
            var properties = derive(p -> p.set(RatisPointNode.MAX_IMAGE_BYTES_KEY, invalid));
            assertThrows(IllegalArgumentException.class, () -> RatisPointNode.maxImageBytes(properties), invalid);
        }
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
