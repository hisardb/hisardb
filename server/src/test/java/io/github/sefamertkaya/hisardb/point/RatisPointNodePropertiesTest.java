package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
    void withoutInstallThePurgeStaysBoundedByThePeersAndCheckpointsAreTriggered() {
        var properties = derive(p -> {});
        assertFalse(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(properties));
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
    void eitherSwitchAloneKeepsThePeerBound() {
        assertFalse(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(
                derive(p -> p.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true))));
        assertFalse(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(
                derive(p -> p.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true))));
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
