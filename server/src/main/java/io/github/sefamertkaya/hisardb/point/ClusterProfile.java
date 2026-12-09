package io.github.sefamertkaya.hisardb.point;

/**
 * The switches every voter of a cluster must run alike (ADR 0003 decision 8): whether a voter installs a leader's
 * checkpoint as a follower, and whether it serves its own as a leader. The leader decides how far the log is purged
 * and the follower decides whether it can install, so a voter whose switches differ can stall for good. The first
 * committed bootstrap fixes the profile for the cluster incarnation, like the voter set.
 */
record ClusterProfile(boolean followerInstall, boolean checkpointTransfer) {
    /** The reference profile: both on. */
    static final ClusterProfile REFERENCE = new ClusterProfile(true, true);

    /** The profile of a store that a build before ADR 0003 decision 8 bootstrapped: the switches were off. */
    static final ClusterProfile LEGACY = new ClusterProfile(false, false);

    private static final int INSTALL_BIT = 1;
    private static final int TRANSFER_BIT = 2;

    /** Whether the leader may purge past a follower: only one that can then install from a voter that can serve. */
    boolean purgesPastFollowers() {
        return followerInstall && checkpointTransfer;
    }

    byte encode() {
        return (byte) ((followerInstall ? INSTALL_BIT : 0) | (checkpointTransfer ? TRANSFER_BIT : 0));
    }

    static ClusterProfile decode(int encoded) {
        if ((encoded & ~(INSTALL_BIT | TRANSFER_BIT)) != 0) {
            throw new IllegalArgumentException("Unknown cluster profile bits " + encoded);
        }
        return new ClusterProfile((encoded & INSTALL_BIT) != 0, (encoded & TRANSFER_BIT) != 0);
    }

    @Override
    public String toString() {
        return "follower install " + (followerInstall ? "on" : "off") + ", checkpoint transfer "
                + (checkpointTransfer ? "on" : "off");
    }
}
