# Apache Ratis issue draft: the log worker counts unsynced entries as flushed at startup

Status: **filed** by the maintainer on December 21, 2026 as [RATIS-2889](https://issues.apache.org/jira/browse/RATIS-2889); the filed issue is authoritative. The maintainer added the correction of M1-31 as a comment. Evidence: backlog task M1-19, the [startup sync test](../../server/src/test/java/io/github/hisardb/point/PointRaftLogStartupSyncDiskFaultIT.java) and its runs listed below. HisarDB works around the issue by syncing the retained log before the server starts ([ADR 0006 rule 2 amendment](../adr/0006-storage-failure-restart-and-disk-full.md)); it does not patch Ratis for it.

Searched before drafting (December 18, 2026, JIRA text search for `flushIndex`, `fsync`, `startup`, `page cache` and `flush index` in project RATIS): no matching report. Related but different: RATIS-1879 (log corruption with unsafe flush enabled), RATIS-797 (segment corruption after restart), RATIS-663 (watch requests and the follower flush index).

---

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major · **Affects versions:** 3.2.1, master at 78a1f27d (October 16, 2026)

### Summary

SegmentedRaftLogWorker.start sets the flush index to the last entry found on disk without syncing the log, so a restarted server can acknowledge entries that only the page cache holds

### Description

At startup `SegmentedRaftLog.open` loads the segment files and calls `SegmentedRaftLogWorker.start(latestIndex, …)`. `start` runs `flushIndex.setUnconditionally(latestIndex, …)` and reopens the open segment for append. Nothing forces the segment files or their directory.

The loaded entries need not be on the device. A previous process that was killed (not the machine) while its worker was writing or forcing the open segment leaves entries in the page cache that the device does not hold yet. The new process reads them back from the page cache and counts them as flushed.

A follower acknowledges an append up to its flush index. A leader counts its own entries toward a commit up to its flush index. So the restarted server can make an entry count toward a majority that no device holds. If the machine then loses power before writeback, and another member of that majority is lost, a committed entry is gone.

The setting `raft.server.log.unsafe-flush.enabled` is off. The issue needs no unsafe option.

### Steps to reproduce

The reproduction needs a device that can drop unwritten data, such as a Linux dm-flakey target with `drop_writes`, and periodic writeback held off (`vm.dirty_writeback_centisecs=0`, a large `vm.dirty_expire_centisecs`, and an ext4 mount with a long `commit=` interval).

1. Three servers. Put follower F's storage directory on the faulty device.
2. Kill F. Let the leader and the third server commit entry i, then stop both. (A committed write is followed by a metadata entry; if F stored it, that append would force the segment and hide the issue.)
3. Append entry i to the end of F's open segment, byte for byte, without a sync. This is the state a kill during F's own flush leaves. On ext4 with `data=ordered`, first trim the segment's preallocated padding and sync: otherwise the truncation of that padding at load puts the boundary block on the journal's ordered list, and the next journal commit writes the entry.
4. Restart F alone. Its flush index is i (`RaftLog.getFlushIndex()`), although it has received no append since the restart.
5. Kill F and cut the device's power: switch dm-flakey to `drop_writes`, unmount, restore the table and mount again.

Expected: entry i is in F's log, or F reported a flush index below i.
Actual: F reported flush index i, and entry i is not in its log.

HisarDB's test does these steps with a HisarDB voter on Linux x86-64 (GitHub Actions `ubuntu-latest`, JDK 25):

* Without the workaround, run [50185720781](https://github.com/hisardb/hisardb/actions/runs/50185720781) (`cfa484e`, the test with the workaround reverted): three of three copies failed. Each restarted follower, alone, reported `flushed=19`; after the cut, entry 19 was not in its log.
* With the workaround (forcing the files and directories before the server starts), run [50185725076](https://github.com/hisardb/hisardb/actions/runs/50185725076) at `bc5b867`: five of five copies passed.

### Suggested fix

Force every loaded segment file, and the log directory, before `start` sets the flush index; or set the flush index to the last index known to be durable and force the open segment before the first acknowledgement. Covering every loaded file, not only the open segment, avoids reasoning about a kill during a segment roll. The cost is one sync per retained segment file at startup.
