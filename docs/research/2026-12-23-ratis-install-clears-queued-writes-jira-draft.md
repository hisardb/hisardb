# Apache Ratis issue draft: an installed snapshot clears queued log writes, and the follower never appends again

Status: **filed** by the maintainer on December 23, 2026 (UTC) as [RATIS-2902](https://issues.apache.org/jira/browse/RATIS-2902); the filed issue is authoritative. Evidence: the M1-30 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-queued-log-writes-at-an-install-m1-30-accepted-maintainer-approval-december-22-2026). A search of the RATIS project on December 23, 2026 found no report of it.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Critical (a follower stops replicating for good while it looks healthy)

**Summary:** SegmentedRaftLogWorker.syncWithSnapshot clears queued log writes without completing their futures, so the follower never appends again

**Affects versions:** 3.2.1 (reproduced); master at commit 7eba84eb8d (December 23, 2026), by source inspection only, not run. Other releases were not examined.

### Description

When a follower has installed a snapshot, `SegmentedRaftLog.onSnapshotInstalled` calls `SegmentedRaftLogWorker.syncWithSnapshot` (master `SegmentedRaftLogWorker.java:275-281`), which starts with `queue.clear()`. The tasks it drops are ordinary log writes, segment rolls and truncations. Nothing completes their futures.

**The follower hangs.**

1. A log sync on the follower takes long. More appended entries wait in the worker's queue behind it.
2. The follower falls behind the leader's purged log, or was already told to, and installs a snapshot. The install ends before the sync does.
3. `syncWithSnapshot` clears the queue. The futures of the cleared writes never complete.
4. With `raft.server.log.append-entries.compose.enabled=true`, `ServerImplUtils.NavigableIndices` chains every later append to them. No append of this follower completes any more.

Heartbeats go on to succeed, so the leader sees a live follower, and the follower reports nothing. The group runs with one server less until that server restarts.

**The worker's state changes under a running task.** The same method sets `lastWrittenIndex` and `flushIndex` to the snapshot's index while the worker may be in the middle of a write. If entries above the snapshot entered the log while the install ran, `lastWrittenIndex` ends below the log's real end, and the next `WriteLog` fails its check `lastWrittenIndex + 1 == entry.getIndex()`, which stops the server.

**A failed sync is ignored.** A cleared or covered task that failed is taken as covered by the snapshot (`task.getEndIndex() < lastWrittenIndex`), also when the log ends above the snapshot and a later entry needs that sync.

### How it was found and reproduced

An integration test on 3.2.1 holds one log sync of a follower with 19 entries queued behind it, lets a real install finish and then ends the sync. The follower appends nothing in the next 60 seconds. The test is `aFollowerWhoseLogWritesWaitDuringAnInstallAppendsAgain` in [PointFollowerInstallIT](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/PointFollowerInstallIT.java); [RaftLogInstallTest](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/RaftLogInstallTest.java) covers the log alone, a log that ends above the snapshot and every kind of failed task. No acknowledged write was lost in any of them.

### Suggested fix

Run the queued tasks instead of clearing them. `syncWithSnapshot` adds a marker task and waits until the worker reaches it, and only then moves the indexes:

- `lastWrittenIndex = max(lastWrittenIndex, lastSnapshotIndex)`, so a log that ends above the snapshot goes on from its real end;
- the marker fails if an earlier task failed, so an entry that was never synced does not count as flushed;
- if the worker thread ends (also by an `Error` or an interrupt), the wait ends and the server closes.

The caller holds the server's lock, so no append joins the queue meanwhile. The cost is that the server answers no request while it waits for the log device. Completing the futures of the cleared tasks is smaller, but the segment files then miss entries that the log cache holds, and cleared segment tasks stay undone.

HisarDB carries this change for 3.2.1 in [SegmentedRaftLogWorker.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/SegmentedRaftLogWorker.patch) (the parts marked M1-30).
