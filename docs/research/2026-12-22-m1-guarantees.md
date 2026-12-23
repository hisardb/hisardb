# M1 guarantees and their evidence

**Purpose.** The list that the M1 closing review needs ([M1-EXIT](../BACKLOG.md)): each guarantee of the one-group reference path, the tests that check it and what they leave open. **Status:** approved by the maintainer at the M1 closing review on December 23, 2026, with the gaps named here. It covers everything up to M1-41, at `836f8d1`, on which ten full CI runs and ten full disk fault runs passed ([run 51220474644](https://github.com/hisardb/hisardb/actions/runs/51220474644), [run 51220478707](https://github.com/hisardb/hisardb/actions/runs/51220478707)).

**How to read it.** All tests run three voters on one host unless a row says otherwise. *Kill* means that a child process is killed. *Power loss* means that a dm-flakey device under the filesystem drops every write that was not synced (ext4 in every such test, XFS only in some); those tests (`*DiskFaultIT`) run only in the Linux disk fault workflow. "By source" means that no test shows it.

## Consistency

| Guarantee | Tests | Gaps |
| --- | --- | --- |
| An acknowledged write is on the logs of a majority and applied by the leader | `PointRpcIT` (reply held behind a follower's log flush and the leader's apply), `PointFollowerFlushIT`, `RatisAppendAcknowledgementTest` | — |
| A follower acknowledges and commits only what it holds durably, in the leader's order | `RatisAppendAcknowledgementTest`, `PointRaftLogStartupSyncDiskFaultIT`, `PointRaftLogTruncationDiskFaultIT`, and for a stop inside a truncation `RaftLogTruncationTest`, `RaftLogTruncationDiskFaultIT`, `PointLogTruncationCrashIT`, `PointLogTruncationCrashDiskFaultIT` | A server that becomes leader with an old leader's write still queued: by source |
| One vote per term, one leader per term | `PointRaftMetadataDiskFaultIT` (a granted vote survives a power loss), `LeaderElectionServerLockTest`, `PointInstallStormIT` (elections at random, no term with two leaders in the logs) | — |
| A Get sees every write completed before it; an isolated leader serves nothing | `PointLeadershipIT`, `PointRpcIT` (concurrent history checked for linearizability), `PointApplyFailureIT`, `PointHistoryStormIT` and `PointHistoryStormDiskFaultIT` (long random histories with partitions, restarts and power loss, M2-03, added after the review, [note](2026-12-23-linearizability-test.md)) | No scans in the checked histories; [the other limits](2026-12-23-linearizability-test.md#what-it-does-not-cover) |
| A retry never applies a mutation twice, also on a new leader, after a restart and after an install | `PointLeadershipIT`, `RocksPointStoreTest`, `PointFollowerInstallIT` and `PointCheckpointCrashIT` (all retry state equal to a healthy voter's) | Clocks that differ by up to 3 s are in `PointHistoryStormIT` (M2-03); clock jumps are tested on the store only |
| A scan's pages come from one view; a page can be replayed; failures never look like the end | `ScanPagesTest`, `ScanRegistryTest`, `PointScanRpcIT`, `PointScanViewIT`, `PointStorageIoErrorDiskFaultIT` | One group only, by scope |

## Durability and recovery

| Guarantee | Tests | Gaps |
| --- | --- | --- |
| A voter restarts from its base and log to the committed state after a kill at any step of a checkpoint or purge | `PointCheckpointCrashIT`, `PointPurgeRestartIT`, `PointBaseRestartIT`, `CheckpointPublisherTest` | — |
| The same after a power loss | `PointCheckpointDiskFaultIT`, `PointRestartDiskFaultIT`, `PointUnsyncedStoreDiskFaultIT`, `RaftStorageSyncDiskFaultIT`, `RaftLogStartupCopyDiskFaultIT` | One kernel; a simulated device, no real power cut; not on Kubernetes volumes |
| A follower that lags past a purge installs the leader's base and equals a healthy voter | `PointFollowerInstallIT`, `PointInstallCrashIT`, `PointInstallDiskFaultIT`, `PointInstallRestartIT`, `RaftLogInstallTest` | Loopback only |
| A returning former leader drops only entries that never committed | `PointFollowerInstallIT` (three M1-35 cases), `PointBaseRebuildIT`, `PointInstallStormIT` and `PointInstallStormDiskFaultIT` (cut-off leaders with uncommitted entries, at random) | — |
| Installs keep every acknowledged write and end in one state while leaders change, syncs are slow, logs are purged and voters restart | `PointInstallStormIT` (random schedule from a printed seed, a process for each voter), `PointInstallStormDiskFaultIT` (the same with a power loss at every restart) | The seed repeats the schedule, not the timing. The final state is compared; the reads in between are checked by `PointHistoryStormIT` (M2-03), where installs are few |
| A damaged base is rebuilt from a peer; a damaged log, ledger or identity refuses the start | `PointBaseRebuildIT`, `PointRebuildCrashIT`, `PointRebuildDiskFaultIT`, `PointWitnessRestartIT`, `PointRestoreFenceIT` | A voter with a damaged log needs an operator |
| A local I/O error stops the voter instead of serving | `PointStoreFailureDiskFaultIT`, `PointLogFailureDiskFaultIT`, `PointStorageIoErrorDiskFaultIT`, `FailStopExitTest`, `StorageErrorsTest` | The failure paths of M1-22's directory syncs are not injected |

## Availability and space

| Guarantee | Tests | Gaps |
| --- | --- | --- |
| A voter that returns catches up without help from later writes, also when it restarts during an install | `PointFollowerInstallIT`, `FollowerInstallTest`, `PointLaggingFollowerIT`, `PointInstallTailIT` (M1-41), `RatisAppendAcknowledgementTest` | A voter with the unpatched Ratis class next to patched ones (a mixed version): not covered |
| The log and disk stay bounded with a dead follower | `PointDeadFollowerSpaceIT`, `PointImageSpaceDiskFaultIT`, `PointReplayDebtDiskFaultIT` | — |
| Low space rejects writes before the volume is full, and space returns after deletes | `PointStorageSpaceIT`, `PointStorageSpaceDiskFaultIT`, `PointImageRecaptureIT`, `ValueCompactorTest` | — |
| A leader that cannot publish a checkpoint does not hold the group for good | `LeaderHandoverTest`, `SyncProbeTest`, `PointLeaderHandoverIT`, `PointLeaderHandoverCrashIT` (a process for each voter, with kills) | If no voter can publish, or a majority syncs too slowly to elect, the leader stays and refuses writes |
| A request is answered within the submission timeout | `PointScanViewIT`, `PointLeaderHandoverIT` (a late apply), `PointStalledApplyIT` (a stalled apply or log, M1-39, added after the review) | — |
| The group elects a new leader when one voter fails, or when its leader makes no progress | `PointLeadershipIT`, `PointCheckpointCrashIT`, `LeaderProgressWatchTest`, `PointLeaderStallIT`, `PointLeaderStallDiskFaultIT` | A leader whose storage stops answering is stopped only after 30 s (M1-40). A healthy leader stood still for at most 7.7 s under load, measured with stores of up to 4 GiB; larger stores and slower volumes were not measured ([note](2026-12-22-apply-that-never-returns.md#the-longest-pause-under-load)). The stopped process keeps its ports and directory until the volume answers. A new group whose third voter has no entry yet elects none (M1-33). Slow log flushes can cause leader changes (M1-28) |

## Does the randomized install test find the earlier faults?

[install_storm_mutant.py](../../scripts/research/install_storm_mutant.py) takes one fix out of the source; `PointInstallStormIT` then runs with new seeds, three to twelve rounds each, on GitHub runners. The test grew between the runs, so the counts are kept apart.

| Fix taken out | [Run 51066964046](https://github.com/hisardb/hisardb/actions/runs/51066964046), first version | [Run 51070586876](https://github.com/hisardb/hisardb/actions/runs/51070586876), after the review | [Run 51073725367](https://github.com/hisardb/hisardb/actions/runs/51073725367), with purges while the installing voter is cut off |
| --- | --- | --- | --- |
| None | 0 of 36 seeds fail | 0 of 18 | 0 of 18 |
| M1-32 | 4 of 36 | 0 of 9 | 2 of 9 |
| M1-35 | 13 of 36 | 2 of 9 | not run |
| M1-36 | **0 of 36** | **0 of 9** | **0 of 9** |
| M1-37 | 0 of 36 | 0 of 18 | 8 of 27 |

**Gap: the test does not find M1-36.** That fault needs several leader changes during one stalled flush and a leader that loses an unflushed entry. Only a test that drives one follower directly shows it (`RatisAppendAcknowledgementTest`). The other faults are found by some seeds, not by each, so one CI run with three seeds can miss them; the ten closing runs gave thirty, and thirty more with power losses.

**It found M1-41,** which no other test had shown: once in ten runs of the disk fault variant (seed 556253249, [note](2026-12-23-install-answer-past-the-leaders-log.md)). That a fault this rare was still open says that others may be.

## The cost of M1-22's syncs

M1-22 syncs the directory after Ratis creates, renames or deletes a file of its storage. [raft_sync_cost.sh](../../scripts/research/raft_sync_cost.sh) records every sync of three voters under load with the Java flight recorder and groups the syncs by the code that asked for them. Three rounds on a GitHub runner (ext4, [run 51035164782](https://github.com/hisardb/hisardb/actions/runs/51035164782)):

| Load | Puts per second | Syncs of log entries | Syncs added by M1-22 | Their share of all sync time | Longest added sync |
| --- | --- | --- | --- | --- | --- |
| 40,000 Puts of 1 KiB, 64 in flight | 2,132 to 2,307 | 169,638 to 177,882 | 24 to 32 | 0.02% to 0.05% | 3.1 ms |
| 6,000 Puts of 64 KiB, 32 in flight | 576 to 620 | 29,520 to 30,279 | 121 to 133 | 0.6% to 1.2% | 15.9 ms |

The cost follows the number of log segments, not the number of writes. In the worst round the added syncs took 196 ms over all three voters in a run of about 10 s. **Limits:** one runner with a fast disk, three voters on it, no comparison without the syncs. On a loaded disk with 1 MiB entries, M1-24 saw the slowest segment rolls take longer with these syncs (p99 672 ms against 233 ms, [findings](2026-12-09-raft-timing-profile.md#linux-findings-from-m1-24-december-22-2026)); M1-28 is to measure what that does to leader changes.

## Known failures without a cause

- **M1-17:** a child voter once did not exit within 20 s of an orderly stop. Not seen again in 57 Linux copies of the test class.
- **M1-15:** once, on macOS, the group took 23.7 s to accept a Put again after the new leader of a handover was killed; at most 6.5 s in 148 later cases ([note](2026-12-22-leader-at-the-debt-bound.md#the-handover-that-timed-out)).
- **M1-02d3d:** once, a voter stayed at applied index 0 for 30 s in a publication cut test.

## Known limit: a lost voter cannot be replaced

The three voters of a group are fixed for its life. A voter that restarts, lags or finds a damaged checkpoint recovers by itself. A voter whose disk is lost for good, or whose Raft log or identity is damaged, stays out: an empty disk must not take part under the old name, because the voter would forget what it voted and acknowledged. The group then goes on with two voters, and if one of these fails, it accepts no reads or writes until that one returns. If that disk is lost too, only one copy is left, and it may lack acknowledged writes.

Until the milestone [M2B](../ROADMAP.md) the only repair is a new cluster and a copy of the data. There is no tool for that copy yet.

## Not covered by M1

Membership changes, several groups, deployment on Kubernetes or OpenShift, upgrades between versions, TLS, and checkpoints above 4096 files or 1 TiB (M1-13).
