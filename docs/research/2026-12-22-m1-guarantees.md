# M1 guarantees and their evidence

**Purpose.** The list that the M1 closing review needs ([M1-EXIT](../BACKLOG.md)): each guarantee of the one-group reference path, the tests that check it and what they leave open. **Status:** draft of December 22, 2026. It covers M1-35 and M1-36, whose amendments await the maintainer. M1-15 is not included yet.

**How to read it.** All tests run three voters on one host unless a row says otherwise. *Kill* means that a child process is killed. *Power loss* means that a dm-flakey device under the filesystem drops every write that was not synced (ext4 in every such test, XFS only in some); those tests (`*DiskFaultIT`) run only in the Linux disk fault workflow. "By source" means that no test shows it.

## Consistency

| Guarantee | Tests | Gaps |
| --- | --- | --- |
| An acknowledged write is on the logs of a majority and applied by the leader | `PointRpcIT` (reply held behind a follower's log flush and the leader's apply), `PointFollowerFlushIT`, `RatisAppendAcknowledgementTest` | — |
| A follower acknowledges and commits only what it holds durably, in the leader's order | `RatisAppendAcknowledgementTest`, `PointRaftLogStartupSyncDiskFaultIT`, `PointRaftLogTruncationDiskFaultIT` | A server that becomes leader with an old leader's write still queued: by source |
| One vote per term, one leader per term | `PointRaftMetadataDiskFaultIT` (a granted vote survives a power loss), `LeaderElectionServerLockTest` | No cluster test interleaves elections at random |
| A Get sees every write completed before it; an isolated leader serves nothing | `PointLeadershipIT`, `PointRpcIT` (concurrent history checked for linearizability), `PointApplyFailureIT` | **The checked histories are short and have fixed schedules. No long randomized run combines load, partitions, restarts and power loss with a linearizability check.** |
| A retry never applies a mutation twice, also on a new leader, after a restart and after an install | `PointLeadershipIT`, `RocksPointStoreTest`, `PointFollowerInstallIT` and `PointCheckpointCrashIT` (all retry state equal to a healthy voter's) | Clock jumps are tested on the store, not on a cluster whose hosts disagree |
| A scan's pages come from one view; a page can be replayed; failures never look like the end | `ScanPagesTest`, `ScanRegistryTest`, `PointScanRpcIT`, `PointScanViewIT`, `PointStorageIoErrorDiskFaultIT` | One group only, by scope |

## Durability and recovery

| Guarantee | Tests | Gaps |
| --- | --- | --- |
| A voter restarts from its base and log to the committed state after a kill at any step of a checkpoint or purge | `PointCheckpointCrashIT`, `PointPurgeRestartIT`, `PointBaseRestartIT`, `CheckpointPublisherTest` | — |
| The same after a power loss | `PointCheckpointDiskFaultIT`, `PointRestartDiskFaultIT`, `PointUnsyncedStoreDiskFaultIT`, `RaftStorageSyncDiskFaultIT`, `RaftLogStartupCopyDiskFaultIT` | One kernel; a simulated device, no real power cut; not on Kubernetes volumes |
| A follower that lags past a purge installs the leader's base and equals a healthy voter | `PointFollowerInstallIT`, `PointInstallCrashIT`, `PointInstallDiskFaultIT`, `PointInstallRestartIT`, `RaftLogInstallTest` | Loopback only |
| A returning former leader drops only entries that never committed | `PointFollowerInstallIT` (three M1-35 cases), `PointBaseRebuildIT` | Orderly stops, no kill or power loss in these cases |
| A damaged base is rebuilt from a peer; a damaged log, ledger or identity refuses the start | `PointBaseRebuildIT`, `PointRebuildCrashIT`, `PointRebuildDiskFaultIT`, `PointWitnessRestartIT`, `PointRestoreFenceIT` | A voter with a damaged log needs an operator |
| A local I/O error stops the voter instead of serving | `PointStoreFailureDiskFaultIT`, `PointLogFailureDiskFaultIT`, `PointStorageIoErrorDiskFaultIT`, `FailStopExitTest`, `StorageErrorsTest` | The failure paths of M1-22's directory syncs are not injected |

## Availability and space

| Guarantee | Tests | Gaps |
| --- | --- | --- |
| A voter that returns catches up without help from later writes | `PointFollowerInstallIT`, `FollowerInstallTest`, `PointLaggingFollowerIT` | — |
| The log and disk stay bounded with a dead follower | `PointDeadFollowerSpaceIT`, `PointImageSpaceDiskFaultIT`, `PointReplayDebtDiskFaultIT` | — |
| Low space rejects writes before the volume is full, and space returns after deletes | `PointStorageSpaceIT`, `PointStorageSpaceDiskFaultIT`, `PointImageRecaptureIT`, `ValueCompactorTest` | — |
| A leader that cannot publish a checkpoint does not hold the group for good | — | **M1-15, open.** Today the leader refuses writes at its debt bound for as long as no checkpoint publishes |
| The group elects a new leader when one voter fails | `PointLeadershipIT`, `PointCheckpointCrashIT` | A new group whose third voter has no entry yet elects none (M1-33). Slow log flushes can cause leader changes (M1-28) |

## Known failures without a cause

- **M1-17:** a child voter once did not exit within 20 s of an orderly stop. Not seen again in 57 Linux copies of the test class.
- **M1-02d3d:** once, a voter stayed at applied index 0 for 30 s in a publication cut test.

## Not covered by M1

Membership changes, several groups, deployment on Kubernetes or OpenShift, upgrades between versions, TLS, and checkpoints above 4096 files or 1 TiB (M1-13).
