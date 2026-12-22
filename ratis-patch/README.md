# hisardb-ratis-server

Apache Ratis server `${ratis.version}` (3.2.1) with six classes replaced. All are accepted in [ADR 0005](../docs/adr/0005-ratis-append-acknowledgement-patch.md): `RaftServerImpl` by the decision, `SegmentedRaftLog` (M1-12), the three Raft storage classes (M1-22) and `LeaderElection` (M1-23) by its amendments.

## What changes

`org.apache.ratis.server.impl.RaftServerImpl` is the upstream 3.2.1 source with the change in [RaftServerImpl.patch](RaftServerImpl.patch). After the log append of an AppendEntries request completes, the follower computes the highest index of the request (its previous entry, then its entries in order) that the log holds with the same term and durably. Durably means at or below the flush index and below the first index of an append in progress that overlaps the log and may still be truncating it, or at or below the snapshot index. The follower replies with that index as `matchIndex` and commits no further than it, for heartbeats too. It also queues the write of a request in the same hold of the server's monitor that checked the request, checks the term and the previous entry again when the write runs, and answers `NOT_LEADER` when the term has moved by then (M1-25, with a backport of [RATIS-2644](https://issues.apache.org/jira/browse/RATIS-2644)).

Upstream replies with the index of the request's last entry, even when it skipped the append because another request with the same start index was in flight, and commits up to the leader's commit index within the request. A follower can then acknowledge entries it never wrote, or commit entries of an older term that the new leader replaced. While a truncation waits in the log worker, upstream also lets a heartbeat commit entries the follower does not hold durably yet ([research](../docs/research/2026-12-08-ratis-skipped-append.md)). Reported upstream as [RATIS-2877](https://issues.apache.org/jira/browse/RATIS-2877) (the skipped append) and [RATIS-2878](https://issues.apache.org/jira/browse/RATIS-2878) (the pending truncation).

`org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog` is the upstream 3.2.1 source with the change in [SegmentedRaftLog.patch](SegmentedRaftLog.patch). At a restart, `openImpl` starts the log worker with the cache's safe eviction index at the last index in a closed segment, instead of the lower of that index and the snapshot index. The segments closed on disk are complete, so their cache can be evicted and reloaded from the file. The snapshot index is left out because it may cover the open segment, which a roll closes in the cache before the worker renames its file (the window RATIS-923 closed). Upstream takes the lower index, so the replay after a restart could evict no segment above the last snapshot until the worker rolled a new segment, and a voter whose retained log exceeded its heap ran out of memory at every restart. The field comment of `safeCacheEvictIndex` (RATIS-923) describes the maximum of the two; upstream `master` still takes the minimum ([research](../docs/research/2026-12-10-checkpoint-image-limit.md#results), `PointRestartHeapIT`). Reported upstream as [RATIS-2879](https://issues.apache.org/jira/browse/RATIS-2879).

`org.apache.ratis.server.storage.RaftStorageMetadataFileImpl`, `org.apache.ratis.server.storage.RaftStorageImpl` and `org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogWorker` are the upstream 3.2.1 sources with the changes in [RaftStorageMetadataFileImpl.patch](RaftStorageMetadataFileImpl.patch), [RaftStorageImpl.patch](RaftStorageImpl.patch) and [SegmentedRaftLogWorker.patch](SegmentedRaftLogWorker.patch). Upstream never syncs a directory, so a rename or creation in Raft storage is durable only once a later journal commit happens to carry it. The patched classes sync the directory after the rename of `raft-meta` (term and vote, before Ratis replies to a vote or acts on a new term) and of `raft-meta.conf`, after `StartLogSegment` creates a segment, after `FinalizeLogSegment` renames or deletes one, and after `TruncateLog` deletes and renames segments. They also force the open segment after its padding is truncated at a roll, and the file `TruncateLog` truncates. Without the `raft-meta` sync a power loss brought back the old term and vote on ext4, ext4 with fast commits and XFS, so a voter could vote twice in a term ([M1-21 note](../docs/research/2026-12-19-raft-log-metadata-syncs.md), `PointRaftMetadataDiskFaultIT`, `RaftStorageSyncDiskFaultIT`). A failed `TruncateLog` is reported as a log failure instead of being ignored, and a failed `raft-meta` write halts the process with HisarDB's fail-stop status 70 ([ADR 0007](../docs/adr/0007-local-storage-io-errors-fail-stop.md)). Purge deletions stay unsynced. The directory sync opens the directory as a `FileChannel`, which works on Linux and macOS; on Windows, which HisarDB does not target, the open is expected to fail, and every vote would then stop the process. Reported upstream as [RATIS-2890](https://issues.apache.org/jira/browse/RATIS-2890) ([draft](../docs/research/2026-12-19-ratis-directory-sync-jira-draft.md)).

The patched `SegmentedRaftLogWorker` also logs each segment roll with the time of each step, and it and `RaftStorageMetadataFileImpl` warn about a log flush, file or directory force, segment creation, wait to queue a log task, or term and vote write that takes 50 ms or more (M1-24, [research note](../docs/research/2026-12-21-space-test-failures.md)). These logs change no behavior.

After an install, the patched `SegmentedRaftLogWorker` runs the queued log tasks before it moves to the installed position; upstream clears them, and the follower then waits for their futures for good. If the log ends above the installed position, the worker goes on after the log's end (M1-30, proposed).

`org.apache.ratis.server.impl.LeaderElection` is the upstream 3.2.1 source with the change in [LeaderElection.patch](LeaderElection.patch), a backport of [RATIS-2761](https://issues.apache.org/jira/browse/RATIS-2761) (apache/ratis commit 99e135afba). Upstream 3.2.1 increments the candidate's term, votes for itself and persists both, and checks the election's outcome, under the monitor of a per-election adapter instead of the server's, so a vote request could interleave with them. The patched class takes the server's monitor there, as `requestVote` and the role changes do, and a won election becomes leader in the same hold of the monitor that checked its term; upstream, `master` included, releases the monitor first, so a newer term, a vote in it and a new candidacy could come in between, and the old election would make the server leader of a term it did not win ([RATIS-2891](https://issues.apache.org/jira/browse/RATIS-2891)). Unlike upstream `master`, the shutdown on a `NOT_IN_CONF` or `SHUTDOWN` result stays outside the monitor, as in 3.2.1, because `close` waits for threads that take it (`LeaderElectionServerLockTest`).

Every other class and resource is the unmodified content of the upstream `ratis-server-3.2.1.jar`: the build unpacks it without the replaced classes, inner classes included, and compiles the patched sources in their place. The server module excludes `org.apache.ratis:ratis-server` and bans it with the enforcer, so the unpatched class cannot reach the classpath through `ratis-grpc` or `ratis-metrics-default`.

## Maintenance

* The patches are tied to `ratis.version`. Changing that version requires new patched sources from the new tag and a rerun of `RatisAppendAcknowledgementTest`, `LeaderElectionServerLockTest`, `PointRestartHeapIT`, `PointRaftMetadataDiskFaultIT` and `RaftStorageSyncDiskFaultIT`, which fail on the unpatched classes (the last two need the Linux disk fault workflow).
* The runtime dependencies listed in [pom.xml](pom.xml), `ratis.thirdparty.version` and `ratis.slf4j.version` repeat the upstream `ratis-server` POM of the same version and must follow it.
* To check that each source is the upstream file plus its patch:

```
curl -sfL -o /tmp/RaftServerImpl.java \
  https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/impl/RaftServerImpl.java
patch -o /tmp/RaftServerImpl.patched /tmp/RaftServerImpl.java ratis-patch/RaftServerImpl.patch
diff /tmp/RaftServerImpl.patched ratis-patch/src/main/java/org/apache/ratis/server/impl/RaftServerImpl.java
curl -sfL -o /tmp/SegmentedRaftLog.java \
  https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/raftlog/segmented/SegmentedRaftLog.java
patch -o /tmp/SegmentedRaftLog.patched /tmp/SegmentedRaftLog.java ratis-patch/SegmentedRaftLog.patch
diff /tmp/SegmentedRaftLog.patched ratis-patch/src/main/java/org/apache/ratis/server/raftlog/segmented/SegmentedRaftLog.java
for c in impl/LeaderElection raftlog/segmented/SegmentedRaftLogWorker storage/RaftStorageImpl storage/RaftStorageMetadataFileImpl; do
  n=$(basename $c)
  curl -sfL -o /tmp/$n.java \
    https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/$c.java
  patch -o /tmp/$n.patched /tmp/$n.java ratis-patch/$n.patch
  diff /tmp/$n.patched ratis-patch/src/main/java/org/apache/ratis/server/$c.java
done
```

* Remove each patch once an upstream release fixes its defect and HisarDB moves to it: `RaftServerImpl` with RATIS-2877, RATIS-2878, RATIS-2644 and a fix of the M1-25 write order, `SegmentedRaftLog` with RATIS-2879, `LeaderElection` with RATIS-2761 and RATIS-2891, and the three Raft storage classes with RATIS-2890.

The source is under the Apache License 2.0, like the rest of Ratis; the unpacked jar keeps its `META-INF/LICENSE` and `META-INF/NOTICE`.
