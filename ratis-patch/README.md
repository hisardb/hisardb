# hisardb-ratis-server

Apache Ratis server `${ratis.version}` (3.2.1) with two classes replaced. Both are accepted in [ADR 0005](../docs/adr/0005-ratis-append-acknowledgement-patch.md), the second (M1-12) by its amendment.

## What changes

`org.apache.ratis.server.impl.RaftServerImpl` is the upstream 3.2.1 source with the change in [RaftServerImpl.patch](RaftServerImpl.patch). After the log append of an AppendEntries request completes, the follower computes the highest index of the request (its previous entry, then its entries in order) that the log holds with the same term and durably. Durably means at or below the flush index and below the first index of an append in progress that overlaps the log and may still be truncating it, or at or below the snapshot index. The follower replies with that index as `matchIndex` and commits no further than it, for heartbeats too.

Upstream replies with the index of the request's last entry, even when it skipped the append because another request with the same start index was in flight, and commits up to the leader's commit index within the request. A follower can then acknowledge entries it never wrote, or commit entries of an older term that the new leader replaced. While a truncation waits in the log worker, upstream also lets a heartbeat commit entries the follower does not hold durably yet ([research](../docs/research/2026-12-08-ratis-skipped-append.md)). Reported upstream as [RATIS-2877](https://issues.apache.org/jira/browse/RATIS-2877) (the skipped append) and [RATIS-2878](https://issues.apache.org/jira/browse/RATIS-2878) (the pending truncation).

`org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog` is the upstream 3.2.1 source with the change in [SegmentedRaftLog.patch](SegmentedRaftLog.patch). At a restart, `openImpl` starts the log worker with the cache's safe eviction index at the last index in a closed segment, instead of the lower of that index and the snapshot index. The segments closed on disk are complete, so their cache can be evicted and reloaded from the file. The snapshot index is left out because it may cover the open segment, which a roll closes in the cache before the worker renames its file (the window RATIS-923 closed). Upstream takes the lower index, so the replay after a restart could evict no segment above the last snapshot until the worker rolled a new segment, and a voter whose retained log exceeded its heap ran out of memory at every restart. The field comment of `safeCacheEvictIndex` (RATIS-923) describes the maximum of the two; upstream `master` still takes the minimum ([research](../docs/research/2026-12-10-checkpoint-image-limit.md#results), `PointRestartHeapIT`). Reported upstream as [RATIS-2879](https://issues.apache.org/jira/browse/RATIS-2879).

Every other class and resource is the unmodified content of the upstream `ratis-server-3.2.1.jar`: the build unpacks it without the `RaftServerImpl` and `SegmentedRaftLog` classes and compiles the patched sources in their place. The server module excludes `org.apache.ratis:ratis-server` and bans it with the enforcer, so the unpatched class cannot reach the classpath through `ratis-grpc` or `ratis-metrics-default`.

## Maintenance

* The patches are tied to `ratis.version`. Changing that version requires new patched sources from the new tag and a rerun of `RatisAppendAcknowledgementTest` and `PointRestartHeapIT`, which fail on the unpatched classes.
* The runtime dependencies listed in [pom.xml](pom.xml), `ratis.thirdparty.version` and `ratis.slf4j.version` repeat the upstream `ratis-server` POM of the same version and must follow it.
* To check that the source is the upstream file plus the patch:

```
curl -sfL -o /tmp/RaftServerImpl.java \
  https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/impl/RaftServerImpl.java
patch -o /tmp/RaftServerImpl.patched /tmp/RaftServerImpl.java ratis-patch/RaftServerImpl.patch
diff /tmp/RaftServerImpl.patched ratis-patch/src/main/java/org/apache/ratis/server/impl/RaftServerImpl.java
curl -sfL -o /tmp/SegmentedRaftLog.java \
  https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/raftlog/segmented/SegmentedRaftLog.java
patch -o /tmp/SegmentedRaftLog.patched /tmp/SegmentedRaftLog.java ratis-patch/SegmentedRaftLog.patch
diff /tmp/SegmentedRaftLog.patched ratis-patch/src/main/java/org/apache/ratis/server/raftlog/segmented/SegmentedRaftLog.java
```

* Remove each patch once an upstream release fixes its defect and HisarDB moves to it: `RaftServerImpl` with RATIS-2877 and RATIS-2878, `SegmentedRaftLog` with RATIS-2879.

The source is under the Apache License 2.0, like the rest of Ratis; the unpacked jar keeps its `META-INF/LICENSE` and `META-INF/NOTICE`.
