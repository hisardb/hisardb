# Apache Ratis issue draft: closing the log can wait for its own cache eviction for good

Status: **not filed.** [RATIS-2719](https://issues.apache.org/jira/browse/RATIS-2719) reports the same deadlock and is fixed for 3.4.0. Its fix is not the one suggested here: [commit 68d2167](https://github.com/apache/ratis/commit/68d21674cc35df1078467ad19fe0975baa55b8cd) moves `cacheEviction.close()` in front of the lock, which the section "Suggested fix" calls not enough. The case that remains is a caller that already holds the lock (`addIOTask`, M1-58). An earlier version of this line called the two changes the same, which was wrong; the maintainer found that on December 26, 2026. Evidence: the M1-57 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-the-log-closes-while-its-cache-eviction-waits-for-the-lock-m1-57-approved-by-the-maintainer-on-december-25-2026).

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major (a division never finishes closing; no data is lost)

**Summary:** SegmentedRaftLog.close() deadlocks with the cache eviction thread

**Affects versions:** 3.2.1 (reproduced with its unchanged `close()` and `checkAndEvictCache()`). Other releases were not examined.

### Description

`SegmentedRaftLog.close()` takes the log's write lock and calls `cacheEviction.close()` while it holds the lock. `AwaitToRun.close()` interrupts the eviction thread and joins it without a time limit.

If the eviction thread has just been signaled and `cache.shouldEvict()` is true, it is in `checkAndEvictCache()` and waits for the same write lock. `writeLock()` calls `Lock.lock()`, which does not heed the interrupt. The closing thread waits for the eviction thread, and the eviction thread waits for the lock that the closing thread holds. Neither ends, and `RaftServerImpl.close()` does not return.

`shouldEvict()` is true whenever more closed segments are cached than `raft.server.log.segment.cache.num.max` (6 by default), which is the case after each roll of a log that has been written for a while. The window is short: the log has to close right after a segment was rolled.

### Stack traces

```
"main" WAITING
  java.lang.Thread.join
  org.apache.ratis.util.AwaitToRun.close(AwaitToRun.java:102)
  org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog.close

"...-cacheEviction-AwaitToRun" WAITING
  java.util.concurrent.locks.ReentrantReadWriteLock$WriteLock.lock
  org.apache.ratis.util.AutoCloseableLock.acquire(AutoCloseableLock.java:45)
  org.apache.ratis.server.raftlog.RaftLogBase.writeLock(RaftLogBase.java:377)
  org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog.checkAndEvictCache
  org.apache.ratis.util.AwaitToRun$RunnableImpl.run(AwaitToRun.java:55)
```

### How to reproduce

Hold the log's write lock in a thread, append entries until a segment rolls with more cached segments than the limit, wait until the eviction thread asks for the lock, and call `close()` from the same thread. The test is [RaftLogCloseTest](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/RaftLogCloseTest.java).

### Suggested fix

Let `checkAndEvictCache()` take the lock with `tryWriteLock(timeout)`, which heeds the interrupt, and return with the interrupt flag set if it is interrupted. Moving `cacheEviction.close()` out of the locked block is not enough, because `close()` may be called by a thread that already holds the log's write lock: `SegmentedRaftLogWorker.addIOTask` closes the server from the appending thread. (That path has further joins under the lock, which this fix does not touch.)

HisarDB carries this for 3.2.1 in [SegmentedRaftLog.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/SegmentedRaftLog.patch) (the part marked M1-57).
