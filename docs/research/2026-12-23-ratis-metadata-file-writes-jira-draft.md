# Apache Ratis issue draft: `raft-meta.conf` and `raft-meta` can be left unreadable

Status: **filed** by the maintainer on December 23, 2026 (UTC) as [RATIS-2905](https://issues.apache.org/jira/browse/RATIS-2905); the filed issue is authoritative. Evidence: the M1-47 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-whole-raft-metadata-files-m1-47-approved-by-the-maintainer-on-december-23-2026). A search of the RATIS project for `raft-meta` on December 23, 2026 found no open report of either cause.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major (the server cannot start again without a repair by hand)

**Summary:** Two threads can write `raft-meta.conf` through the same temporary file, and a failed write renames a partial file over the good one

**Affects versions:** 3.2.1 (reproduced); 3.3.1 not checked; master at commit 7eba84eb8d (December 23, 2026), by source inspection only, not run.

**Related:** RATIS-1439 (`raft-meta` file empty, closed as not reproducible).

### Description

**1. Two writers.** `RaftStorageImpl.writeRaftConfiguration` is called by the `StateMachineUpdater` when it applies a configuration entry (`RaftServerImpl`), and by the thread that handles an install notification (`SnapshotInstallationHandler`), which writes the leader's configuration. Nothing orders the two. Both open `raft-meta.conf.tmp`, write it and rename it to `raft-meta.conf`. If they overlap, their bytes mix in the one temporary file, and the first rename gives the mixture its final name. The proto of a notification and that of a log entry differ in length, so the result does not parse.

**2. A failed write.** `writeRaftConfiguration` and `RaftStorageMetadataFileImpl.atomicWrite` use `AtomicFileOutputStream` in a try-with-resources statement. If a write throws, for example on a full volume, `close()` still runs and renames the partial or empty temporary file over the good one. The class has `abort()` for this case, and its comment says so, but neither caller uses it. On master `writeBootstrapConfiguration` has the same form.

In both cases the running server shows nothing, or only the failed write. The next start fails to read the file, and so does every later one.

### How it was found and reproduced

A randomized test of HisarDB with three processes and four groups on 3.2.1 kills all servers after a follower installed a snapshot. In 2 of 6 such runs a server did not start again: `Protocol message contained an invalid tag`. A check of the files after each kill showed `127.0..1` and `poiin--1122` in place of an address and two names. The second cause was found by review.

[RaftConfigurationFileTest](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/RaftConfigurationFileTest.java) repeats both without a cluster: two threads that write 50 times each, and a process with a file size limit of 1 KiB.

### Suggested fix

- Order the writes of `raft-meta.conf` with a lock of the storage.
- After a failed write call `abort()` instead of `close()`:

```java
final AtomicFileOutputStream out = new AtomicFileOutputStream(file);
try {
  out.write(content);
} catch (Throwable t) {
  out.abort();
  throw t;
}
out.close();
```

HisarDB carries both for 3.2.1 in [RaftStorageImpl.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/RaftStorageImpl.patch) and [RaftStorageMetadataFileImpl.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/RaftStorageMetadataFileImpl.patch) (the parts marked M1-47).
