# Apache Ratis issue draft: Raft storage renames and creations without a directory sync

Status: **filed** by the maintainer on December 21, 2026 as [RATIS-2890](https://issues.apache.org/jira/browse/RATIS-2890); the filed issue is authoritative. Evidence: [M1-21 research note](2026-12-19-raft-log-metadata-syncs.md) and the M1-22 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-directory-syncs-in-raft-storage-m1-22-accepted-maintainer-approval-december-19-2026).

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Critical (a server can vote twice in one term after a power loss)

**Summary:** RaftStorage never syncs a directory, so after a power loss a server can lose the term and vote it acted on, and segment renames, creations and truncations

**Affects versions (reproduced):** 3.2.1

**Affects versions (by source inspection only, not run):** master at the time of writing (no directory sync in `AtomicFileOutputStream`, `RaftStorageMetadataFileImpl`, `RaftStorageImpl` or `SegmentedRaftLogWorker`). Other releases were not examined.

**Environment of the reproduction:** Java 25, Linux 7.0 x86-64 (GitHub Actions ubuntu runner), ext4 with default options, ext4 with `fast_commit`, and XFS, each on a device-mapper device whose writes can be dropped to model a power loss.

### Description

`RaftStorageMetadataFileImpl.atomicWrite` writes `raft-meta` (term and votedFor) through `AtomicFileOutputStream`: it writes a temporary file, forces it at close and renames it over the old file. `RaftStorageImpl.writeRaftConfiguration` writes `raft-meta.conf` the same way. Neither syncs the directory, and nothing else does. A rename is durable only once its directory is synced; fsync(2) on the file does not promise it.

`RaftServerImpl.requestVote` grants the vote, calls `persistMetadata` and replies. `ServerState.initElection` persists the term and self-vote before the candidate sends its requests, and `changeToFollowerAndPersistMetadata` persists a newer term. So a server replies, or acts, as soon as the temporary file is synced and renamed, while the rename may still be only in memory. After a power loss the server restarts with the old term and vote and can grant a second vote in a term it already voted in, which lets two leaders be elected in one term.

`SegmentedRaftLogWorker` has the same gap for log segments: `StartLogSegment` creates a file, `FinalizeLogSegment` truncates the preallocated padding (at stream close) and renames or deletes the file, and `TruncateLog` truncates, deletes and renames files, all without a directory sync and, for the truncations, without forcing the file.

### Reproduction

1. A probe writes `raft-meta` exactly as Ratis does (temporary file, force, rename) on a device whose writeback is held, then drops every write that has not reached the device and remounts. On ext4, ext4 with `fast_commit` and XFS the old `raft-meta` came back in 15 of 15 runs, also after a later synced append into preallocated space. With a directory sync after the rename the new file survived.
2. The same cut right after `RaftStorage.getMetadataFile().persist(...)` or `RaftStorageImpl.writeRaftConfiguration(...)` on 3.2.1: the new file was lost in 30 of 30 cases across the three filesystems; with the fix below it was kept in 30 of 30.
3. Three servers. A follower refuses AppendEntries but answers vote requests; the third server refuses the follower's own vote requests. The leader is killed; the third server wins the next term with the follower's vote. The follower's device then loses power. On 3.2.1 its `raft-meta` afterwards held the older term in 5 of 5 runs; with the fix, the term and vote it granted. Without the append block the vote survived on 3.2.1, because the new leader's first entry rolls the follower's log into a new segment file whose sync commits the filesystem journal, carrying the earlier rename; the window is from the vote reply to the follower's first write in the new term.
4. A follower truncation followed by a power cut on ext4 without a journal: in one of five runs on 3.2.1 the cut kept a roll's rename but not its padding truncation, and the restarted server found a closed segment longer than its entries.

### Suggested fix

Sync the parent directory after each such change, before the server acts on it:

```java
static void forceDirectory(File dir) throws IOException {
  try (FileChannel channel = FileChannel.open(dir.toPath(), StandardOpenOption.READ)) {
    channel.force(true);
  }
}
```

- `RaftStorageMetadataFileImpl.atomicWrite` and `RaftStorageImpl.writeRaftConfiguration`: after the stream is closed (the rename).
- `SegmentedRaftLogWorker.StartLogSegment`: after the file is created, before the first entry of the segment is written.
- `FinalizeLogSegment`: force the open segment file after the stream close truncated it, rename or delete it, then sync the directory.
- `TruncateLog`: force the truncated file, and sync the directory after the deletions and the rename, before the flush index is raised.

Two related failure paths, which matter once these syncs can fail:

- `SegmentedRaftLogWorker.run` ignores an `IOException` from a task whose end index is below `lastWrittenIndex`. A `TruncateLog` ends below it until it lowers it, so a failed truncate, delete, rename or sync of a truncation is ignored, and the worker fails only at the next write, with an `IllegalStateException`. We report it as a log failure (`notifyLogFailed`).
- `requestVote`, `initElection` and `changeToFollower` change the term and vote in memory before `persistMetadata`, and persist again only when they change. After a failed write the server keeps acting on a term its disk may not hold; a power loss then takes it back. We stop the process on such a failure.

`AtomicFileOutputStream` itself could sync the directory after its rename, which covers both metadata files and its other users. Java on Windows is not expected to open a directory as a `FileChannel`, so the sync would likely need to be skipped there (not checked here; HisarDB targets Linux).

We run this change on 3.2.1. The cost is one directory sync per term or vote change, per configuration write and per segment creation, roll and truncation; none per entry.

### Related

- RATIS-2761 (fixed on master after 3.3.1): `LeaderElection` persisted the candidate's term and vote under a lock other than the server's. In 3.2.1 a vote request can therefore persist `raft-meta` at the same time, and both writers use the same temporary file; we also serialize `RaftStorageMetadataFileImpl.persist`.

- HisarDB also found that the restart starts the flush index at the last loaded entry without a sync ([draft](2026-12-18-ratis-startup-flush-index-draft.md)), filed as [RATIS-2889](https://issues.apache.org/jira/browse/RATIS-2889).
