# Point RPC reference profile

The M1 reference profile runs one fixed Ratis group with loopback-only RPCs and a dedicated directory for each voter. It accepts binary Put, Get and Delete through the [v1 schema](../../protocol/src/main/proto/hisardb/v1/point.proto). The integration harness provisions a new group ID and incarnation and submits the incarnation and initial admission clock as a committed bootstrap. Every point operation, including Get, then submits its own Ratis write request to the local node. A missing key returns the missing arm. An empty stored value returns the value arm with zero bytes.

The server uses Apache Ratis 3.2.1 with one patched class, `RaftServerImpl`, from the [`hisardb-ratis-server`](../../ratis-patch/README.md) module, so that a follower acknowledges and commits only entries it holds durably with the leader's terms ([ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md); `RatisAppendAcknowledgementTest`). It uses the Ratis default metrics provider, RocksDB JNI 9.10.0, and the gRPC Java 1.86.0 shaded Netty transport. The Ratis log uses synchronous segmented storage. Storage writes the value effect, retry state and term/index together in a WAL-enabled synchronous RocksDB batch. Get captures the value during ordered application before syncing its marker. The point service rejects invalid fields before submission and caps the inbound message at 2 MiB. Application rejections expose the [specified status and reason](../specifications/point-api.md#deadlines-results-and-sdk-retries) through the gRPC status code and the ASCII `hisardb-reason` trailer. A deadline can expire after submission while the command is still eligible to commit.

## Persisted formats

The internal command envelope is independent of the public RPC wire format. It starts with four ASCII bytes `HSDB`, a one-byte version and a one-byte kind. Version 1 uses the fields below. Lengths are four-byte big-endian integers followed by the exact bytes. Clock samples are eight-byte big-endian integers constrained to the unsigned 48-bit millisecond range. The decoder rejects unsupported versions, unknown kinds, malformed fields and trailing bytes.

| Kind | Tag | Fields in order |
| --- | --- | --- |
| Bootstrap | 0 | 16-byte incarnation, clock sample |
| Get | 1 | Length-prefixed key |
| Put | 2 | Length-prefixed key, 16-byte incarnation, 16-byte mutation ID, clock sample, length-prefixed value |
| Delete | 3 | Length-prefixed key, 16-byte incarnation, 16-byte mutation ID, clock sample |

The RocksDB `values` column family uses raw keys and values and the default unsigned bytewise comparator. The `outcomes` family stores each key followed by its 16-byte mutation ID, with the canonical SHA-256 digest as its value. The `expiry` family prefixes this outcome key with the eight-byte big-endian expiry time. The default column family's `point-state` record holds the four-byte format and policy version, 16-byte incarnation, eight-byte term, index and watermark, and four-byte occupancy, in that order. Its watermark is `-1` until a bootstrap commits.

Later versions of the envelope and what they add are described in `PointCommandCodec`. Two kinds are not in the table: ScanMarker (4) and [Succeed](#the-end-of-a-group) (5). The `succession` record of the default column family exists only in the store of a group that has ended.

## Verification

Run `mvn clean verify` on JDK 25. The reactor runs the wire, command, RocksDB and Ratis adapter tests, then a [loopback integration test](../../server/src/test/java/io/github/hisardb/point/PointRpcIT.java) through real gRPC and three Ratis voters. The protocol-only build is `mvn -pl protocol clean verify`.

The M1-01b clean reactor build passed 18 unit tests and one integration test on Java 25.0.2 and macOS ARM64. The unit tests cover the published fingerprint vector, command version rejection, contiguous application, persistent marker inspection after orderly close, retry capacity and bounded pruning. The integration test checks omitted values, exact and oversized payloads, empty and missing results, conflicting concurrent retries, and consensus behavior with one and then two closed voters. It also verifies that the peer transport rejects an admin request.

Fresh genesis requires a new directory. An existing voter opens through the [retained-log recovery path](#restart-from-the-retained-log). Snapshot installation and membership changes are disabled. A voter publishes [local checkpoints](#local-checkpoints-in-the-node) and can [restart from one](#restart-from-the-published-base). The unit and integration tests pass on Linux x86-64 in [CI](../development/java-build.md#continuous-integration). Kubernetes/OpenShift runtime validation remains pending. The initial integration test runs all three voters in one JVM and exercises orderly peer shutdown.

## State machine sync policy

M1-18 implements [ADR 0010](../adr/0010-state-machine-sync-policy.md). The store writes each applied entry as one WAL-enabled RocksDB batch without a sync. A Put is acknowledged after its entry is durable in a quorum of Raft logs and applied in the leader's store. The store syncs its WAL at four points, and a failure at any of them fails stop, whatever its status:

| Sync point | When | A failure |
| --- | --- | --- |
| `OPENED` | A new genesis generation, or a generation restored from a checkpoint, before it is used; an install reload retires the generation it replaces only after this sync | Fails the start, or stops the node with `Reopening from the installed base failed` |
| `REPLAY_END` | Once, when the restart replay reaches its serving fence, before the applied index moves there and reads are served | `Point storage failed` |
| `CAPTURE` | Before each checkpoint capture, under the store monitor | `Point storage failed while checkpointing` |
| `CLOSE` | At an orderly close, before the store closes | `Point storage failed to sync at an orderly close` |

Sections below that describe a "synchronous RocksDB batch" record evidence taken before M1-18.

A write error of the store's device now surfaces at the next sync point, a memtable flush or the restart, not at the write itself: the write succeeds in the page cache. After a power loss, the old generation's WAL may lose any number of batches written after its last sync. Every store generation enables RocksDB's `track_and_verify_wals_in_manifest`, so its MANIFEST records a WAL file's synced size once a sync covers the file after a memtable switch closed it: a flush's sync of closed files, or a store sync point. The restart's witness check ([ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) rule 3, amended) refuses damage below such a size and accepts the complete batches before the first damaged record. RocksDB 9.10.0 never records the size of the active WAL file, nor of a closed file before such a sync, so damage there drops the witness instead of refusing. Every open of a generation, read-only ones included, sets the same option: a read-only open without it crashes RocksDB 9.10.0 on a MANIFEST that tracks WAL files.

Tests: `RatisPointStateMachineTest` and `RocksPointStoreTest` fail each sync point; `ManifestWalsTest` reads the MANIFEST that RocksDB 9.10.0 writes and synthetic edge cases; `PointRecoveryWitnessTest`, `PointWitnessRestartIT` and `PointRestartIT` cover the amended witness rule; `PointUnsyncedStoreDiskFaultIT` cuts power under sustained writes on the disk fault runner.

Evidence at `297fa7f`: CI [run 50243930754](https://github.com/hisardb/hisardb/actions/runs/50243930754) passed 382 tests on Linux x86-64; the full disk fault suite, [run 50243938532](https://github.com/hisardb/hisardb/actions/runs/50243938532), passed 58 tests in 11 classes on Linux 7.0.0-1020-azure; `mvn -o clean verify` passed the same 382 on macOS ARM64. In `PointUnsyncedStoreDiskFaultIT` each cut dropped 496 to 608 sectors, and after a memtable switch the closed WAL file shrank from about 39 KB to 4,096 B while the newer file kept its synced batches; every victim restarted and converged. In those cases RocksDB's strict read accepted the old generation on its own, so the witness check did not run there: a whole record cut short at the end of a file reads as its end, and RocksDB 9.10.0 does not check the sequence gap to the next file. The witness check on RocksDB's own files is covered by `PointRecoveryWitnessTest` and `ManifestWalsTest`. In `PointStoreFailureDiskFaultIT` both roles failed stop at the capture sync (`While fdatasync: ... 000004.log: Input/output error`). The restart replay at the debt bound applied 71,684 small entries in 1.7 s, 41,269 entries per second, against 64,760 in 25.8 s with a sync per entry in M1-16; reads were ready after 2.9 s. [Probe run 50243942249](https://github.com/hisardb/hisardb/actions/runs/50243942249) on the implementation: 1,461 to 1,927 Puts per second without the store sync and 601 to 746 with it restored by reflection, no rejected Put.

## Acknowledgement boundaries

On December 6, 2026, the M1-02a clean reactor build passed 18 unit tests and two integration tests on Java 25.0.2 and macOS ARM64. The acknowledgement test bootstrapped a fresh three-voter group, stopped one follower and verified that the remaining majority could serve Get. It then followed one Put, identified by its full persisted command and log index, across two controlled pauses.

| Held operation | Verified observation |
| --- | --- |
| Remaining follower log flush | The leader had flushed its own log entry. The follower's flush index and the leader's committed and applied indexes stayed below the Put index. The leader's apply gate had not been entered, and the gRPC client was still waiting. |
| Leader's synchronous RocksDB batch | The follower had flushed the entry and the leader had committed it. The batch and its marker were staged, the applied index stayed below the Put index, and the gRPC client was still waiting. |
| Both operations released | Put acknowledged and a fresh Get returned the written bytes. After orderly shutdown a read-only RocksDB inspection found the same value and mutation fingerprint, with a durable marker covering the Put. |

The follower gate blocks in Ratis 3.2.1's inline `DataApi.flush` callback before the synchronous log output flush. The leader gate blocks immediately before the WAL-enabled synchronous RocksDB write. The test observes the gRPC reply and the relevant indexes. [Ratis log worker](https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/raftlog/segmented/SegmentedRaftLogWorker.java)

```sh
mvn '-Dit.test=PointRpcIT#putWaitsForFollowerFlushAndLeaderBatchSync' verify
```

## Leadership and apply failures

M1-02b exercised the following histories on three local voters on macOS ARM64 with Java 25.0.2.

| History | Verified observation |
| --- | --- |
| Pause a committed Put before the leader's synchronous RocksDB write, then inject an I/O exception with a Get waiting at the same endpoint | Both calls remained pending during the pause and returned `INTERNAL` after the failure. A replacement leader could read the committed value. After reconnecting, the failed voter observed later committed entries. Its read-only store inspection still showed the exact preceding application index and no value or retry fingerprint for the failed batch. |
| Hold application of an overwrite at a follower while the other voters continue | The majority returned the new bytes. A direct Get on the lagging follower produced no successful reply. After release, the follower advanced its applied index. |
| Suppress a successful Put acknowledgement at the gRPC server, then isolate the original leader in both Raft message directions | The original point endpoint remained live but produced no successful direct Get after isolation or after the replacement acknowledged an overwrite. The new leader read the first value before overwriting it. Two retry calls with the exact first request acknowledged without undoing the overwrite. A changed payload under the same mutation ID returned a conflict. A previously retired ID remained expired on the replacement with a lower clock sample. |
| Issue concurrent successful Put, Get, and Delete calls on a fresh key after election, then read again | The checker found a sequential ordering consistent with all invocation and response boundaries and observed values. It distinguishes a missing key from a present zero-byte value. Negative checker tests reject a stale read after a completed write and the wrong presence result. |

The partition rejects Raft messages per receiver, including messages on an already open replication stream. The lost-reply fault is injected at the gRPC response boundary after application produces its success. The single-key history is bounded and the run emits its invocation and response sequence numbers. Restart, snapshot installation, and process or device loss remain outside these histories. [gRPC fault injection and interceptors](https://grpc.io/docs/guides/interceptors/)

One recorded run, in invocation order, returned missing Get (0–6), missing Get (1–5), Put of empty bytes (2–7), Delete (3–9), Put of hex `0180` (4–8), and missing Get (10–11). One valid sequential order by invocation number is 1, 0, 2, 4, 3, 10.

```sh
mvn '-Dit.test=PointApplyFailureIT,PointLeadershipIT' verify
```

## Restart from the retained log

The reference voter durably records its group, incarnation, local voter and exact fixed peer configuration in `voter-genesis`. An exclusive lock covers validation, Ratis startup, replay and shutdown. The manifest requires the configured identity to match. Voter directories from before the manifest was introduced require an independently validated migration. This profile provides no migration command.

Recovery preflights the existing Ratis 3.2.1 term, vote, configuration and contiguous segmented log from index zero before invoking Ratis recovery. The [witness ledger](#witness-ledger-and-torn-store-wal-tails) and any old RocksDB generations, inspected read-only, give the last durable term/index positions. Each witnessed position must exist at the same term in the retained log. This rejects a suffix loss even at a valid record boundary when it contradicts the prior applied position. Evidence of missing metadata, gaps, corruption or a nonzero torn tail fences startup. A voter that once started and has an empty Raft directory is rejected; one whose [first start](#a-first-start-that-was-cut-short) was cut short starts again. [Ratis storage recovery](https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/storage/RaftStorageImpl.java)

Ratis establishes commitment and supplies the ordered replay into a new `points-replay-*` RocksDB generation. The prior generation provides a position check only. The node waits for the existing committed bootstrap and the validated startup prefix before accepting point operations, and each Get still requires a new committed marker. If initial formation was interrupted before any bootstrap committed, this recovery path keeps the group fenced. After the check a restart retires the old generations ([below](#witness-ledger-and-torn-store-wal-tails)), so it needs space for one generation, not one per restart. Coordinated storage loss or rollback of the log and its witnesses, snapshot recovery, and device-level durability remain outside the verified profile.

The [process termination test](../../server/src/test/java/io/github/hisardb/point/PointRestartIT.java) runs three voters in separate JVMs. It forces the original leader process down at each boundary below, elects another leader, and checks the newly built RocksDB generation after the original voter rejoins.

| Process cut | Recorded target index | Recorded flush / commit / apply indexes | Verified result |
| --- | --- | --- | --- |
| Local log entry flushed, without quorum commitment | 9 | 9 / 8 / 8 | The surviving majority and the replayed store had no value or retry outcome for the uncommitted Put. A previously acknowledged value survived. |
| Committed Put held before the synchronous RocksDB batch | 9 | 10 / 10 / 8 | The new leader read the committed value. After an overwrite, retrying the original request acknowledged without replacing the later value. The restarted voter rebuilt the value, watermark, applied marker and retry fingerprints. |
| Synchronous batch applied, successful reply held | 9 | 10 / 10 / 9 | Both the new leader and the restarted voter preserved the committed result and retry behavior. The original caller received no successful response. |

The single-voter case also serves a committed read after rebuilding from its own retained log. It rejects missing hard state, a missing log and a truncated suffix without reformatting the voter. Validation ran on macOS ARM64 with Java 25.0.2.

```sh
mvn '-Dit.test=PointRestartIT' verify
```

## Witness ledger and torn store WAL tails

[ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) decisions 1 to 3 (M1-04e). The voter keeps its applied-position witnesses in `point-witnesses` in the voter directory instead of in old store generations. The file holds a magic number, format version 1, the incarnation, up to 4,096 `(term, index)` positions in index order and a SHA-256 of the rest. It is replaced as a whole through a temporary file, fsync, rename and directory fsync. A ledger that is present but damaged, of another incarnation or of an unknown format refuses the start, and so does a voter directory with neither the ledger nor its genesis generation `points`.

A restart first syncs every file of the retained Raft log and the directories that name them (M1-19). Ratis 3.2.1 starts its log worker with the flush index at the last entry it finds, without a sync, and the voter acknowledges up to that index, so entries that a killed process left only in the page cache could otherwise count toward a commit that a power loss undoes. A sync error fails the start. The [startup sync test](../../server/src/test/java/io/github/hisardb/point/PointRaftLogStartupSyncDiskFaultIT.java) builds that state on a disk fault device and checks that an entry the restarted voter reports flushed survives a power cut. A sync alone cannot help after a log sync that failed: Linux marks the pages of the failed writeback clean and keeps their content in the page cache, so a process restarted on the same kernel, as a container restarted on its node is, reads entries the device never received, and its sync succeeds without writing them. ADR 0007's fail stop does not clear the page cache. So the restart first replaces each open segment (`log_inprogress_*`) with a copy in a new file, synced before the rename (M1-20, M1-31). Rewriting it in place is not enough: if the failed sync had to allocate blocks, ext4 reported the rewrite as synced and still lost the data ([measurement](../research/2026-12-19-failed-log-sync.md#correction-new-blocks-m1-31)). Only an open segment can hold such pages, because the writes that wait are synced before any other task and a failed sync fails stop before Ratis closes the segment; the Raft properties refuse a tuning that would change this. The extra cost is one open segment per start, at most 32 MiB. A volume without room for the copy keeps the segment if a direct read shows that the device holds the same bytes, and otherwise refuses the start. Only ext4 and XFS are trusted with that read; it proves nothing in an ext4 directory encrypted with fscrypt. ext4 without a journal needs `e2fsck` after a power loss, before it is mounted: a mount first can destroy synced files ([evidence](../research/2026-12-08-disk-fault-layer.md#mounting-ext4-without-a-journal-before-e2fsck)), and creating the copy can fail with EIO. If the device still fails, the start fails. Failed pages the kernel evicted before the restart can leave zeros inside the segment; the log check then refuses the start if the voter may have acknowledged one of those entries (see the next paragraph). The [startup sync test](../../server/src/test/java/io/github/hisardb/point/PointRaftLogStartupSyncDiskFaultIT.java) covers both a copied entry whose sync failed and a voter whose own log sync failed, and the [probe](../../server/src/test/java/io/github/hisardb/point/FailedSyncPageCacheDiskFaultIT.java) records the kernel behavior ([research note](../research/2026-12-19-failed-log-sync.md)). Ratis 3.2.1 also creates, renames, truncates and deletes Raft storage files, and writes the term and vote, without a directory sync (M1-21); the patched Ratis server syncs the directory after each of them except purge deletions ([ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-directory-syncs-in-raft-storage-m1-22-accepted-maintainer-approval-december-19-2026), M1-22).

**The mark of the synced log (M1-51).** Up to 128 log entries, or 4 MiB, share a sync, on a leader and on its followers. A power loss during such a sync can leave some of the entries damaged. After each sync the voter writes the last synced index and term to `log-mark` in the group's Raft directory, twice, and syncs that too, and only then acknowledges the entries. A restart uses it as follows ([ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-shared-log-syncs-and-the-mark-of-what-was-synced-m1-51-approved-by-the-maintainer-on-december-25-2026), [research note](../research/2026-12-24-torn-log-batch.md)):

- An entry that is damaged behind the mark was never acknowledged. The voter cuts the open segment there, logs a warning, and starts.
- Damage at or before the mark, a log that ends before it, a damaged copy of the mark, or a missing one: the voter refuses to start.

The proof rests on the disk: **it must keep what it reported as synced**, also over a power loss. Raft's term and vote need the same. A disk or a hypervisor that ignores flushes can lose an acknowledged entry together with its mark, and nothing on that disk can show it. Do not put an older copy of the volume under a voter either: it brings back an older mark and an older vote.

Then it:

1. removes leftover `points-retired-*` directories and a leftover `point-witnesses.tmp`;
2. reads the ledger and every generation (`points`, `points-replay-*`);
3. verifies the retained log against these witnesses and the published base, unchanged;
4. syncs the checkpoint root, so that a pointer switch only the page cache held becomes durable before the ledger names its base;
5. writes a new ledger: every position the log matched, the highest witness and the base; positions that the base covers below the retained log are left out, as verification already ignores them;
6. retires every old generation, the genesis included: rename to `points-retired-<uuid>`, directory fsync, delete, directory fsync;
7. restores or creates the new generation and replays, as before.

A stop between steps leaves either the old state, or the new ledger with some generations still present, which the next restart reads again, or retired directories that it removes. When the ledger is full the lowest positions go: the retained log is contiguous, so holding the highest position at its term implies the entries applied before it.

An install reload retires the generation it replaced once the old store closed without error. It first adds the installed base to the ledger; the replaced generation applied nothing past that base, which is durably published. A failure there is recorded and leaves the generation as a witness for the next restart.

**Torn store WAL tails.** Each generation is read first with `WALRecoveryMode.AbsoluteConsistency`. If RocksDB reports a `Corruption` status, `WalFraming` reads the generation's WAL files without RocksDB (RocksDB 9.10.0 `db/log_format.h`: 32 KiB blocks, records with a masked CRC32C over type and payload). Every WAL file but the newest must be intact. In the newest, a header cut short at the end of the file is not intact, nor is a fragmented batch that the file ends inside or a fragment out of sequence (from the batch's first fragment; found by the M1-04f full-disk test), and after the first record that is not intact no intact record may start a batch: a full or first record, a metadata record or an unknown type. Middle and last fragments of the torn last batch may follow, because a batch that spans blocks can survive out of order. Only then is the generation opened with `PointInTimeRecovery`, its marker becomes the witness, and a warning names the generation, the file, the damaged range and the accepted position, for example:

```text
WARNING: Point generation points has a damaged WAL tail in 000004.log from offset 48526 of 48587 bytes; its witness is the last intact position, 3:598 (truncated record body)
```

Any other outcome refuses the start: an I/O error, damage before the tail (the message names the WAL framing verdict), a damaged MANIFEST, or a generation with writes but no marker. Why this keeps the check within the [failure model](../specifications/durable-recovery.md) is argued in the ADR: only the batch whose sync failed or was in flight can be damaged. A RocksDB upgrade must re-run the [torn WAL probe](../../scripts/research/torn_wal/TornWalProbe.java).

Tests:

- `PointRecoveryWitnessTest` (21 tests): each damage shape of the probe through the witness read. A cut-short last record, a header cut to 1 to 6 bytes, a zeroed tail with its size kept and a flip in the last record give the last intact position; random bytes appended keep the last position. A first fragment lost before its intact last fragment is a torn tail; a later full record then refuses. A fragmented batch without its last fragment is a torn tail, also in a real RocksDB WAL cut before the last fragment of a 96 KiB value; in an older file, with a fragment out of sequence, or followed by a full or metadata record, it refuses. A cut inside a middle fragment is a torn tail, and a record framed inside the value of the unfinished batch is not taken for a later batch: the search for a later batch starts where the walk of intact records stopped. A flip in the middle, a flip in the last 32 KiB block before an intact record, a damaged earlier WAL file, a record of unknown type, a damaged MANIFEST and an unreadable WAL refuse. Ledger round trip, damage, incarnation, the 4,096 bound, retirement and leftovers.
- `PointWitnessRestartIT` (5 tests, one voter): restarts keep one generation and the ledger; with the current generation set aside, the ledger alone still refuses a log that misses a position or holds it with another term; a torn genesis WAL tail restarts and is retired; damage before the tail refuses and changes nothing; a stop after the ledger rename or during a retirement restarts cleanly; a damaged or missing ledger refuses.
- `PointRestartIT#aFollowerRestartsOverATornStoreWalTailButNotOverEarlierDamage` (three voters in child JVMs): a killed follower with a flip in the middle of its WAL refuses to start and changes nothing; with its last record cut short it restarts, retires the genesis and rebuilds the committed history. `PointRestartDiskFaultIT` runs it again with a power-loss cut after the kill.

## Checkpoint staging

M1-02d1 adds an internal, unpublished checkpoint stage. `RocksPointStore.checkpointTo` holds the store monitor, so ordered application cannot advance while RocksDB creates a checkpoint. The returned term/index equals the checkpoint's embedded marker. A closed or fenced store, a store with no applied entry, and a target on a different filesystem than the live store all refuse the request. A failed attempt does not fence a healthy store. A test holds an apply in its batch gate and shows that the checkpoint waits and then includes that entry.

`CheckpointStage` then works on the immutable image. It hashes each file with SHA-256, syncs each file, the checkpoint directory, the stage directory and the staging root, and writes the `manifest` file last. A stage is a directory with exactly `checkpoint/` and `manifest`. The manifest records the group ID, incarnation, a 32-byte fixed-voter digest, the point-state format, command version, comparator name, term, index and the sorted file inventory with lengths and digests. Total file length is capped at 1 TiB. A final SHA-256 over the manifest detects truncation and edits. It is not authentication. Verification takes a size limit and checks the digest, identity, formats, exact inventory and every hash before opening the checkpoint read-only. It then requires the embedded marker to equal the manifest position and compares the key, size and modification time of each file with those from before its read, which shows that the open changed nothing. A verified stage describes the files only at that moment.

The stage is not a recovery base. Nothing publishes it, advertises it, or lets Ratis purge against it. Publication and guarded replacement belong to M1-02d2, and restart from a base belongs to M1-02d3.

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol and 34 server unit tests, 13 of them in `CheckpointStageTest`, and nine integration tests. Two independent read-only reviews of the first implementation produced no blocker. Their findings are fixed or recorded below. The tests verify that a stage taken at index 2 excludes a later write and keeps the value and retry fingerprint while the live store advances. A held apply makes the checkpoint wait and then appear in it. Stages at a metadata-only index and after a failed RocksDB checkpoint also work. They reject corrupt, truncated, extra, missing, linked and nested files; a damaged, truncated or absent manifest; linked top-level entries; a stray entry; a wrong group, incarnation or voter digest; unsupported formats or comparator; a validly digested manifest whose position disagrees with the embedded marker; and malformed manifest bodies behind a valid digest. They also check that a stage over its size limit, an incarnation that does not match the store, an existing name, and a fenced or closed store leave no partial stage and do not disturb the live store.

```sh
mvn -pl server -am -Dtest=CheckpointStageTest -Dsurefire.failIfNoSpecifiedTests=false test
```

Observations from the independent review, run on RocksDB JNI 9.10.0, Java 25.0.2 and macOS ARM64 APFS:

- With the default WAL flush threshold, a checkpoint of the four-family store flushes every family and contains the latest synchronous batch of each. It holds one empty `.log` file. Concurrent unsynchronized writes produced non-empty WAL files in the reviewer's experiment, which is why the store monitor matters. The marker check would also reject such an image.
- SST and OPTIONS files are hard links to the live store. MANIFEST, CURRENT and the `.log` file are copies. Deleting the live generation or compacting its SSTs left the stage readable. The stage then pins the obsolete SSTs, so physical space can exceed the logical size limit.
- A read-only open with the silent logger or the default logger changed no name, size, inode or timestamp in the checkpoint on this machine. A writable open does change it.
- JDK 25.0.2 on macOS maps `FileChannel.force` to `F_FULLFSYNC` according to the reviewer's disassembly of its native library. Sync on directories succeeded on APFS.

Limits of this evidence: Power-loss durability of file and directory entries is not tested. The checkpoint tests also passed on Linux x86-64 in [CI](../development/java-build.md#continuous-integration), which exercises the read-only open, directory sync calls, hard links and the file lock on the runner's filesystem. That shows the tests pass there. It does not show durability across power loss or behavior on other filesystems and architectures. Cross-filesystem copying is unverified. Storage I/O failure injection, cleanup failure and process-termination cut points for staging are not covered. A mid-checkpoint RocksDB failure was not injected, so re-enabling of file deletion after one is assumed. A checkpoint needs a Raft term above zero to pass the witness check, and a genesis checkpoint with no applied entry is refused. The group ID and voter digest are caller assertions. The embedded marker carries only the incarnation, and no applicable configuration index is recorded. The size limit counts logical bytes and is checked after the checkpoint exists, so the disk budget and deadline from the recovery specification remain open. The flush runs inside the store monitor and stalls application, which has not been measured.

## Checkpoint publication

M1-02d2 adds `CheckpointPublisher`, the exclusive owner of one local checkpoint root. It is internal, not yet connected to the node, and nothing purges the Raft log on its strength.

A root holds `publisher.lock`, `staging/` for unpublished stages, `images/` for published and superseded images, and a `pointer` file. The owner takes an in-process claim and an operating-system file lock. `open` requires real staging and image directories on the root's filesystem, removes `pointer.tmp` and every stage left in `staging/` (including a crash-left `checkpoint.tmp`), and validates the surviving pointer. The pointer is a small canonical record with its own SHA-256. It names one image and binds the image's term, index and the digest of its manifest file. Opening fails closed on a damaged pointer, a missing image, a position or manifest mismatch, a different identity or an image that no longer verifies. It never falls back to an older image.

`publish` takes a ticket from `begin`. Under the owner's monitor it:

1. rejects a retired or foreign ticket;
2. reads only the stage's manifest and rejects a position below the published one, a different term at the same index, and a lower term at a higher index;
3. discards a stage at the published position after re-verifying the published image;
4. moves the stage into the private `images/` directory, compares it there with what was read or matched before the move, requires the same manifest and syncs every file and directory;
5. writes and syncs `pointer.tmp` and rechecks the ticket;
6. replaces `pointer` atomically and syncs the root directory.

It returns only after the last sync. A failure before the replacement removes what the attempt created and leaves the owner usable. A failure at or after the replacement fences the owner, because the switch may or may not be durable. A restart then validates whichever pointer survived. Superseded images are removed after a durable switch unless pinned. `retire` does not wait for a publication in flight, so the recheck before the switch is effective. A retirement that arrives after the switch cannot undo it.

With no pointer there is no base, but existing images are kept. A lost pointer cannot be told from a crash before the first switch. `hasUnreferencedImages` exposes this, and a purged log must never make an empty base an authorized genesis. While the retained log begins at the first entry, a replay from it is still valid, which the restart relies on.

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol and 54 server unit tests, 20 of them in `CheckpointPublisherTest`, and nine integration tests. Two independent read-only reviews found no blocker. The tests cover:

- Reopening to the same base, pinning and pruning.
- The delayed lower publisher against a higher base, before and after reopening.
- Identical, conflicting and lower-term positions.
- Retired, foreign and null tickets, and a retirement during publication from another thread.
- A stage altered after its manifest check.
- A restart from a snapshot of the root taken at each of six cut points of a second publication, and at a first publication that never switched.
- Uncertain switch outcomes at the replacement and after the directory sync.
- Forged pointers with a valid digest, an image that is valid but not the one named, oversized and symlinked pointers.
- Stale `pointer.tmp`, linked staging directories, an oversized stage, a second owner in the same process and in a child process, and a high-first publication race forced by a gate.

Four deliberate breakages of the implementation each made at least one test fail: dropping the stale-position check, the recheck before the switch, the fence on an uncertain switch and the staging cleanup. Four more did the same for the post-move verification, the lower-term check, the directory validation and the pointer-to-manifest binding.

Limits of this evidence:

- Cut points are snapshots of the root while the process is alive. They model process termination with an intact page cache. They cannot model power loss, torn or reordered directory entries, or a rename that is durable without its directory entry.
- Sync order is visible in the code only, and the failed directory sync is injected by a hook after the operation. `Files.move` and `force` failures themselves are not injected.
- Reviewers observed on macOS that `Files.move(ATOMIC_MOVE)` maps to `rename(2)`, that replacing a file is atomic, that a non-empty target directory fails, and that `FileChannel.force` on a directory takes the `F_FULLFSYNC` path. The rename, replacement and lock behavior is exercised by the passing Linux CI run, but network volumes and the durability of directory syncs on Linux are unverified.
- A Finder-written `.DS_Store` inside an image makes verification fail closed. A crash inside `create` leaves a root that neither `create` nor `open` accepts.
- A published image hard-links SSTs of the live store, so it pins obsolete SSTs for as long as it is the base. The size limit counts logical bytes and no disk budget or deadline exists.
- Opening an image in place changes it. M1-02d3 must copy or link the files into a fresh directory, and callers must treat `Published` paths as read-only.
- The voter digest and group ID are caller assertions.

```sh
mvn -pl server -am -Dtest=CheckpointPublisherTest -Dsurefire.failIfNoSpecifiedTests=false test
```


## Checkpoint restore

M1-02d3a adds `CheckpointRestore`, which builds a fresh writable point-store generation from the published base. It is internal and not yet connected to the node, and nothing purges the Raft log on its strength.

`CheckpointRestore.restore` pins the published image and verifies it with `CheckpointStage.verify`, because publication proves the image only at the moment it was published. If the same publisher has just read all of the image, when it opened it or took it over from a peer, the first restore compares only the stamps of the files. It passes its term and index to `RocksPointStore.restore`. That method requires the target directory not to exist, then builds the generation without opening the image in place. `.sst` files are hard-linked, with a copy when linking fails (any `IOException` or unsupported operation from the link, including a permission refusal, silently selects the copy). Every other file is copied, because RocksDB rewrites MANIFEST, CURRENT and the log on a writable open. It forces each file, the generation directory and its parent before opening RocksDB with `createIfMissing=false`, paranoid checks and absolute-consistency WAL recovery, as in the recovery witness. It then validates the persisted state before the store accepts any entry:

- the point-state format, the incarnation, a positive term, and a watermark and counter within their bounds;
- a term and index equal to the manifest position;
- an occupancy counter equal to the number of stored retry outcomes and of expiry entries.

Any failure closes the native handles and removes the generation, and an existing target is never touched. The restored store expects the committed entry at `index + 1`. A gap fences it like any other store.

The tests (`CheckpointRestoreTest`) cover:

- Replay equivalence. A restored base at index 30 plus the committed suffix to index 60 yields the same result for each entry as a store that applied the whole history. After closing both, every column family has identical contents, including retained retry fingerprints. The history has overwrites, deletes, reads, metadata-only entries, retries of retained and expired mutations, a term change and a clock that moves past the retention window.
- Table files of the generation share an inode with the image. After open, the suffix writes, a flush and a full compaction of every family (which unlinks the obsolete linked tables), the image has identical file hashes, sizes and modification times and still verifies. A later publication prunes it once the restore pin is gone.
- With an injected linker that always fails, every table is copied (own inode) and the replayed state still equals the reference.
- Rejection, with the generation removed, of a wrong term, index or incarnation, and of an occupancy counter that is too high, too low or disagrees with only one of the outcome and expiry families. A state marker that is absent or a source directory that does not exist also fails.
- A non-contiguous suffix fences the restored store. An existing target keeps its content. No published base, a different voter digest, and a flipped bit inside a table file all refuse to restore.

```sh
mvn -pl server -am -Dtest=CheckpointRestoreTest -Dsurefire.failIfNoSpecifiedTests=false test
```

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol and 60 server unit tests, six of them in `CheckpointRestoreTest`, and nine integration tests. One independent read-only review found no violation of the stated invariants. Its findings on test strength, the unexercised link fallback, the order of library loading and directory creation, cleanup exception safety and WAL recovery settings are fixed. The same 6, 60 and 9 tests passed on Linux x86-64 in [CI run 47673781919](https://github.com/hisardb/hisardb/actions/runs/47673781919) for commit 3159b45. Three deliberate breakages each made a test fail: dropping the position check, the occupancy check, and the verification of the base before the copy.

Limits of this evidence: The occupancy check compares counts only and does not map each expiry entry to an outcome, because the manifest hash already covers the files. The generation is built under its final name, so a crash during the copy leaves a partial directory that recovery would reject rather than ignore. M1-02d3b must build in a temporary name and rename, or clean such leftovers explicitly. No disk space is reserved before the copy. Power-loss durability and Linux behavior of the link, copy and sync calls are not tested beyond the CI run. No test observes native handle leaks.

## Local checkpoints in the node

Since M1-14 the capture alone runs on the updater and publication runs on a background thread; see [checkpoints off the apply path](#checkpoints-off-the-apply-path). The rest of this section describes the M1-02d3b2 design. M1-02d3b2 connects checkpoint publication to the Ratis snapshot path. Each voter owns a checkpoint root, `checkpoints/`, next to its point store and Raft log. `RatisPointNode.start` creates it and `recover` opens it, so a damaged root keeps the voter from starting. Since M1-09 the voter rebuilds a root whose content is damaged from a peer instead; see [rebuild a damaged base from a peer](#rebuild-a-damaged-base-from-a-peer). A voter identifies its checkpoints by the Raft group ID, the incarnation and a digest of the fixed voter list.

`RatisPointNode.takeCheckpoint` sends Ratis a snapshot management request with a creation gap of 1. Ratis calls `RatisPointStateMachine.takeSnapshot` on its updater thread after every dispatched apply has finished and before the next one starts. The state machine then stages the store's applied prefix, publishes it and returns the published index. A fenced or closed state machine and any staging or publication failure throw instead, so Ratis records no snapshot. `getLatestSnapshot` reports the base the store was restored from at start and any base published since, with the term and index of the published manifest and an empty file list. Restart from a base is described below. Ratis acknowledges the request before it validates the returned index, so `takeCheckpoint` returns the state machine's own record instead of trusting the reply.

M1-02d3b2 kept the whole log by setting the Ratis purge gap to its maximum. M1-02d3b4a removed that pin, so Ratis may now purge after a base is published, as described under [restart after a purge](#restart-after-a-purge).

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol and 64 server unit tests and 14 integration tests, six of the unit tests in `RatisPointStateMachineTest` and five of the integration tests in `PointCheckpointIT`. One independent read-only review of the first implementation found no violation of the contracts it attacked. Its findings are fixed or recorded below. The same 6, 64 and 14 tests passed on Linux x86-64 in [CI run 47677275263](https://github.com/hisardb/hisardb/actions/runs/47677275263) for commit 9e20fe6. The tests cover:

- A published base equals the applied position on every one of three voters, verifies, and restores to a store whose data, retry outcomes and expiry entries equal the live store once writes stopped. Only metadata entries (new terms, configuration) can follow the base.
- With 16 KB log segments the log rolls into several segments. At that size a purge gap of 1,024 entries removes none of them on any voter after a published base, during a wait after the request and after shutdown. A control run with the purge gap of the node, 1 since M2-08, removes the first segment. This test was written when the node pinned the purge gap and no longer proves a pin.
- A restart reads the old data and publishes again at or beyond the old position.
- An apply failure on a follower fences it and, since M1-04i, fails stop ([permanent fences](#permanent-fences-fail-stop)). It reports no new base, a request on it fails, and its single published base ends before the failed entry. A rejected publication removes its stage at once and leaves the owner usable. An uncertain publication (failure after the pointer switch) reports nothing to Ratis and refuses later attempts. A state machine without checkpoints reports no snapshot.
- A damaged pointer keeps the voter from starting and releases its locks, so the repaired root starts.

```sh
mvn -pl server -am -Dtest=RatisPointStateMachineTest -Dit.test=PointCheckpointIT -Dsurefire.failIfNoSpecifiedTests=false verify
```

Limits of this evidence: Restart now depends on a checkpoint root it does not use. A damaged root, or a missing one, keeps an otherwise intact voter from starting, and opening re-hashes the whole base at each start. The purge gap blocks a purge only while the advance is below 2^31 - 1 entries, which follows from Ratis source arithmetic and was not driven. Whether a follower can apply entries that its own log has not yet flushed, and so publish a base that covers entries not locally durable, is unverified and belongs to M1-02d3b3. Closing the node during a snapshot, a real process termination around publication, Linux behavior and the use of the empty file list by every Ratis consumer are not tested. Staging and hashing stop application on the updater thread, and their duration is unmeasured.

## Checkpoints off the apply path

M1-14 implements [ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md). It replaces the synchronous behavior described in the section above.

**Capture and background publication.** `takeSnapshot` returns at once and never throws:
- It takes the outcome of a finished publication.
- When a checkpoint is due, it captures the applied prefix (`RocksPointStore.checkpointTo` into a new stage, under the store monitor) and hands the stage to the voter's single publication thread.
- It returns the index of the latest durably published base, or -1 before the first one. Ratis therefore never sees a captured or staged position, and nothing past a durable base is purged.

A checkpoint is due only if no publication is pending and the applied index is above the published base. One of these must also hold:
- a one-shot request from the space levels or the replay debt mark, which is deposited only while the backoff is ready;
- the Ratis entry trigger (400,000 entries), counted from the durable base.

One more case needs no applied entry (M1-24, [ADR 0009 decision E](../adr/0009-checkpoint-off-the-apply-path.md#e-replacing-an-image-at-its-own-position)). Below Normal, with nothing applied after the published base, the report thread replaces the published image at its own position if a compaction has left it the only holder of tables. Each replacement needs another finished compaction, so an idle voter does not repeat it. `PointImageRecaptureIT` checks the return to Normal without a new entry, that a level alone captures nothing, and a transfer that runs across a replacement.

`takeCheckpoint` and an install's own checkpoint capture on their own thread, outside the backoff. They wait without holding a lock, and fail with the failure of the publication they started.

**What Ratis is told.** The machine keeps two positions:
- `publishedBase()` is the durable base;
- `getLatestSnapshot()` is the base last returned to Ratis, or the restored or installed one.

Ratis skips a snapshot request while the applied index minus the reported base is below its gap, so a report thread re-sends requests, with growing spacing, until Ratis has taken a finished publication. `takeCheckpoint` returns only after that. It returns a durable base that covers the requested index even if an install or a fail stop began meanwhile.

`takeSnapshot` returns an index it already returned at most once every 10 seconds, and -1 in between. Ratis completes a pending request on -1 but skips its log line and its purge call; the repeat lets the purge follow followers that caught up.

**Failures.** They are logged and counted, and a failed outcome spaces out the next automatic attempt:
- an I/O error of the local storage fails stop from a new thread (ADR 0007);
- so does an uncertain publication (ADR 0008);
- a table that differs from RocksDB's recorded CRC32C (`CHECKPOINT_TABLE_DAMAGED`) fails stop as well.

**Lifecycle.**
- `pause` and `failStop` only raise the publication's cancel flag.
- An install attempt first stops other captures, then waits for a pending publication. `beginInstall` and `adoptPublished` cancel and wait for it holding no lock.
- `close` waits for the publication thread before it closes the store and the publisher.
- A closed publisher prunes nothing.

**One hashing pass** (decision B):
- The stage takes the digest of a table that shares its inode and size with the pinned published image from that image's manifest.
- It reads every other file once, computing SHA-256 and CRC32C, with stamps (file key, size, modification time) taken before and after the read.
- After the read-only open and after the move into `images/`, the publisher checks names and stamps instead of rehashing.
- Writable generations enable RocksDB's CRC32C file checksums through an options string.
- Fetched images, restores, starts and transfers read every file and compare its SHA-256. A start and its restore share one read, and so do the receipt of an image and the restore that follows. The one start that reads its base only afterwards is the one [in the next group](#going-on-in-the-next-group).

**Replay debt** (decision C):
- The leader samples the Raft log after its published base at each new term, when the base moves, and at least once a second, and adds what it admits.
- It rejects Puts at `D_max` and every other proposing request at `D_max + G` with `RESOURCE_EXHAUSTED` / `CHECKPOINT_BACKLOG`. A leader that is also low on space reports `STORAGE_SPACE_LOW` first.
- While the debt is at or above `D_max / 2`, every voter requests a checkpoint at the backoff's pace.
- A due checkpoint is put off while its capture would wait for a RocksDB compaction, from 18 tables on level 0 on, because the capture holds the store ([ADR 0009 decision A7](../adr/0009-checkpoint-off-the-apply-path.md#a-the-publication-runs-beside-apply)). The debt grows meanwhile. After a minute the voter logs a warning.
- A start refuses when `2.5 × (D_max + G + P + 4096 × h + S) + F` exceeds the reserve `R`, or when the mark is not above `2 × S + G`. `F` is what a new store generation may preallocate beyond its data: two WAL blocks of `1.1 × write_buffer_size`, each capped by `max_total_wal_size` and `db_write_buffer_size` when set, since a memtable switch preallocates a new WAL while the old one still holds its unused block, plus `manifest_preallocation_size`. With the RocksDB defaults `F` is 144.8 MiB, and the defaults need 939 MiB of the 1 GiB reserve.

**Configuration.** The maintainer approved these values on December 16, 2026, after the M1-14 measurements ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md#maintainer-decision-december-16-2026)). There is no separate byte threshold for the checkpoint trigger: the request mark is the byte trigger, and Ratis's 400,000-entry trigger stays.

| Key | Default | Meaning |
| --- | --- | --- |
| `hisardb.point.replay-debt.max-bytes` | `R / 5` | The bound `D_max` |
| `hisardb.point.replay-debt.read-allowance-bytes` | 16 MiB | The read allowance `G` |
| `hisardb.point.leader-handover.after-ms` | 60,000 | How long a leader is held at the bound before it hands over, and the least time between two attempts |
| `hisardb.point.replay-debt.admission` | `true` | Internal switch for tests whose reserve cannot hold the bound |

The per-entry overhead `h` is 256 bytes, about five times the measured 44 to 54 bytes. While Puts are held, Gets stay available for as long as their marker entries fit in `G`: a read rate times the hold that stays within `G` passes, and reads past it are held (`PointBackgroundCheckpointIT`).

### Handover of a leader held at the bound

A leader whose checkpoints fail or hang would hold the group at the bound for good, although another voter could lead. M1-15 hands the leadership over ([ADR 0009 amendment](../adr/0009-checkpoint-off-the-apply-path.md#amendment-hand-over-the-leadership-at-the-bound-m1-15-december-22-2026)). `LeaderHandover` runs on a thread of its own:

1. **Due** once 60 seconds have passed since the first rejection at the bound in this term, with no new base since.
2. **Ask** every other voter for its status over `hisardb.v1.CheckpointTransfer/Status`, for at most 5 seconds. A voter measures three durable writes and waits up to a second to apply what the leader had committed. The leader measures its own too, which can take up to 3.5 seconds more. Writes that take more than 3.5 seconds in all count as too slow, so a stalled volume of the leader does not stop the handover when both others are fast, unless an entry is caught in its apply; then the leader [fails stop](#a-leader-without-progress).
3. **Choose** the voter with the lowest debt among those that serve, have a debt below `D_max / 2`, a Normal space level, the leader's committed prefix applied and syncs below the longest election timeout (1 s), above which no candidate can win. The leader and the voters that sync that fast must form a majority. If there is none, the leader stays, logs the answers and asks again after another 60 seconds.
4. **Hold** every proposal with `CHECKPOINT_BACKLOG` until none is in flight and the log is committed, for at most 2 seconds.
5. **Transfer** through Ratis, for at most 5 seconds. Then the hold ends, whatever the outcome.

Clients see `CHECKPOINT_BACKLOG` a little longer and then a new leader. The old leader follows with a growing log until its checkpoints publish again. It logs a warning that says so and counts its handovers. The handover needs the peer service (`hisardb.point.checkpoint.transfer`) and the admission by debt; without either it is off.

**Tests.** `LeaderHandoverTest` covers the rules and `SyncProbeTest` the measurement. `PointLeaderHandoverIT` runs three voters in one JVM: publications that fail or hang on the leader, with and without Gets; on all voters; a group that syncs too slowly to vote; and four writers during the handover, also after a request timed out or while the leader's own volume stalls. `PointLeaderHandoverCrashIT` runs each voter as a process and kills nobody, the old leader before or after the transfer, or the new one. It checks that every acknowledged write is kept and that the three voters end in the same state.

**Limits.** A leader whose apply does not return never gets here: requests wait for that apply before they reach the bound. It [fails stop](#a-leader-without-progress) instead. A handover does not repair the voter that cannot publish. If every voter publishes too slowly for the write rate, the leadership may move once a minute.

### A leader without progress

Storage that stops answering gives no error. A leader that has work and makes no progress on it for `hisardb.point.leader.stall-limit-ms` (default 30,000) therefore fails stop with status 70, and the others elect a leader ([ADR 0007 amendment](../adr/0007-local-storage-io-errors-fail-stop.md#amendment-a-leader-without-progress-fails-stop-m1-40-december-22-2026)). Three things count, each with a clock of its own: the applied index while committed entries wait, the lock that every request takes before it is proposed, and the flushed index of the Raft log while appended entries wait. The console says which:

```text
HisarDB fail stop: A leader made no progress for 30000 ms: the applied index did not move although committed entries wait (term 2, applied 44, committed 46, flushed 46, appended 46)
```

A follower that stands still is left alone: it holds up nobody. A process with a thread that waits for the volume inside the kernel stops leading at once but cannot finish ending before the volume answers, and until then no other process can take over its directory.

**Tests.** `LeaderProgressWatchTest`, `PointLeaderStallIT` and `PointLeaderStallDiskFaultIT` (Linux, a suspended device).

## Restart from the published base

M1-02d3b3 lets a recovering voter start from its published checkpoint instead of the first log entry. The restart tests of this section keep the log in full. [Restart after a purge](#restart-after-a-purge) covers a purged prefix.

`RatisPointNode.recover` takes the voter lock, removes any `restore-*` directory that an interrupted restart left, opens the checkpoint root (a damaged pointer or image fails the start) and reads the published base. The base joins the prior point generations as a durably applied position that `RatisLogRecovery.verify` must find in the retained log with the same term, so a base from a different history cannot be used. With a base, `CheckpointRestore` pins and re-verifies the image, builds a generation under `restore-<uuid>`, forces it and renames it to `points-replay-<uuid>`. A crash leaves either a staging directory that the next start deletes, or a complete generation under its final name. Without a base the voter replays from the first entry as before. A checkpoint image without a pointer does not stop a start while the retained log begins at the first entry. M1-02d3b4 must require a base as soon as the log can be purged.

The state machine then starts with the base as its last applied position, as its latest snapshot and, from the restored store, as bootstrapped. Ratis replays committed entries from the index after the base and does not itself detect a missing entry there. The log verification above covers it, because the retained log must be contiguous from the first entry. `RatisPointNode.restoredFrom` exposes the base that was used.

The tests (`PointBaseRestartIT`, three voters, 16 KB log segments) cover:

- A restart in which one voter has no pointer, so it replays from the first entry, and two voters restore their bases. The base voters apply only entries after their base. The point data, retry outcomes and expiry entries of the three rebuilt generations are identical, and so are the admission watermark and the retry counter of their state markers. Their term and index can differ by metadata entries. A retry of a mutation that was committed before the base finds its retained outcome. A restore left under its staging name is removed.
- A published base whose term differs from the retained log's term at its index, and a base beyond the end of the retained log, each keep the voter from starting with a message naming that cause and build no generation.
- A restored position counts as applied before any replay, and a machine over a restored store is ready without a new bootstrap (`RatisPointStateMachineTest`). A staged restore appears under its final name only when complete, never replaces an existing directory and leaves nothing behind after a failure (`CheckpointRestoreTest`).

Deliberate breakages each made a test fail: leaving the base out of the recovery witnesses, reporting no restored snapshot to Ratis, keeping stale staging directories, dropping the bootstrap seed and dropping the applied-position seed.

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 66 server unit and 17 integration tests. The same 6, 66 and 17 tests passed on Linux x86-64 in [CI run 47679665475](https://github.com/hisardb/hisardb/actions/runs/47679665475) for commit a701cb6. One independent read-only review found no corruption path. Its findings are fixed: the state marker comparison, the exact failure causes, a timing assumption and a case for a base beyond the log. The review also read a lost pointer with images present as a reason to fence. This implementation follows the [recovery specification](../specifications/durable-recovery.md#restart-and-restore) instead: an empty base is allowed when the full history from the first entry can be replayed, which `RatisLogRecovery.verify` requires today. The backlog text has been corrected, and M1-02d3b4 must keep this rule once the log can be purged.

Limits of this evidence: A corrupt published image or pointer blocks recovery, with no fallback to a replay from the first entry, because the design never falls back silently. Whether a voter can persist position S in its store before its own log flushes S is unverified. After a crash the base witness would then be missing from the log and the voter would refuse to start, which is an availability failure and not corruption. Ratis's behavior of replaying after the base rests on the [research note](../research/2026-12-06-ratis-snapshot-purge.md), and the integration test shows only that the observed restarts behaved that way. The restore reserves no disk space. Real process termination around restore and purge is M1-02d3b4.

## Restart after a purge

M1-02d3b4a lets Ratis purge the log prefix that a published base covers, and lets a voter restart from the base afterwards. The node no longer pins the purge gap. Since M2-08 a purge follows every published base (purge gap 1, before that the 1,024 entries of the Ratis default). Since M2-11 a leader keeps [the log that its followers still need](#log-kept-for-followers). It deletes whole closed segments, and without `purge.upto.snapshot.index` stops at the lowest known peer commit index. Ratis purges only up to an index that `takeSnapshot` returned, and the state machine returns one only after durable publication. A failed or uncertain publication throws, so Ratis purges nothing.

`RatisLogRecovery.verify` receives the base. Without a base the retained log must start at the first entry. With a base the first segment may start later, but not after the entry that follows the base. A purged persisted configuration entry and purged witnesses are accepted only when the base covers them. When the base entry itself was purged, only the term ordering of the following entries is checked against the base term. A log that starts later without a base and a log that leaves a gap after the base fail before Ratis can touch the log directory or a generation is built.

`PointPurgeRestartIT` (three voters, 16 KB segments, purge gap 1 up to the snapshot index) covers:

- Voters publish bases, Ratis purges the first segment on each, and all three restart from their bases. They replay only entries after the base, return the expected value for every key, one of which only the base holds, build identical data, retry and expiry state, commit a new write and publish again.
- A purged log without a pointer keeps the voter from starting, and so does a pointer rolled back to an older base that leaves a gap.
- With a publication failure injected before the stage moves, and separately an uncertain failure after the pointer switch, no segment is purged on any voter. After the first failure stops, a control run purges.

The recovery open of the checkpoint root no longer deletes superseded images. A restart prunes them only after it has verified the base against the log and used it, so a rejected start cannot remove a newer image (`CheckpointPublisherTest`). Deliberate breakages each made a test fail: accepting a purged log without a base, dropping the gap rule (the test hung, because Ratis does not detect the gap, so the test now bounds the attempt) and reporting a snapshot after a failed publication.

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 67 server unit and 22 integration tests. The same tests passed on Linux x86-64 in [CI run 47682859796](https://github.com/hisardb/hisardb/actions/runs/47682859796) for commit 0847a08. One independent read-only review found no path by which a purge precedes durable publication or `verify` accepts a log that cannot resume from the base. Its findings are fixed or recorded here.

Limits of this evidence:

- The tests purge with a gap of 1 up to the snapshot index. Production uses the Ratis defaults (a gap of 1024 and the lowest known peer commit index), which no test exercises.
- No test has a lagging follower. A leader that purged past a follower's position while snapshot installation is disabled appears, from the Ratis sources, to leave that follower stalled instead of fenced, because the install notification of the default state machine completes without effect. A follower that has just restarted may also have no cached peer commit index, which widens the purge bound. M1-02e owns this and must resolve it before this profile is used with followers.
- The term seed for the case in which the purge removed the base entry itself is not exercised, because no test makes the base index end a segment. Only the monotonic term ordering of the following entries is checked then.
- Ratis may retry a failing `takeSnapshot` in a loop until the request times out, which would stall application for that time. This follows from bytecode and was not run.
- Ratis 3.2.1 deletes purged segment files oldest first (bytecode of `LogSegmentList.purge` and `SegmentedRaftLogWorker$PurgeLog`; see [Crash tests around publication and purge](#crash-tests-around-publication-and-purge)). The unlinks carry no directory sync, so a power loss could still leave a hole that `verify` rejects and the voter would not restart. Only a power-loss test could show that.
- A persisted configuration index or a witness below the retained log is accepted without more checks than that the base covers it.

## Crash tests around publication and purge

M1-02d3b4b adds no production code. It runs the checkpoint and purge cases of the crash matrix with real process termination and records what they show. Three voters run as separate JVMs through `PointVoterProcess`, with 16 KB log segments and a purge as soon as a base is published.

- **Publication cuts** (`PointCheckpointCrashIT`): a voter publishes a first base, the log prefix it covers is purged, 30 more writes follow, and the voter then holds a second publication at one `CheckpointPublisher.Cut` and is killed with SIGKILL. At every cut the purge boundary stays at the first base while the publication is held. Ratis purges only from the value `takeSnapshot` returns and the hook holds that call, so this check shows only that no purge runs out of band. A pointer inspected after the kill names the first base for `MANIFEST_CHECKED`, `IMAGE_MOVED`, `IMAGE_SYNCED` and `POINTER_STAGED`, and the in-flight base for `POINTER_SWITCHED` and `DIRECTORY_SYNCED`. The restarted voter restores exactly that base, catches up with the voters that kept running, publishes a newer base, ends with one generation, no staged restore and only the published image, and holds the same values, outcomes and expiry rows as the other voters.
- **Purge** (`PointCheckpointCrashIT`): 800 writes fill about 31 segments, and the voter is killed as soon as any segment disappears, in three repetitions. The pointer file existed when the first deletion was observed. All three kills landed inside the purge and left 20, 25 and 28 of 31 segments. The retained segments formed one run up to the open segment, and the voter restarted from its base and converged. Ratis unlinks purged files oldest first in 3.2.1 (read from the bytecode of `LogSegmentList.purge` and `SegmentedRaftLogWorker$PurgeLog`, which sorts descending and iterates from the end). Whether a kill lands mid-purge depends on timing, so the test asserts what must hold in every state.
- **Fences** (`PointRestoreFenceIT`): a restart with another incarnation fails at the voter genesis. A checkpoint root from another cluster, and a base of an older incarnation on the same group and voter set, fail with "different group, incarnation or voter configuration" before any generation is built, and a restart with the right incarnation still restores the base. With the manifest identity comparison disabled, the two checkpoint tests failed through the state marker's incarnation check, so two layers reject a foreign base.
- **Follower flush** (`PointFollowerFlushIT`): the state of a voter cannot pass its own flushed log. Ratis 3.2.1 `RaftLogBase.updateCommitIndex` caps the commit index at `getFlushIndex()`, and a follower whose flush was held stayed at flush, commit and apply index 12 while the other two voters committed 52. A voter therefore cannot publish a base beyond its own log.

On December 6, 2026, `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 67 server unit and 35 integration tests. The same tests passed on Linux x86-64 in [CI run 47687122696](https://github.com/hisardb/hisardb/actions/runs/47687122696) for commit cdb5ee4. Linux exercised process kills only; power loss is untested there as well.

Deliberate breakages: running the publication in a background thread while `takeSnapshot` returns at once made all six cut tests fail on the purge assertion, and disabling the manifest identity comparison made two fence tests fail.

Limits of this evidence:

- SIGKILL ends the process, not the operating system, so the page cache survives. These tests do not show what a power loss at the same point leaves on disk. M1-04c repeats them with a power loss ([Power-loss cuts](#power-loss-cuts)); the rest of this item describes the kill tests. The cuts `POINTER_SWITCHED` and `DIRECTORY_SYNCED` leave the same files here, and file-sync and directory-sync ordering is not verified by any test. "Durable before purge" therefore means published through `publish()` and visible through the pointer, not synced to the device.
- The pointer read between kill and restart uses the product's own `CheckpointPublisher`, so it checks consistency, not an independent oracle.
- A restarted voter runs with the default segments of 8 MB, not the small-segment profile of the first run.
- The follower test covers a follower with synchronous flush, which production pins. It says nothing about the leader's own commit or fsync durability. The `entered` flag and a peer-message count show that the hold was reached and that messages kept arriving at the held follower.
- The foreign-checkpoint cases swap whole roots. A foreign image placed under a voter's own pointer is not covered.
- Real storage-full and I/O errors were not injected. A publication failure injected through the publisher hook is covered by `PointPurgeRestartIT`.
- The production purge profile, a lagging follower and the term seed of a purged base entry remain with M1-02e and the follow-ups listed in M1-02d3b4a.

## Checkpoint format compatibility

Manifest v2 and the embedded checkpoint binding agree on the Raft group, incarnation, full voter configuration digest and genesis configuration index. Verification checks the image with the running RocksDB and rejects a native open failure even if every file hash and the manifest digest agree. A previously published v1 image can still restore through its verified local pointer. Its restored generation writes the binding with the next committed apply. Older binaries cannot reopen a published v2 base. [Compatibility decision](../specifications/durable-recovery.md#checkpoint-identity-and-engine-compatibility)

The regression tests re-seal the manifest for images belonging to another group or voter set at the same incarnation and position, reject a different configuration index, and reject an image with a native engine open error after recomputing its inventory. A genuine unbound v1 fixture is rejected as an ordinary stage, restored through its local pointer, and followed by a v2 publication. Cross-version RocksDB interoperability and exhaustive validation of lazily decoded blocks remain outside these tests.

## Lagging follower and the purge bound

M1-02e1 observes a follower that misses entries while the other voters checkpoint and purge. Follower installation stays disabled, so the follower can only catch up through the leader's retained log. `PointLaggingFollowerIT` isolates one follower of three voters by blocking peer messages in both directions and runs with 16 KB log segments.

- **Ratis default purge bound** (gap 1024, bounded by the lowest known peer commit index): 1300 writes pass the isolated follower, then the leader and the other follower take a checkpoint each. Neither purges a segment that holds an entry the isolated follower still needs. After the network heals, the follower applies everything through log replication. After a further checkpoint the leader purges, so the bound lifts once the follower has caught up. The other follower knew the isolated peer's commit index through the leader's append messages.
- **Purge up to the snapshot index** (the profile of the earlier purge tests): the leader purges past the isolated follower. After healing, the follower stayed at applied index 12 for 20 seconds while the leader had committed 612. It neither applied a gapped log nor failed, and its applied index never decreased or passed its local flush. It simply cannot catch up without an install. This confirms the stall that the earlier notes derived from the Ratis sources.

Consequences for M1-02e2. The production profile must keep the Ratis default bound while installation is disabled, and the `purge.upto.snapshot.index` setting stays confined to tests. The default bound has a cost: a follower that is permanently down pins the leader's log, so disk use grows until an install path exists or the operator removes the voter. Installation must not go live before the purge bound is reconsidered together with it. M1-02e7 did so: see [Purge profile with install](#purge-profile-with-install).

On December 6, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 72 server unit and 37 integration tests, including the two cases. The same tests passed on Linux x86-64 in [CI run 47698125454](https://github.com/hisardb/hisardb/actions/runs/47698125454). An earlier run of the same change failed an unrelated publication cut test (M1-02d3d). Limits: a restarted follower or leader that has not yet cached its peers' commit indexes was not tested against the bound, the purge bound was observed on one run of each profile, and nothing here exercises installation.

## Checkpoint transfer

M1-02e4 adds the transfer that a lagging follower will use to fetch a leader's published base ([ADR 0003](../adr/0003-follower-checkpoint-install.md)). Nothing installs a received image yet, and the service is off unless a voter starts with the internal switch `hisardb.point.checkpoint.transfer` (default off, tests only). The peer protocol has no transport authentication, so the service stays disabled outside tests until the maintainer decides ADR 0003's open questions.

- **Service.** `hisardb.v1.CheckpointTransfer/Fetch` is a server-streaming method on the Ratis peer endpoint, framed with the messages of `checkpoint_transfer.proto` and admitted by the peer interceptor. A request carries the group, incarnation and voter-set digest, the requester's voter id and a minimum index. The service answers `PERMISSION_DENIED` for another group, incarnation or voter set and for a requester that is not a voter of the group, and `FAILED_PRECONDITION` when its published base is older than the minimum. Since M1-09 a peer that has applied the minimum captures a checkpoint and answers `UNAVAILABLE` instead ([rebuild a damaged base from a peer](#rebuild-a-damaged-base-from-a-peer)). It serves one transfer at a time (`UNAVAILABLE` otherwise) and pins the published image for the stream through the publisher, so a newer publication cannot delete it. The stream is a header (position and encoded manifest), the files of the manifest in order as 1 MiB chunks, then a footer. The service checks every file's size and digest against the manifest as it reads, so an image damaged at rest ends the call without a footer.
- **Client.** `CheckpointFetcher.receive` writes the stream into a new staging directory and accepts it only if the header names the expected identity (a legacy manifest is refused) and agrees with the manifest, the offer is not below the requested minimum, the image fits the size limit and the free space (plus a 64 MiB margin), every chunk continues its file at the right offset and every file matches its manifest length and digest. The footer must be the last message. It then syncs the image and runs `CheckpointStage.verify`. Any failure deletes the staging directory. The result is an image that equals the published one file for file.

`CheckpointFetcherTest` (16 cases) feeds `receive` streams built from a real published image: a complete stream, a flipped byte, a truncated file with and without the footer, early end and empty stream, a missing footer, data after the footer, wrong offset, repeated, renamed, empty and oversized chunks, a missing header, another group, incarnation or voter set, a header that disagrees with its manifest, a garbled manifest, a minimum above the offer (and the exact boundary), a size limit one byte too small (and the exact size), and an occupied stage directory. `CheckpointTransferIT` (4 cases, three voters) covers a member fetching a leader's base byte for byte, no base yet, the boundary and a too-high minimum, the three identity mismatches and a non-member or missing requester, the service absent when the switch is off, a second transfer refused while one is held, a newer publication while a stream is held (the held stream finishes the image it started with, the image is removed when the stream ends), a client that cancels mid-stream (the slot and pin are released and the next fetch serves the newest base) and an image tampered at rest. Mutation checks removed, one at a time, the digest comparison, the identity check, the offset check, the footer check, the size limit, the member check, the single-transfer limit, the service identity check and the publisher pin. Each made at least one case fail. After the size-limit mutation the first assertion only held because the later `verify` produced a similar message, so the case now asserts the early rejection text.

On December 7, 2026 `mvn clean verify` passed on Java 25 and macOS ARM64 with six protocol, 88 server unit and 45 integration tests. The same tests passed on Linux x86-64 in [CI run 47704129284](https://github.com/hisardb/hisardb/actions/runs/47704129284) for commit 0fd1cc3.

Limits. The tests run on loopback with images of a few hundred kilobytes: bandwidth, large images, deadlines under load and free-space exhaustion during a write were not exercised, and the free-space check was only exercised on its accepting path. An image tampered at rest is caught by both the service and the client, so the case does not show which one acted first. A transfer of an authentic but older image that passes the position check is not stopped here. That belongs to the install attempt (M1-02e5).

## Follower install

M1-02e5 lets a follower that Ratis notifies about a purged prefix install the leader's published base instead of stalling ([ADR 0003](../adr/0003-follower-checkpoint-install.md)). It runs only with both internal switches on: `hisardb.point.follower.install` (admits the InstallSnapshot RPC and routes the notification) and `hisardb.point.checkpoint.transfer` (the leader's service). Both default to off, so a production profile still keeps the Ratis default purge bound and installs nothing.

The steps of one attempt (`FollowerInstall`, one per voter):

1. `notifyInstallSnapshotFromLeader` returns the future of the running attempt, or starts one. The leader id comes from the notification, and the attempt reads the newest one on every try. The future completes only with a published base and never fails, because Ratis retries a failed answer about 400 times per second. A failing step is recorded (`installFailure`) and retried after 100 ms, doubling to 2 s.
2. Fetch the leader's base into the publisher's staging directory with the verified client of M1-02e4, asking for at least the offered position minus one. A follower whose published base already covers that position fetches nothing and answers with that base (see [Restart during a follower install](#restart-during-a-follower-install)).
3. `beginInstall` takes the state machine monitor, so no apply is running, and fences serving. From then on reads and writes get `UNAVAILABLE` and a local snapshot reports nothing. An apply or metadata update for an entry at or below the offered position is skipped, because the base covers it. An entry beyond the offer fences the node for good. Aborting an install after an entry was skipped also fences it for good, because the store would lack that entry. An offer that is not ahead of both the published base and the applied prefix is refused, so neither moves back.
4. Publish the stage through the existing `CheckpointPublisher`, then compare the published position with the offer. A rejected publication, or a failure after which the publisher is usable and its pointer is still below the offer, removes the stage and lifts the fence. If the publisher fenced itself or its pointer may already name the offer, the outcome is uncertain: the node is fenced for good and the attempt stops. A published base that differs from the offer does the same.
5. Complete the Ratis future with the base. Ratis then moves the follower's flushed and committed indexes to it, calls `pause()` (the machine moves to PAUSED, which Ratis asserts before reloading) and has the updater thread call `reinitialize()`.
6. `reinitialize` opens a new generation (`points-replay-<uuid>`) from exactly the published base with the restart path, outside the state machine monitor because that can take long. Under the monitor it then points the local checkpoints at it, sets the applied position, starts the lifecycle again, swaps the store and the reported snapshot to the base and lifts the fence, so every step that can fail comes before the swap. The updater then replays the committed suffix. The old generation stays on disk as a restart witness, as after any restart. A failure fences the node, and Ratis closes the division when `reinitialize` throws. Restart then recovers from the published base.

`PointFollowerInstallIT` runs three voters with 16 KB log segments and purge up to the snapshot index, isolates one follower at index 12, writes 300 entries, lets the other two checkpoint and purge past it, heals the network and waits. The follower installs the base, replays the suffix, accepts 20 further writes, publishes its own base and, after the cluster closes, it restarts from its base and its newest generation equals the generation of a healthy voter in values, retry outcomes and expiry entries and in the state marker's watermark and retry counter. The marker's own term and index are left out, because closing the cluster changes leaders and the new term's entries reach only the voters still running: a first version of the check compared them and failed on that. Before the cluster closed, every voter had applied the leader's committed index. A second case makes the leader's transfer fail on its first three chunks and the follower still installs. `FollowerInstallTest` checks that notifications attach to the running attempt, that a failing fetch leaves the future pending and that a leader outside the group is never contacted. Mutation checks: with the PAUSED transition removed the follower stayed at applied index 12 until the 90 second wait ended, with the store swap removed it never applied the suffix, with a failing attempt failing its future two unit cases failed, and with attaching removed the unit case did not finish. Each reverted cleanly.

Review. An independent review of the first version found one blocker, which was fixed: an apply or metadata update inside the fence window latched a permanent failure even when the install later completed or aborted. It also led to the uncertain-publication rule, the reorder of `reinitialize`, an idempotent `pause`, a stop on an unrecoverable error and a guarded executor race. `RatisPointStateMachineTest` covers the install window (skip, entry beyond the offer, abort with and without a skipped entry, no local snapshot) and each of those rules was mutation-checked.

Limits. Faults are open and belong to M1-02e6, and these block enabling the switches in any real deployment:

- A stop between publication and the moment Ratis consumes the answer leaves a published base ahead of the follower's retained log. M1-02e6a lets restart recover from it ([Restart during a follower install](#restart-during-a-follower-install)) and M1-02e6b kills the process at every step of an install ([Kills during a follower install](#kills-during-a-follower-install)).
- Nothing watches an adopted install whose answer Ratis never consumes (for example a term change first). The node then stays fenced with a base ahead of its log. ADR 0003 says it should exit, which waits for the maintainer's availability decision.
- Since M1-02e6a a notification after a completed attempt starts a new attempt instead of returning the old answer, and that attempt answers from the published base when it covers the need. Repeated notifications are not yet tested (M1-02e6c).
- A corrupt or wrong-identity image is covered only by the transfer client of M1-02e4. Stale or equal-index offers with another term, leader or term changes between publication and reload and a leader that dies mid-transfer are untested.
- After `reinitialize` the node serves once its applied position reaches the base, not once it has replayed up to the Ratis commit position as ADR 0003 step 5 words it. Reads still need per-operation consensus, as for any recovering voter.
- The old generation is never deleted, so each install adds a generation and pins the table files it shares with the image. Only one follower, one run on macOS ARM64 and loopback were used. The fail-stop is a fenced node and a closed division, not a process exit.

On December 7, 2026 `mvn clean verify` passed on Java 25 and macOS ARM64 with six protocol, 93 server unit and 47 integration tests. The same tests passed on Linux x86-64 in [CI run 47710605477](https://github.com/hisardb/hisardb/actions/runs/47710605477) for commit d2c0447.

## Restart during a follower install

M1-02e6a covers a follower that stops after it published an installed base and before Ratis moved its log. Its published base then lies beyond the last entry of its retained log, which a restart refused until now, because nothing explained such a base.

- Before publishing, the install writes `install-base` in the voter root: a magic number, the offered term and index and a CRC32C (M1-02e6b keeps up to 16 positions), written to a temporary file, forced, renamed and followed by a directory sync (`InstallRecord`). A torn or damaged record counts as absent.
- `RatisLogRecovery.verify` accepts a published base beyond the retained log, or one that contradicts its term there (M1-35), only when the record names exactly that position. The base term must not exceed the persisted Raft term; the install refuses and retries an offer whose term is above the follower's current term, because the leader serves its current base and that can carry a term the follower has not seen. Retained entries may have any term up to the persisted one: those that are not committed can conflict with the base and are discarded. A configuration entry or witness that the log no longer holds is then accepted because the base covers it. Every other base beyond the log is still refused, as `PointBaseRestartIT` checks.
- After the base is restored, restart deletes the retained segments, which all lie below the base or belong to a contradicting tail, from the highest down, syncing the log directory after each one. Ratis 3.2.1 purges only closed segments when it opens a log that ends below the snapshot: it kept the open segment (entries 0 to 12), its next index stayed at 13 and the leader's entries after the base (613 onward) were never appended, so the follower stayed at applied index 612. Ratis applies the same purge itself after a completed install. A stop during the deletion leaves a shorter contiguous prefix below the base, which the next restart accepts and deletes again.
- After a restart Ratis answers a notification itself when its snapshot, the restored base, covers the leader's first entry. An attempt whose published base already covers the need, which is therefore a defensive path that no test reaches, rewrites the record, adopts the base and answers with it without a fetch. A notification after a finished attempt starts a new attempt. A leader never applies while an install is pending; that fences it.

`PointInstallRestartIT` lags a follower past a purge, holds its install at a step, closes the follower in-process and restarts it with `RatisPointNode.recover`. Stopped after publication and before the answer, the follower restored the installed base 612, had no segment at or below the base, applied the leader's committed index, accepted 20 further writes and then equaled a healthy voter in values, retry outcomes, expiry entries and the state marker's watermark and retry counter. Stopped after Ratis consumed the answer and before the reload, Ratis had already emptied the log and the same checks passed. On the same stopped log, restart verification accepted the recorded base and listed the segments below it, and refused a record for another position, a base term above the persisted Raft term and a witness beyond the base. With the record removed, the voter did not start. `InstallRecordTest` checks the round trip, a torn record and a flipped bit at every byte. Mutation checks: without the segment deletion the first case timed out at applied index 612; without the record check `PointBaseRestartIT` failed, though the voter still refused through the term bound, so the record check is not the only guard in that test; without the term bound the verification case failed. No test reaches the install's refusal of an offer with a newer term.

Review. An independent read-only review found no blocker. It led to dropping a rule that refused retained entries with a newer term than the base (a follower can hold such uncommitted entries, and the rule would have kept a valid voter from starting), to the term check before the record is written, to a directory sync after each deleted segment, and to restoring the refusal of an offer at or below the applied prefix.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 96 server unit and 50 integration tests. The same tests passed on Linux x86-64 in [CI run 47718232010](https://github.com/hisardb/hisardb/actions/runs/47718232010) for commit ebe553c.

Limits. The stop is an in-process close: page cache loss and real process kills are M1-02e6b. Ratis's own purge after a completed install does not sync the directory, so a host crash could bring back a segment below the base next to newer ones and the voter would refuse to start on the gap; that is M1-02e6b too. M1-02e6a never deleted the record; [M1-02e6b](#kills-during-a-follower-install) clears it once the log passes the base. Only one follower, macOS ARM64 and loopback were used.

## Kills during a follower install

M1-02e6b kills a follower's JVM with SIGKILL during an install and restarts it. `PointInstallCrashIT` runs three child voters with both install switches and the purging profile, cuts one follower off in both directions, writes 150 entries, lets the other two checkpoint and purge past it, arms a hold in the follower and heals the network. The hold is either one of the six publisher cuts of the install's own publication or one of three install steps: after publication and before the answer (`PUBLISHED`), after Ratis consumed the answer and before the reopen (`RELOADING`), and after the reopen (`REOPENED`, new). When the follower reports the hold, the test kills it and checks:

- the `install-base` record already names the offered base at every point;
- before `POINTER_SWITCHED` the follower has no pointer, restarts from its own retained log, is notified again and installs again; from `POINTER_SWITCHED` on its pointer names the base and it restarts from it;
- after 10 more writes it applies the leader's committed index, takes 5 more and catches up, and its record is empty;
- after an orderly stop its pointer names the base, only the published image remains, no stage, staged pointer or staged restore is left, and its newest generation equals both other voters in values, retry outcomes, expiry entries and the marker's watermark and retry counter, and holds every acknowledged value.

All nine cases passed (base 346 in each run). Two more cases kill the leader's process after the purge and restart it before the follower is healed, so a new leader term begins, and then kill the follower at `POINTER_STAGED` and at `PUBLISHED`. Both passed.

The test led to three changes:

- **The configuration that Ratis persists from a notification.** At every answered notification, Ratis 3.2.1 writes the configuration entry that the notification carries to `raft-meta.conf` (`SnapshotInstallationHandler`, bytecode). The leader builds that entry from its own configuration without a term, at the index of its latest configuration entry (`LeaderProtoUtils`). Every leader term starts with a configuration entry, so after a leader change that index lies beyond the follower's log: in the leader-change cases the file named index 347 with term 0 while the follower's log held only its first segment. Restart verification then refused every follower killed before the pointer switch, and after a leader change also one killed after it (`Persisted Raft configuration is missing from the contiguous retained log`). The same refusal hit any follower restarted after a notification and before its install published anything, which M1-02e5 did not test. A file with term 0 is never written from this follower's own log, so verification no longer requires the log to hold it; its voters must still equal the fixed group.
- **Clearing the record.** The state machine tracks the lowest outstanding position after a reload, after an aborted attempt and at a restart that finds a record. After an apply or metadata update beyond it, with no install pending and the Raft log flushed beyond it, it removes the positions below both indexes and deletes the record when none remain. A failed removal is retried with the next entry.
- **Several positions.** The record holds up to 16 positions instead of one, so a second install that starts before the log passed the first base keeps the first base explained. Restart accepts a base beyond the log when the record holds it. `PointInstallRestartIT` checks a record with an earlier position next to the base.

Mutation checks: without the configuration rule both leader-change cases refused to restart, and with the first version of the rule (term 0 accepted only at a retained index) the four cases before the pointer switch failed; without clearing, the `REOPENED` case failed its check that the record is empty.

An independent review of the first version found no case in which restart accepts a lost or replaced log. It found the leader-change refusal, the overwritten record, a check that an emptied log refuses to start (it passed through a newer generation's witness whether or not the record existed, so it was removed) and that Ratis purges the old log on another thread while the store reopens, so `REOPENED` is not a point before the purge. The segment list printed at each kill shows what was left.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 98 server unit and 61 integration tests. The same tests passed on Linux x86-64 in [CI run 47769658702](https://github.com/hisardb/hisardb/actions/runs/47769658702) for commit c8089fc.

Limits. SIGKILL keeps the page cache, so a power loss at the same points is untested. Ratis's purge after a completed install unlinks segments without a directory sync (segment creation is synced since M1-22), so after a power loss a segment below the base could come back next to newer ones, or the record could be gone while the first entry after the base is not, and restart would refuse. That fails closed and stays a power-loss limit, like the other unsynced unlinks of [Crash tests around publication and purge](#crash-tests-around-publication-and-purge). A kill inside that purge is not targeted. Ignoring a configuration file with term 0 removes a check that the log reached the configuration entry; for a fixed voter group the witnesses, the persisted term and the incarnation remain. Each case uses one follower and loopback on macOS ARM64.

## Offers and images through the install path

M1-02e6c checks how the install handles images and offers it should not use, and notifications that repeat. Each case and the check that handles it:

| Case | Handled by | Evidence |
| --- | --- | --- |
| The leader's image is damaged at rest | The transfer verifies every file digest before the attempt sees the stage; the attempt records the failure and retries | `PointFollowerInstallIT`: the follower failed with a digest mismatch, had no pointer on disk and applied nothing for 3 seconds; once the leader published a new base, the waiting attempt installed it, and the follower caught up and equaled a healthy voter |
| An image of another group, incarnation or voter set | The same transfer client, which the attempt calls with its own identity | `CheckpointFetcherTest` and `CheckpointTransferIT` (M1-02e4), not repeated through the install path |
| An offer below the published base, or at its index with another term | `beginInstall` refuses an offer that is not ahead of the published base or the applied prefix; the term is not compared, so a same-index offer is refused whatever its term, which is stricter than the specification asks. Through the attempt it is not reachable: a published base that covers the need is answered before any fetch, and the fetch refuses an offer below the need | `RatisPointStateMachineTest`: both are refused and nothing changes; the offers are also not ahead of the applied prefix, so the test does not show which guard refused them |
| An answer below the follower's last log entry | Allowed since M1-35; before, the attempt waited for a base at that index. If the log holds another term at the base, see [below](#a-former-leaders-uncommitted-entries) | `RaftLogInstallTest` for the log writer; `PointFollowerInstallIT` for a contradicting tail |
| The follower already applied what the leader no longer has | The attempt publishes a checkpoint of its own prefix and answers with it, without a fetch | `FollowerInstallTest`: it answered with its own base 2, with a leader outside the group, from which a fetch would fail |
| A repeated notification | Ratis answers it from the follower's snapshot when that covers the leader's first entry, and calls the state machine only after the previous answer was consumed (bytecode); a notification after a finished attempt starts a new one | `PointFollowerInstallIT`: a follower that lagged past a second purge after its first install installed a second, later base, caught up, emptied its record and equaled a healthy voter. Ratis's own answer to a repeated notification is not observed |

Until M1-35 an answer never lay below the end of the follower's log. That rule closed a hazard that the review found in Ratis 3.2.1. After an answer, Ratis sets the log writer's written and flushed indexes to the answered index (`SegmentedRaftLogWorker.syncWithSnapshot`) but keeps the entries after it. If the follower's log extended beyond the answer, the next append writes after the old end and fails the writer's check that each entry follows the last written one, and Ratis closes the division. A notification normally means the follower's log ends below the leader's need, so this needs a leader that sees the follower further behind than it is. A log that grows while the install runs reaches it too: requests accepted before the install can wait for a slow log sync. The patched log worker goes on after the log's own end (M1-30, `RaftLogInstallTest`).

Ratis calls `takeSnapshot` on its updater thread, and the own-prefix answer calls it on the install thread. One lock now covers the install check, the publication and the reported base, and also `beginInstall` and the adoption of a published base, so a late snapshot can neither overwrite the reported base nor publish after an adoption.

Review. An independent review of the first version found the answer hazard above (a blocker for the own-prefix answer and, under a stale view, for a fetched offer), the snapshot race and weaker test assertions; all are addressed here.

The first full build with the second-install case failed it once: the follower caught up with its base unchanged at 612, so no second install had happened, while the case passed alone. Catching up without an install needs a voter that still held the entries, and the test had waited only for the original leader's purge, so a leader change to the other voter before its own purge explains it; the run left no evidence of the leader change. The lag helper now waits until both other voters have purged past the follower, which every case in the file uses.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 99 server unit and 63 integration tests. The same tests passed on Linux x86-64 in [CI run 47784528377](https://github.com/hisardb/hisardb/actions/runs/47784528377) for commit 024ff25.

Limits. The damaged image was damaged in its copied options files only; table files are shared with the leader's live store and were not touched. The stale leader view was not produced in a cluster, so the own-prefix answer and the raised need have unit tests only, and the kill matrix of M1-02e6b does not include the own-prefix steps. Only one follower and loopback on macOS ARM64 were used.

### A former leader's uncommitted entries

A leader that is cut off keeps appending entries that never commit. The group goes on and purges, so the former leader needs an install when it returns. Its entries can end above everything the group has (M1-35).

- The voter takes any base that covers its need and its applied prefix. If its log holds another term at the base, that entry and every later one never committed. The voter publishes the base and stops with "The log holds uncommitted entries that contradict the installed base; the restart drops them". In production this is an exit with status 70.
- The restart restores the base and deletes the log. It needs no other voter. The leader then sends the entries after the base.
- A restart refuses the start if a committed entry contradicts the base ([ADR 0003](../adr/0003-follower-checkpoint-install.md) decision 4).

Before this change the voter waited for a base at the end of its own log. On an idle group it waited for good while it reported itself as serving, and if the third voter then failed, no write committed. A tail that ended exactly at the base, with a stop between the publication and the answer, left a voter that refused to start.

`PointFollowerInstallIT` reaches both cases in a cluster. `aFormerLeaderWhoseTailEndsAboveTheGroupsLogInstallsAndCommitsWithoutTheThirdVoter` keeps the third voter closed. `aRestartDropsATailThatContradictsTheInstalledBaseAtItsEnd` also checks the restart rules on the same files. Both fail without the change. The stop is a fenced node and an orderly close in these tests, not a kill or a power loss.

An independent review of the first version found two blockers, both reproduced and fixed:

- **A rebuild that stopped after it recorded a base inside the tail** refused every later start once the peers offered a later base, because the recorded base also contradicted the log. `PointBaseRebuildIT` covers it.
- **The serving fence** took the index of the configuration that came with the notification. That entry of the leader may never commit. If the leader was lost, the restarted voter could lead the group and refuse every request. A fence no longer uses such a configuration. `PointFollowerInstallIT.aRestartedVoterServesAlthoughTheNotifyingLeadersConfigurationEntryIsLost` covers it.

It also found two narrower paths by reading: a voter whose log is committed beyond the offered base stopped although it could go on, and an append queued before the install could put another term at the base after the check. Both are fixed. A second review reproduced the first in a cluster and found no blocker. `aFollowerWhoseLogIsCommittedPastTheOfferReplaysTheRestAfterTheInstall` sends the notification in the leader's name, and `aVoterWhoseLogContradictsTheBaseOnlyWhenRatisConsumesTheAnswerStopsAndRestarts` replaces what the voter reads from its log, so neither shows how often this happens.

## Leader changes and fail stop during a follower install

M1-02e6d covers leader and term changes during an install and puts the layered fail stop of [ADR 0003](../adr/0003-follower-checkpoint-install.md) decision 6 in place for M1.

How Ratis 3.2.1 behaves here (bytecode of `SnapshotInstallationHandler` and `RaftServerImpl`):

- A completed answer is only stored. The next InstallSnapshot notification from a leader consumes it, pauses the state machine and starts the reload.
- Until then the follower refuses every append (`checkInconsistentAppendEntries`).
- While an attempt runs, a notification is answered with IN_PROGRESS and never reaches the state machine. A notification whose first available index is below the one that started the attempt fails a precondition, so such a leader cannot consume an answer either.
- A failed answer resets the in-progress state, and the next notification calls the state machine again.

These hazards follow, and each is closed:

- **Before publication.** A leader that dies during the transfer, or loses its term, held the attempt for good, because no later notification could redirect it, and the follower refused the next leader's appends. An attempt that has published nothing now ends with a failed answer after the try that runs, once the division's term has moved past the one at its start. The next leader then either replicates or notifies, and that starts a new attempt.
- **After publication.** An answer that the leader never consumes leaves the follower refusing appends forever. A leader sends a notification only while it lacks the follower's next entry. A new leader may still hold it. The leader that started the install returns to notifying after the next refused append, because the follower then names an entry before that leader's first one (M1-41, a patch of Ratis; before it, a follower that restarted during the install could stay behind for good). After the answer, the attempt waits for the reload to start. The follower repeats the notification to its own Ratis division at once, as soon as Ratis names a new leader, and otherwise every 167 ms (a third of the shortest election timeout), until Ratis pauses the state machine for the reload. It does so in the name of the leader and in the term the division follows then (M1-32). Ratis treats it as a repeated message of that leader: it consumes the answer, or refuses it if the term has moved on. The follower reads the term and the leader in one hold of the server's monitor, so it never names an old leader for a new term. While no leader is known, or if the follower itself was elected, it waits. The repeat must be this quick when only two voters are left. After ten refusals in a row a Ratis leader waits about a second between requests, and after thirty about five, unless a reply arrives, so a new leader that needs this follower can lose its majority a little more than a second later. It then stands for no election for 10 seconds. If that still happens, the group commits again after about 11 to 12 seconds (11 were measured with the shorter election timeout before M1-28). Keep the deadline below well above these 10 seconds. When the deadline passes, or the node is fenced first, the node fails stop. The deadline defaults to 30 seconds (`hisardb.point.install.reload-deadline-ms`) and ends when the reload starts, so a long reload of a large base does not trigger it. `PointFollowerInstallIT` and `PointInstallCrashIT` cover both causes; the first timed out without the repetition.
- **During the reload.** The leader can purge past the installed base while the follower still reloads from it, and then notifies again. The next attempt waits until the reload has returned to Ratis (M1-37). The follower refuses appends meanwhile, so the waiting attempt ends at once if the term moves.

**Random combinations (M1-38).** `PointInstallStormIT` cuts one voter off in each round, often a leader with uncommitted writes, lets the others write and purge past it, and heals it so that it has to install. Leader changes, slow syncs of the log and of votes, purges and restarts follow at random, one after the other or overlapping, in most rounds while the install is held at one of its steps. Some purges run while the installing voter is cut off once more. Each voter is a process of its own. In the end every acknowledged write must have left its retry outcome, every key must hold its last acknowledged value, the three voters must hold the same state, and no term may have had two leaders. The run fails if a kind of fault never met an install: another voter must have led, a sync must have been slowed, a newer base must have been published, or a voter restarted. `PointInstallStormDiskFaultIT` adds a power loss to every restart. A run takes three new seeds and prints them with every schedule; `-Dhisardb.storm.seeds=1,2` repeats given ones. A seed fixes the schedule of the planned rounds, not the timing or the extra rounds that repeat a missing kind of fault, so a repeated seed may pass.

Independent review. A review of the first version found no blocker. Its findings are fixed here:
- An attempt whose adoption was neither answered nor aborted (a failed record write whose cleanup also failed, or a failure in the step hook after publication) could have its answer failed on a term change. It now fails stop.
- A fence or a close by Ratis while the answer waited, and the orderly close, had no tests. A close by Ratis now fails stop too, also when it interrupts the wait.
- The start term was sampled late; it is now taken when Ratis hands over the notification.
- The deadline is checked to lie between 1 ms and one day.
- Two claims were corrected: about when a new leader consumes an answer, and about why a Ratis group remove can block.

A fail stop now fences the node and runs the configured action. `exit`, the default, halts the JVM with status 70 without shutdown hooks, as SIGKILL does in the crash tests, and the restart recovers through the verified path. `fence` keeps the old behavior for tests that run several voters in one JVM. The cases that fail stop are:

- an uncertain or mismatched install publication;
- a failed reload;
- a reload that starts on a fenced node;
- an aborted attempt that skipped entries;
- an adoption that was neither answered nor aborted;
- a fence or a close by Ratis while the answer waits, and an unrecoverable error in the attempt;
- an answer that Ratis does not consume within the deadline;
- a failed Raft log write, reported by `notifyLogFailed`, except during the node's own close ([ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md)). Ratis 3.2.1 keeps the division running after it, with a log that accepts no further entry. `RatisPointStateMachineTest` covers the callback, and a real failed write on Linux is in [Raft log write failure](#raft-log-write-failure).
- a RocksDB failure while committed state is applied, such as a WAL sync that failed with EIO (console reason `Point storage failed`; maintainer decision, December 8, 2026). After a failed sync neither the files nor the page cache can be trusted, so the node neither retries the write nor serves from that store; the restart builds a fresh generation. See [Point storage write failure](#point-storage-write-failure).
- an I/O error of a local storage operation on any other path, `EROFS` included, with no retry, unless an explicit exception applies ([ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md), maintainer decisions of December 9, 2026). The console reason names the path:
  - `Point storage failed while checkpointing`: creating or pruning a local checkpoint;
  - `Point storage failed while reading a scan page`;
  - `Point storage failed while serving a checkpoint`;
  - `Point storage failed during an install`: staging, recording or publishing an install, retiring its record, or retiring the generation it replaced;
  - `Point storage failed while reading its free space`.

  See [Local storage I/O errors](#local-storage-io-errors). Out of space keeps the handling of [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md), and a transfer failure between voters is retried.

Since M1-04i every other permanent fence fails stop too ([permanent fences](#permanent-fences-fail-stop)): an application failure that is not RocksDB's (for example a malformed stored entry), and a scan page read that fails for another reason than an I/O error (for example a corrupt block). A local checkpoint that fails for another reason than an I/O error, out of space included, is retried after a backoff.

| Case | Evidence |
| --- | --- |
| The leader dies while it streams its base | `PointInstallCrashIT`: the leader held its first chunk and was killed. The remaining voter led, and the follower, without a fail stop, installed that voter's later base (not the dead leader's), applied its committed index and, after the old leader's restart, equaled both voters |
| The leader dies after the follower published, and the next leader kept its whole log | The follower exited with status 70 and "did not consume the install answer" after the 10-second test deadline. It restarted from the published base, caught up and equaled both voters |
| The leader dies after the follower published, and the next leader purged at least as far | The next leader's notification consumed the answer: the follower reloaded base 346 without a fail stop, caught up (in the full build through a second install of the next leader's base 432) and equaled both voters |
| Term change, deadline, consumed answer, failed reload, fence and close while waiting, skipped entries | `FollowerInstallTest`: an attempt ends when its term moves and the next notification starts a new one; an unconsumed answer fails stop and a consumed one does not; a reload whose base disappeared fails stop; a fence while waiting, a reload started on the fenced node and a close by Ratis fail stop, while the node's own close does not; an aborted adoption that skipped an entry fails stop |

In the two published cases the next leader cannot commit anything while the follower refuses appends and the old leader is down. The tests therefore wait for its leadership flag rather than a committed read, and restart the old leader to give it a quorum.

Mutation checks:
- Without the term rule the unit case failed, and in the cluster the next leader never committed a read.
- Without the deadline the unit case failed, and the follower kept running instead of exiting.
- When the orderly-close exception was removed, or the close by Ratis was ignored, the close case failed.

Limits:
- A fail stop from `reinitialize` can halt the process while Ratis purges the log below the base on another thread. That is a kill inside the purge after a completed install, which M1-02e6b lists as not targeted, so this exit path is not covered by a kill test.
- No test changes the term while the transfer is still running without a leader death. A deposed leader that still serves its base is fetched from, and its base is committed, so that offer is valid.
- The deadline is not tuned against real reload start times. A stop caused by a deadline that is too short only costs a restart.
- One follower and loopback on macOS ARM64 were used.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 106 server unit and 66 integration tests. The same tests passed on Linux x86-64 in [CI run 47799011047](https://github.com/hisardb/hisardb/actions/runs/47799011047) for commit 818b9ea.

## A first start that was cut short

A voter whose process dies or loses power during its first start starts again by itself (M1-42). Before December 23, 2026 it stayed down until someone removed its directory.

The first start works in this order, and each step is durable before the next:

1. The mark `voter-starting` is written, then the identity `voter-genesis` is published. `start` accepts a directory that holds nothing but the lock file, the mark and an unpublished identity.
2. The checkpoint directory and the store are created.
3. The Raft directory is created with a `raft-meta.conf` that names the fixed voters and has no term, and last with a `raft-meta` that holds term 0 and no vote. HisarDB writes both. Ratis's own format syncs only the innermost directory, and Ratis writes `raft-meta.conf` only when it applies the first configuration entry.
4. The mark is removed. Only then does Ratis start, so the voter cannot vote or acknowledge anything earlier.

What `recover` finds decides what it does. It first syncs the voter's directory and the one above it.

| State | Result |
| --- | --- |
| The mark, no `raft-meta`, and only what steps 1 to 3 leave | The voter has promised nothing. The remnants are deleted and the first start runs again, with the space check of a new voter |
| The mark and `raft-meta` | The voter recovers like any other, and the mark goes |
| No mark, and `raft-meta`, `raft-meta.conf` or a directory above them is missing | Files are lost. The start is refused and nothing is changed. This includes voters from before the mark existed |

In a cluster with a keyspace map a new voter first goes through a [founding](#founding-the-ranges), and the steps above follow it. Only tests have clusters without a map; there a process calls `recover` when `voter-genesis` exists and `start` otherwise.

**A restart without a base** replays the log into an empty store. RocksDB needs several files before a store can be read, and the next restart refuses a store that it cannot read, because the store could have been the witness of an applied entry. A voter that died while this store was created therefore never started again. The empty store is now built under a `restore-*` name and renamed when it is complete, as a store from a base already was.

**A log segment without its header.** Ratis creates an open segment, preallocates it, then writes and syncs the header, and only then writes an entry. A voter of any age that dies between these steps leaves an open segment without a complete header. The restart check refused it; it now counts as empty if it is the last segment and holds only the beginning of the header and padding. Ratis then deletes it. Any other byte, or a closed segment without a header, is damage and refuses the start.

| Case | Test |
| --- | --- |
| The process dies as soon as each of 13 files of the first start exists, and once when Ratis replaces `raft-meta.conf`. The voter starts again, and the group then commits without another voter | `PointFirstStartIT` |
| The same at nine points of the second start, while the empty store is built and opened | `PointFirstStartIT` |
| The same with a power loss that drops every write that was not synced | `PointFirstStartDiskFaultIT` (Linux) |
| A voter restarts three times without ever seeing a quorum, and keeps its term | `PointFirstStartIT` |
| A voter that lost `raft-meta`, `raft-meta.conf` or the directories that hold them is refused | `PointFirstStartIT` |
| An empty segment, half a header, only padding, and half a header with padding are accepted; a damaged header, a byte after the padding and a closed segment without a header are refused | `PointFirstStartIT` |

**Limits.** A voter that an older build created and that died in its first start is still refused; its directory has to be removed by hand. Ratis only logs a failed write of `raft-meta.conf`; the file of the first start then stays, and a restart accepts it.

## A lost voter is replaced by an operator

The three voters of a Raft group are fixed. A voter whose disk is lost for good stays out: with an empty disk it does not start again ([founding](#founding-the-ranges)). The group goes on with two voters and stops serving if one of them fails, until an operator [replaces the voter](#replacing-a-voter). That works for the ranges of a keyspace map. A group without one, which only tests use, keeps its voters.

## Several voters in one process

`RatisPointHost` holds one voter for each Raft group behind one peer endpoint (M2-00, [ADR 0003](../adr/0003-follower-checkpoint-install.md) decision 6). Each voter has its own directory, Raft log, store and checkpoints. [Several groups on a node](#several-groups-on-a-node) describes the keyspace map, the routing and the limits they share. A single voter with a server of its own (`RatisPointNode.start` and `recover`) works as before. Since M1-44 it releases its directory lock under the same proof, except for the time at which the log worker ended: its process ends with it. A close or a failed start that cannot prove the end within ten seconds after Ratis has closed reports so and keeps the lock until the process ends, and a close that hangs keeps it meanwhile.

**Restart of one voter.** When an install leaves a voter's state in doubt, the host restarts only that voter:

1. The voter is fenced. Its peer messages are refused with `UNAVAILABLE` and its open peer calls are closed, so that the peers start new ones.
2. Ratis removes the division and keeps its directory.
3. The host waits until Ratis has closed the division, no peer message is handled by the old instance, no thread of the division or of the voter is left, the log worker ended before Ratis stopped waiting for it, and the store and the publisher are closed. Then it releases the directory lock.
4. A fresh instance recovers with the checks of a process restart.

If steps 1 to 3 take longer than 30 seconds, or Ratis cannot add the fresh division, the process ends with status 70. A recovery that fails for another reason is tried again after a pause of one second that doubles up to five minutes. `RatisPointHost.status` names the state, the number of restarts and of failed recoveries, and the last failure.

An I/O error of the local storage, a Java `Error`, and every fail stop that does not come from an install still end the process, with all its voters. While a voter already restarts, other failures than the first two only fence it, because the fresh instance checks everything again.

**Evidence.**

| Case | Test |
| --- | --- |
| An unfinished adoption, an answer that Ratis does not consume, and a failed reload each restart one voter. The other group is led from the same process and acknowledges every write. The fresh voter then commits without the third one. | `PointHostRestartIT` |
| 40 restarts of leaders and followers under writes: nothing acknowledged is lost, the term never falls, and open files and threads do not grow | `PointHostRestartIT` |
| A log worker that hangs in a write: the process stops, no second instance starts, and the directory stays owned | `PointHostRestartIT` |
| A log worker that ends after one second: the voter restarts. One that ends after five seconds: the process stops, because Ratis has freed its buffer meanwhile | `PointHostRestartIT`, `LogWorkerEndTest` |
| A peer message inside the old division holds the fresh one back | `PointHostRestartIT`, `PeerGateTest` |
| A recovery that fails is tried again; a division that Ratis cannot add stops the process; an I/O error or an `Error` stops the process, an I/O error also during a restart | `PointHostRestartIT` |
| Two voters of one process restart at the same time; the host closes during a restart and during the pause before the next try; a voter that does not close stops the process | `PointHostRestartIT` |
| The process dies at each step of the restart and at five moments after the fence. The next process recovers both groups. | `PointHostCrashIT` |

**Not covered:** a client request that waits for a voter while it restarts gets an error and has to be sent again. Power loss during the restart of one voter is not tested on its own; the fresh instance uses the restart path that the power-loss tests cover. A group whose apply or log stands still holds up neither its own requests nor the other groups of its process (`PointStalledApplyIT`, M1-39: four groups led by one process, 100 waiting requests, held for six seconds, also with values that would fill the log's queue).

## Several groups on a node

A keyspace map divides the keys into ranges and gives each to one Raft group ([ADR 0012](../adr/0012-placement-and-ownership.md), M2-01).

**A node needs a map for [collections](collections.md)** (version 2, M3-14). It has `groups` in the place of `ranges`, and no bounds: the group with the number *i* is the one at place *i*, from 0. [`hisardb map create`](running-a-node.md#make-the-map) writes it. The rest of this page describes the layer below, and its tests also use maps with bounds of keys (version 1), which a node refuses.

```yaml
version: 2
incarnation: "00112233445566778899aabbccddeeff"
groups:
  - group: "6f1c0f1e-6f0e-4a53-9d5e-0d6f1f3f0a01"
    voters: ["node-a", "node-b", "node-c"]
    preferredLeader: "node-a"
epoch: 1
```

**The map** is a YAML file (`KeyspaceMapFile`) with the cluster incarnation, an epoch, and for each range its bounds, group ID, three voters and preferred leader. A bound is `utf8:` and text or `hex:` and bytes. The deployment gives the SHA-256 digest of the canonical form separately, and a node whose file does not match does not start. A gap, an overlap, a wrong order, a group or a voter twice, an unknown field and more than 48 voters on a node are refused. The map does not change during the life of a cluster.

**Ownership.** Every voter keeps the epoch, the digest, its group and its range. It refuses to start with another map, also at the same epoch. The leader checks the key before it proposes, and every voter checks map, group and range again when it applies. A committed command that fails this is a broken invariant: it has no effect and stops the process.

**The first start.** With a map, the leader of a new group proposes the bootstrap only after both other voters have confirmed the same map and group. A group with a voter that is down or has another map therefore does not begin. Independently of this, no voter stores an entry of another map or of a node without one, or a Raft configuration with other voters or addresses than its own: it refuses the message and logs an error once. A host takes only the voters that its map names. Before all this the voters are founded.

### Founding the ranges

The first voters of a range agree on who they are before any of them starts ([ADR 0014](../adr/0014-membership-change.md) decisions 3 and 4, M2B-02). A node whose disk was lost or replaced therefore never votes again under its old name.

1. **Asked for.** The operator asks each node once for the founding (`RatisPointHost.found`). The node writes the range's record with the number 0. There is no setting for it, and `recover` never creates a voter: without a record it fails.
2. **Prepared.** The voter draws an ID of 128 random bits, which its `voter-genesis` holds.
3. **Fixed.** Once it knows the IDs of the other two, the voter writes all three to `group-voters`, for good.
4. **Begun.** Once both others have fixed the same three, or one of them has begun with them, the voter raises the record to 1. Only then does the [first start](#a-first-start-that-was-cut-short) run.

Each step is durable before the next, and a node that stops goes on with `recover`. A node only asks the others what they hold (`hisardb.v1.Founding/Ask`, every 200 ms) and writes only its own state. All three nodes must be up until each voter has begun. `RatisPointHost.status` says `FOUNDING` and what the voter waits for.

**The directory of a range** holds `range.lock`, the record `range-record` with the highest number of a group that the voter began, and one directory for each group, `group-1` for the first one.

| What a node finds | Result |
| --- | --- |
| No record and no files of a voter | `recover` fails. Only a founding creates a voter |
| The record says 0 | The founding goes on. It is refused if there is a directory of a later group |
| The record says 1 or more | The voter is in the group with the highest number that has a directory. A founding is refused |
| Files of a voter without a record, a damaged record, or a begun voter whose directory, identity or `group-voters` is lost or damaged | Refused, and nothing is changed |

**When the founding does not finish.** The status names the node that is away, that has another map, or whose voter does not fit. A full volume only delays the founding; an I/O error stops the process.

`RatisPointHost.abandonFounding` gives up a voter that has not begun and removes its files. Then the founding can be asked for again on that node. It works from the directory alone, so it also helps after the node's map was corrected or if the voter's files are damaged. If the list `group-voters` is damaged, the operator has to insist.

- A voter that has not fixed the others yet is given up freely.
- Afterwards another voter may have begun with it. For that one it is then a lost voter, and only the replacement that M2B adds brings it back. So the call asks the others first. It refuses if one has begun with this voter, if one does not answer, or if all three fit and the founding only has to go on. The operator can insist.
- If several voters have to go, give up and found again one node after the other.
- A voter that has begun is never given up, whatever the operator says.
- If the process stops while a voter is given up, the founding may go on with a new voter on this node. It can be given up again.

A voter that waits does not show that no other one serves.

**Limits.** A volume that is restored from an older copy is not noticed. The founding asks only the other first voters; a node that got a voter of the range later is asked from M2B-05 on. A first voter that has gone on to a later group answers with the number of that group, and then the founding ends with nothing fixed: also if the later group names the voter that asks. Requests between nodes are not authenticated before M3-04.

| Case | Test |
| --- | --- |
| Late answers, stops after each step, lost disks and voters that were given up, in random orders: voters that begin with different ones have none in common | `FoundingTest` |
| Two voters wait for the third; a restart goes on; a node with a lost disk gets no voter by itself, and does not vote if a founding is asked for by mistake; two maps, and their correction after a restart | `FoundingIT` |
| Giving up: from a host that is closed, by several calls at once, a voter that fixed while others do not answer, a voter that is being opened, an interrupted call; a restart of the voter right after its founding while the host closes; a full volume and an I/O error during the founding | `FoundingIT` |
| Giving up when the write of the record failed halfway, with damaged files, and stopped after each step | `FoundingTest` |
| Each byte of the three files flipped, and each file cut or lost | `FoundingTest` |
| The process dies at ten points of the founding and the first start | `PointFirstStartIT` |
| The same with a power loss that drops every write that was not synced | `PointFirstStartDiskFaultIT` (Linux) |

### The end of a group

A range keeps its ID for ever, while the Raft groups that hold it can follow each other ([ADR 0014](../adr/0014-membership-change.md) decisions 1 and 2, M2B-03a). **This is a part of the replacement of a voter: a group can end, and the voters that stay go on in the next one. The operator starts it with [one command](#replacing-a-voter).**

`Succeed` is a command of the log. It names the range, the group that it ends, the successor with its number, three voters with the addresses of their nodes, and the preferred leader. Every voter decides alike when it applies the command at an index S (`Membership.refusal`). If a rule is broken, the entry changes nothing and the answer names the rule:

| Answer | The step |
| --- | --- |
| `OTHER_RANGE`, `OTHER_GROUP`, `OTHER_NUMBER` | is not one from this group to the next one |
| `USED_GROUP_ID` | names this group or the first one as the successor. The groups between them are not known here; that no ID comes twice follows from drawing it at random |
| `SHARED_NODE` | has two voters on one node or with one address |
| `NOT_ONE_REPLACED` | does not keep exactly two voters, each with its node and its ID, or gives the third one the ID of a voter of this group |
| `PREFERRED_LEADER_ELSEWHERE` | names a preferred leader that is not a voter |

Otherwise the store keeps the step with the state at S, and from then on:

- **The store and its images stay at S.** Later entries, those of Ratis included, move only the position in memory. So a checkpoint is due only up to S, and an [install](#follower-install) is answered with the image at S, although later entries were applied.
- **Every request is refused** with `UNAVAILABLE` / `GROUP_ENDED`, by every voter that knows the end. One that was already in the log gets the same answer when it is applied. Neither had an effect. A request that was applied before S gets its result, also if the answer leaves later. A scan over several groups is the exception: if one of them has ended, it fails with `SCAN_SNAPSHOT_UNAVAILABLE` at the end of its wait of 5 s (M2B-05).
- **Open scans end** with `SCAN_RESTART_REQUIRED`: no marker of this group can prove their pages any more.
- A restart, a replay and an install find the end in the image or in the log.
- **Known gap:** a voter whose base is damaged and whose log also lost its last entries cannot rebuild itself in a group that has ended. The mark of the synced log names an entry after S, and no image ever reaches it. Its data is complete on the other voters. A voter whose base holds the end goes on without its old log ([below](#going-on-in-the-next-group)). One that has neither [joins the next group](#joining-a-later-group) if that one names it.

| Case | Test |
| --- | --- |
| Each broken rule, the form of the command, and each cut of it | `SuccessionTest`, `RocksPointStoreTest` |
| Every kind of command after S, and an entry of Ratis after each: the store and an image are byte for byte those at S, also after a restore | `RocksPointStoreTest` |
| No checkpoint is due after S; an install adopts the image at S | `RatisPointStateMachineTest`, `FollowerInstallTest` |
| Writers go on while the group ends: every acknowledged write is in the state at S of all voters, and none that was refused is. A new leader, two restarts of all voters, and a voter that was away and installs the image | `GroupEndIT` |

### The directory of the next group

A voter that stays goes on from the state at S ([ADR 0014](../adr/0014-membership-change.md) decision 5, M2B-03b). `RangeDirectory.succeed` takes an image at S and does three durable steps:

1. **Filled.** `next-<number>` gets all that a voter has before it starts: its identity with the ID that it keeps, the step in `group-step`, a published base at S, the witness and the install position S, and a Raft directory with an empty log, the term of S and no vote. The base has the same data and the same outcomes of mutations, under the identity of the new group and without the end of the old one. Its tables are hard links.
2. **Appeared.** One rename makes it `group-<number>`.
3. **Raised.** The record gets the number. Only then is the voter in the new group.

The directory of the old group is only read. `group-step` says for good which group it is: number, ID, voters, their addresses and the preferred leader. The keyspace map knows only the first group.

| What a node finds | Result |
| --- | --- |
| `next-<number>` | Never had a name, so it is removed. The step is done again |
| A directory above the record | Used as it is, and the record is raised. The record may be what was lost |
| The record names a group without a directory | Refused. That group is not created again |
| A record that says 0 next to a later group, or a directory that belongs to another group | Refused |

A step that this group cannot take, that does not name this voter, or that is not the one in the image changes nothing.

| Case | Test |
| --- | --- |
| The new base, log, vote, witness and voter ID, checked as a restart does; retries across S; the old directory is unchanged; two steps in a row | `SuccessorDirectoryTest` |
| A stop after each step, tried again by the same process and by the next one; each row of the table above | `SuccessorDirectoryTest` |
| The same with a power loss that drops every write that was not synced | `SuccessorDirectoryDiskFaultIT` (Linux) |

### Going on in the next group

The host moves each voter by itself ([ADR 0014](../adr/0014-membership-change.md) decisions 5 and 8, M2B-03c). The range has the same slot, the same place among the limits of the process and the same ID for clients before and after.

1. **`MOVING`.** The voter has applied the end, or an install brought it. If the step names it, the host publishes an image at S and fills the [directory of the next group](#the-directory-of-the-next-group). The old instance still runs, so that it can give the others what they need.
2. **It waits until the voters that go on know the end too**, at most 30 s. A follower hears only from a later message that an entry is committed. If the third voter is dead and the leader left at once, the follower could never learn it from the old group. The wait is that long because a follower that was cut off for a moment heard of the end only 10 s after the path was back. If the wait ends without an answer, the host logs who may not know the end. Knowing is not durable: a follower that stops before it has an image at S is left behind and [joins the next group](#joining-a-later-group) when it is back. For a voter that does not even answer, that has begun in the next group or that knows the end itself, the wait lasts about 2 to 4 s. A node that got a new voter for a lost one is not waited for: it has no voter in the group that ended.
3. **It leaves the old group.** The instance ends as one that failed stop does: only after nothing of it can write any more. If it fails before that, it leaves at once, and a fresh one starts from what is durable.
4. **It serves in the next group** (`SERVING`). Two voters are enough.
   It does not read its base first, because the range takes no write meanwhile: it wrote the base itself a moment ago and compares only the key, size and modification time of each file. A start after a stop in between reads the whole base.
5. **It reads its base** once it has applied an entry of the new group. Most tables come from the image before, whose digests the new one took over, so nobody may have read them for long. If one is damaged, this voter restarts and gets another base [from a peer](#rebuild-a-damaged-base-from-a-peer). It needs one that holds the entries of the new group, so it may have to wait until the new voter has joined and the group has a majority again.
6. **The directories of older groups go** when the base was whole. Until then a voter may hold the only copy of the state at S.

The log says how long each step took (`serves in the group … It took: …`), and what a start spent its time on (`started with a base of … It took: …`).

A voter that the step does not name becomes `ENDED`. It keeps its state, answers its old group and does not count as serving or among the voters that the node has room for. The host never deletes it by itself; the operator [does](#deleting-a-voter).

A stop at any point is finished at the next start. Before it starts anything of the old group, the host looks for the end in the voter's own image; if it is there, the old group does not start again and its log is not read. Without such an image the old group starts, and the voter finds the end in its log. A damaged image is left to the start of the old group, which gets another one from a peer.

If the next group cannot be prepared, for example because the volume is full, the voter restarts and tries again with growing pauses. An I/O error stops the process.

**Limits.** Clients find the group only on nodes that the keyspace map names for the range (M2B-05).

| Case | Test |
| --- | --- |
| Writers go on across the step with two voters, a repeated mutation from before S, a restart of all; the other group does not notice | `NextGroupIT` |
| The third voter is dead and the follower does not know the end when the leader is ready | `NextGroupIT` |
| Two steps in a row; the older directories go | `NextGroupIT` |
| Both hosts close at each step; the process of one dies at each step | `NextGroupIT` |
| A table of the voter's image is damaged when the group ends | `ReplaceVoterIT` |
| Which start reads its base, and which compares stamps | `CheckpointPublisherTest`, `SuccessorDirectoryTest` |
| The own image holds the end, or is damaged: each kind of file lost, cut and changed | `SuccessorDirectoryTest` |

### Joining a later group

Three kinds of voters cannot go on by themselves: a new one, one that was away when its group ended, and a first voter that had not begun by then. They get the state from a voter of the later group ([ADR 0014](../adr/0014-membership-change.md) decisions 3, 5 and 8, M2B-03d).

**Preparing.** `RatisPointHost.prepare` is the request of an operator. The node draws the voter's ID, writes it to `voter-prepared` and the record with the number 0, and returns the ID, which the step then names. The voter is `PREPARED`: it runs nothing and waits. Repeating the request returns the same ID until a step has named the voter. A node that has or had a voter of the range refuses, and a prepared voter founds nothing. The node need not be in the keyspace map; `hisardb.point.host.voters` says for how many voters it has room, by default as many as the map gives it. Only a new voter is refused if there is none: one that the range went on without may not know that yet after a restart. A node with more voters than that logs a warning.

**Asking.** Every 500 ms a node asks for each of its voters that may have missed something: one that is prepared, is founded, starts, or knows no leader. `hisardb.v1.NewestGroup/Ask` goes to the first voters of the map and to those of every later group that the voter has heard of, and takes at most 1 s. The answer has the step to the newest group that the other node knows, the step to the group that its own voter serves in, and whether that voter knows that its group has ended. A step is committed before anybody tells of it, so an answer is never wrong and only possibly old. A voter that has `ENDED` asks every 10 s, and at once if it knows that the newest group names it again.

**Joining.** A voter that has begun in a later group offers the state of that group. If the group names the asking voter's node and ID, that one becomes `MOVING` and fetches a base from the group's other voters in turn, with the limits of a [rebuild](#rebuild-a-damaged-base-from-a-peer). It takes the newest group that is offered and may skip others. If only an earlier one is offered, or the newest one does not give its state at that moment, it joins the earlier one first, finds the end of it there and goes on: the only voter that has the state may be one that the newest group does not name ([why](../research/2026-12-26-successor-state-sources.md)). Its old instance runs until the base is here and whole. Then the directory appears, the record is raised and the group starts, exactly as for a voter that stays. The log is empty, the term is that of the base, and there is no vote: the voter has promised nothing in that group before. If no voter gives the state, nothing has changed, and the voter tries again.

- **A voter with another ID does not join.** A node that lost its disk and is prepared again waits until a step names its new ID.
- **A voter that is not named** by the newest group becomes `ENDED`, unless an earlier group that names it is offered by a voter that does not know the end of that group. It may be needed there for a majority. If a later step names it, it returns.
- **A voter that cannot start in its old group**, for example because its base is damaged, joins as soon as a later group is offered. A rebuild for the old group ends then. If the fetch fails, the rebuild goes on for 10 s, after each further failure twice as long, because a voter of the old group may be the last one that has the state. A pause between two starts ends when a later group is offered.
- **A voter that fails, or hears of the end from its own group,** while it fetches gives up the fetch and restarts.
- **Giving up a founding** and joining exclude each other.

**Limits.** The answers are authenticated only [with certificates](running-a-node.md#certificates-between-nodes). If all first voters of the map were replaced, a node that knows no later group learns of it only from the [other nodes that it was told of](#finding-a-range). A joining voter without a [copy in advance](#copying-the-state-in-advance) fetches the whole base. A group begins only when its three first voters run, so a first voter that has not begun when its group ends does not occur in normal operation; the test goes around that check.

| Case | Test |
| --- | --- |
| A prepared voter joins while writers run; then the range loses another node; a restart of all | `NewVoterIT` |
| It closes before it is named and at each step | `NewVoterIT` |
| A source fails in the middle of a file | `NewVoterIT` |
| A voter returns after two steps, named or not; a node with a lost disk gets a new voter | `NewVoterIT` |
| Another ID; a damaged base and nobody of the old group; a first voter that never began; a failure during the fetch | `NewVoterIT` |
| A damaged base and nobody of the new group; a second step before the new voter has the state, and then a failure | `NewVoterIT` |
| The end arrives during the fetch; a pause between two starts; a voter that returns; a full node; an address that cannot be used | `NewVoterIT` |
| Which offers a voter takes | `LaterGroupDirectoryTest` |
| A stop after each durable step, a source that fails or sends another state, a step that does not name the voter | `LaterGroupDirectoryTest` |
| The same with a power loss that drops every write that was not synced | `LaterGroupDiskFaultIT` (Linux) |

### Copying the state in advance

Until a new voter has the state, its range has only two voters. So the voter gets most of it before the step names it ([ADR 0014](../adr/0014-membership-change.md) decision 6, M2B-04a).

**Asking for it.** `RatisPointHost.copyInAdvance` is the request of an operator to a node whose voter is `PREPARED`, or `ENDED` and to be named again. It names the node of the voter that will go. The copy comes from another voter of the newest group that the node knows of: from the one that gave the copy before, if it stays, and otherwise from the next one that gives it. The request returns at once. `copyOf` says whether a copy is under way, what is here, and why the last try failed. A voter that has published no checkpoint yet refuses the request and takes one, so the first request for a small range may fail and is repeated. The range serves meanwhile, and nothing in its group changes.

**What it is.** The copy is a published base of the running group, whole and verified, in `copied-<number of the group>-<serial>-<node>` next to the directories of the groups. Nothing ever starts from it. A new one replaces it only when it is whole, and a restart of the node keeps it. It goes when the voter has begun in a later group.

**Only new files.** Whoever fetches lists the SHA-256 digests of the files that it has. The source sends the whole manifest and leaves those files out, and the node links them into the new image. This holds for bringing the copy up to date and for the fetch after the step. That one asks the source of the copy first: its next images share the tables that were not compacted since, and those of another voter share none. The image is then verified like any other, which reads all of it. A copy that is damaged is deleted, and the next try fetches every file. One with a file that cannot be read stops the process, like every I/O error of the own disk ([local storage I/O errors](#local-storage-io-errors)). The copy gets another name before that and is deleted, so the next start goes on without it. If it cannot be deleted, it only takes space: the node says so in its log and tries again at the next start.

**Who waits for whom.** A copy may take hours.

- At the source it has a turn of its own, next to the one for the voters of the group, so a voter that installs or rebuilds is not refused because of it.
- At the node it has a turn of its own too: one copy at a time, next to one rebuild.
- An image keeps the compaction of all voters of its node off while it arrives. A copy does so for one file at a time, and a compaction step that waited goes first: a voter whose step was refused asks again after a second, and the copy waits up to two seconds for it.
- If the voter is named while a copy is under way, or its old instance starts again, the copy is given up and the voter goes on. While the image is verified, that is noticed between two files. The deadline of a transfer ends with its last byte: an image that is here is verified and used, however late it is.

**Limits.** A copy may take a day from one voter (`hisardb.point.copy.deadline-ms`, at most 30 days), counted from its turn. One that needs longer never ends. The source believes the requester: any node that knows the group's identity can take a copy, as long as peers do not use mutual TLS (M3-04). A copy that breaks off starts again with the files of the copy before, not with those that had arrived. The source keeps the image that it sends for as long as that takes, and with it the space of tables that were compacted since. Verifying reads the whole image; with 2 GiB on Linux the copy in advance took 11.5 to 20.7 s ([measurement](../research/2026-12-26-replacement-pause.md)).

| Case | Test |
| --- | --- |
| The voter joins from its recovery while it copies; a file of the copy that cannot be read; a copy that takes longer than a rebuild may | `CopyFaultIT` |
| A second copy and the join take only new files; a restart between them; the voter that goes is not asked | `CopyInAdvanceIT` |
| The source fails; both fail; the copy from before stays | `CopyInAdvanceIT` |
| Next to a copy that hangs: a voter of the group fetches, and the prepared voter joins; strangers are refused | `CopyInAdvanceIT` |
| A voter that ended copies the state of a later group and returns | `CopyInAdvanceIT` |
| A stop after the copy or in the middle of one; a damaged copy, and one that cannot be deleted | `LaterGroupDirectoryTest` |
| Files that are linked, sent anyway, left out, damaged or lost; no room | `CheckpointFetcherTest` |
| A compaction step between two files | `ProcessLimitsTest`, `PointImageRecaptureIT` |

### Replacing a voter

`RatisPointHost.replace` is the operator's command, given to the node that gets the new voter ([ADR 0014](../adr/0014-membership-change.md) decision 7, M2B-04b). It names the range, the Raft group that the range has now, the node whose voter goes, and how long to try. The new voter may be on the same node, after its disk was lost, or on another one. The command returns once the new voter serves. So far this is a method of the host; an operator tool comes with M3.

**What it does.** It asks the other nodes for the newest group of the range, [prepares](#joining-a-later-group) the voter, lets it [copy the state](#copying-the-state-in-advance), and asks the leader to end the group. A copy that took more than a minute is brought up to date at once, at most three times. One that is older than a minute when the leader is asked, for example because a voter that stays had to be waited for, is brought up to date before each try, and with that the room on this node is checked again. That is one more round. A large state takes long to read even if nothing changed, so a copy that took longer than half a minute is kept for twice as long as it took. Then it waits until the voter serves.

**What the leader checks.** `hisardb.v1.Replacement/EndGroup` goes to the voters of the group, and only the leader acts. After the end there is no way back, so it proposes the step only if:

- the group is the one that the command names, and the new voter has a copy of its state;
- the step is one that the [group accepts](#the-end-of-a-group);
- this build can use the addresses of all three voters. Those of the voters that stay are the ones of the group, never what somebody says;
- at each address the expected voter answers with its ID (`Replacement/Identify`);
- the [images](#the-images-of-the-voters-that-stay) of both voters that stay are whole;
- both voters that stay answer, serve, have applied what is committed and have [room](#a-full-disk) to go on.

**Repeating it.** The same command goes on after any failure, also after a stop of the node. If the replacement has happened, it says so and changes nothing. That is also how it learns of a step whose answer was lost. Happened means that the group which follows the named one has a voter on this node and none on the replaced one, or that both are this node. The step does not say which voter came for which, so a command with another node than the one that was replaced can get that answer too, and so can one for a voter of this node that was there before. `Refused` says that the range has changed in another way or that the replacement is not possible, and that this try changed nothing. For the first of these, a step has to say so or two voters of the newest group that was found have to answer. One alone may be behind; two are only for a moment, and then the command can be repeated; `Unfinished` says that the time ended and what was missing. A command that names an earlier group is refused, so two operators cannot replace two voters by accident: the first step wins, and the other one gets the group that the range has now. One command after another runs on a node.

**Limits.** Without [certificates](running-a-node.md#certificates-between-nodes) the leader believes the requester. The checks and the step are not one action: a voter that fails between them is not noticed, and then the range waits for it or for another replacement. No command forces a range that lost two disks (decision of the maintainer, December 25, 2026).

#### The images of the voters that stay

A checkpoint takes the tables that it keeps from the image before without reading them, and a voter that stays starts the next group from such an image. If both had a damaged table then, no automatic way back might be left. So the damage has to be found while the old group goes on ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md#amendment-read-the-images-of-the-voters-that-stay-before-a-group-ends-m2b-07-december-30-2026), M2B-07).

The leader asks both voters (`Replacement/CheckImage`), before the new voter copies the state and again before the group ends. If one does not answer, the state is copied only from the other, and the group does not end yet. Each one knows since when all files of its published image were read whole. If that is more than 10 minutes, or twice as long as its last read took, it reads the image next to its clients, and the command waits. Then:

| The images | What happens |
| --- | --- |
| Both whole | The group ends |
| One damaged | The other one reads its image again if its last read began more than a minute ago. Then the damaged voter restarts and takes a whole one [from a peer](#rebuild-a-damaged-base-from-a-peer), and the command goes on. If it leads, another voter takes the leadership first, which may be the replaced one |
| Both damaged, and the replaced voter has a whole one | They are repaired one after the other |
| None known to be whole, also because the replaced voter does not answer | `Refused`, and nothing changes. The message names the nodes and the files |
| A damaged voter that a restart could not repair: its disk reports an I/O error, rebuilds are off or at their limit, or there is no room for another image | It keeps serving. Once its node can be stopped, the command ends with `Refused`, which says so and names the reason: the operator is next. Until then it goes on, up to its limit. The settings of a rebuild count from the next start on, so they need that stop too. If only the room on its disk is missing, the command goes on up to its limit, because that may pass |

A damaged voter restarts only once the leader has applied an entry of its own term, and only if it has applied nothing that the leader does not know to be committed. Otherwise the peer that is left might not know that the last entries are committed. It could then give no image that holds them, and the range would stay down. For the same reason the voter with the whole image must have applied all that is committed, also while the replaced voter leads: that one may be lost at any time.

If clients write all the time, the leader holds their writes for a short time to find that out: normally some milliseconds, at most 4 s, and at most once every 10 s.

Replace one voter of a range at a time. A command looks only at the two voters that stay from its own point of view, so two commands that replace different voters could name two nodes to stop.

A file that was found damaged stays known in later images that share it. It is forgotten when a compaction replaces it, or when the voter starts again, which reads the image.

**An I/O error of this read** counts as damage and does not stop the process, unlike every other one ([ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md)). The voter goes on, and the command names the file and the error. The voter gives no image to another one and hands the leadership over. It does not restart by itself, because a start that meets the error again is refused. To repair it:

1. Repeat the command until it says that the node can be stopped now, and stop it right after that. If you stop the node earlier and the replaced voter is gone, the range may not come back: the other voter may not know yet that the last entries are committed. The same holds if time has passed since the message, because the voter may have led again. If both voters that stay have an I/O error, the command names only one of them. Repair one after the other, and keep the replaced voter running meanwhile, because only that one has a whole image then.
2. Repair the disk, **keep the files of the node** or copy them to the new disk, and start it again. If the bad place reads as something else then, the voter takes an image from the other one. With an empty disk the voter is lost: if the replaced one is gone too, the range has no majority any more and nothing brings it back. Do not restart the node of the other voter meanwhile.
3. Repeat the command.

If the replaced voter is gone, the range does not serve while the node is stopped.

If the command keeps saying that the node must not be stopped yet, look at the reason that it gives:

- The leader does not know yet that all is committed which the voter has applied, or the voter with the whole image is behind. That passes, and the command only has to be repeated.
- No other voter can take the leadership, for example because the bad disk is also too slow for an election. Then stop the writes of the clients, wait until the other voter has applied everything, and stop the node. The leader tries less and less often by itself, up to every 5 minutes, because each try holds the writes for some seconds.

If the message names "Too many open files", the disk is not the cause; raise the limit of the process and start it again. Until then the voter counts as unreadable all the same.

Until then the first other operation that meets the error stops the process: a Get, a scan, a compaction, or the next checkpoint if the error is in the part of a table that it opens.

**While no voter has a whole image** the range still serves, but not for long. The first read, write or compaction that meets a damaged block stops that voter. It finds no peer that can give it a whole image, so it does not come back by itself. If the replaced voter is gone, the whole range stops then. The files of the live store stay on the disk, and the damaged image too unless a rebuild needs its space. HisarDB has no tool yet that takes the data out of them (M3-02).

| Key | Default | Meaning |
| --- | --- | --- |
| `hisardb.point.image-read.max-age-ms` | 600000 | How long ago the read of an image may have begun when a group ends |

**Limits.** If the replaced voter is gone, the range does not serve while a damaged voter takes its image from the other one. Damage after the read is found only in the next group, by the [read after the start](#going-on-in-the-next-group). A read may be answered from the page cache of the kernel and then says nothing about the disk. If the last read is recent, the voters do not read again, and a copy may be the first to meet an I/O error. It then stops the voter that gives it.

| Case | Test |
| --- | --- |
| One damaged image: of a follower or the leader, with the replaced voter there or gone | `ReplaceDamagedImageIT` |
| Both damaged, repaired from the replaced voter | `ReplaceDamagedImageIT` |
| None whole: refused; then a read stops the range, and neither voter comes back | `ReplaceDamagedImageIT` |
| The leader is damaged and the replaced voter gone, while clients write to slow disks | `ReplaceDamagedImageIT` |
| Rebuilds are off | `ReplaceDamagedImageIT` |
| An I/O error in the image of a follower or the leader, also next to a damaged one; after a repair, also one that lost data, the command succeeds | `ReplaceDamagedImageIT`, with a real `EIO` `ReplaceUnreadableImageDiskFaultIT` |
| Damage after the read | `ReplaceVoterIT` |
| Which reads count, and damage in later images | `ImageReadTest` |

#### A full disk

A replacement may be the way out for a full disk, so the step is not held to the limits of ordinary commands (M2B-04c). A leader below its [space reserve](#storage-space-levels) and one at the bound of its replay debt still propose it. A voter that stays has to start again in the next group, and one without room would not. So its node needs [what a start of this voter needs](#storage-space-levels), and a quarter of the headroom. That is less than the reserve, so a node at Critical may have it. Each command looks at one range: commands for several ranges at the same time may count the same free space of a node that they share. If it has less, the command names it and waits: then that voter has to go first, or its disk gets room. With two such voters none of them can be replaced before the other one has room.

| Case | Test |
| --- | --- |
| A voter moves to another node; the command again; a named voter that does not serve yet | `ReplaceVoterIT` |
| Only a node that is behind answers | `ReplaceVoterIT` |
| A stop of the node at each durable step, then the same command | `ReplaceVoterIT` |
| Two operators; one voter after the other on a node; no place; no room | `ReplaceVoterIT` |
| What the leader refuses, one rule at a time | `ReplaceVoterIT` |
| A lost disk on the same node; the leader changes; the voter of the leader goes | `ReplaceVoterIT` |
| The leader's disk is full, or its replay debt is at the bound; a follower's disk is full; two disks are full | `ReplaceFullDiskIT` |

### Deleting a voter

`RatisPointHost.delete` removes a voter with all that it has ([ADR 0014](../adr/0014-membership-change.md) decision 8, M2B-04d): one that `ENDED`, or one that was `PREPARED` and is not wanted. Nothing else deletes them. It refuses a voter in any other state, and it refuses unless:

- two of the voters of the newest group answer. One alone may not know the newest step. A new voter that waits to be named on the node of a lost one does not count;
- the newest group does not name the voter;
- for a voter that was in a group, another one says that a later group has committed an entry of its own. Until then this voter may have the only copy of the state at the end. They say so after they have [read their base](#going-on-in-the-next-group), so right after a replacement with a large state the request may be refused for some seconds more. After a restart the others say so again once they have applied such an entry.

A marker, `voter-deleted`, is written before anything goes and is removed last. While it is there, nothing starts from the rest: opening, preparing and founding refuse, and the same request goes on. Afterwards the node may prepare another voter of the range, which gets another ID.

Before the marker, the node writes down the step to the newest group that it knows of, in `ranges-left/<range ID>` next to the directories of its voters. That file stays. It says that the range exists after nothing else on the node does, so a founding is refused there even if no other node answers. With it the node also [tells the others](#finding-a-range) where the range is. If it cannot be read, or if the node cannot even see whether there is one, it logs an error at its start, still refuses the founding, and opens its voters: none of them needs the file. The file keeps the step of that day, also when the node hears of a later one.

**Limits.** A voter that cannot be opened, for example because its record is damaged, is not deleted this way; its directory is removed by hand. Nothing then says on this node that the range exists. A replacement that ended with `Unfinished`, or with `Refused` after a try whose answer was lost, may have left a step that commits later. If its new voter is deleted before that, the range goes on with the two others and needs another replacement. So the command is repeated until it says what happened, and only then is the voter deleted. A replacement and a deletion on one node exclude each other while they run.

| Case | Test |
| --- | --- |
| A voter that serves; a prepared one with a copy; one answer only; a voter that was just named | `DeleteVoterIT` |
| A replaced voter before and after the next group has committed; one that was opened again | `DeleteVoterIT` |
| A stop after the marker, and what it may leave | `DeleteVoterIT`, `LaterGroupDirectoryTest` |
| All first voters replaced and deleted: each of their nodes alone refuses a founding, also with a damaged file, and a node with an empty disk replaces its voter | `DeleteVoterIT` |

### Finding a range

The keyspace map keeps the first voters of each range for ever. After a replacement they are only where one begins to look ([ADR 0014](../adr/0014-membership-change.md) decision 9, M2B-05).

**Telling each other.** Every 10 s (`hisardb.point.places.interval-ms`), and at once when one of its voters hears of a step, a node sends the step to the newest group of each range that it knows to all nodes that it can reach (`hisardb.v1.RangePlaces/Exchange`). The answer has what the other one knows better. The higher number wins. A node can reach the first voters of its own voters' ranges, the voters that a step names, and the nodes that `RatisPointHost.introduce` or `startSnapshots` told it of. After a restart the voters of a range know its newest group and say so again. Only a node that [deleted its voter](#deleting-a-voter) has written it down.

**A node that was away** is reached by the first question that is sent after it is back and after the ones before have failed, at the latest after a second (`PeerChannels`, M1-61). A question that does not reach its node takes the channel out of use, and the next one opens another. gRPC alone would try a node that refused connections again only after a growing time, up to two minutes, and would keep a connection to one that went silent. A voter that waits asks every 500 ms, so it hears within about two seconds. The exchange here comes every 10 s.

**It is only a hint.** A step is committed before anybody tells of it, so what is said is never wrong and only possibly old. Whoever follows an old one reaches a node that refuses, or a group that has ended and answers nothing, and tries again.

**Who uses it.**

- **The client endpoint** of a node serves each range that has a voter there, also on a node outside the map. Other nodes refuse with `GROUP_NOT_ON_NODE`, name the preferred leader of the newest group, and list its nodes. So a client that has only the map gets there from any node.
- **Scans over several groups** look for the leader among the voters of the newest group. A round that meets the end of a group fails and is tried again in the next one, and an open scan of that group starts again.
- **A founding** first asks all nodes that this one can reach, and refuses if one of them knows a later group of the range. A node that does not answer does not stop it.
- **[Joining](#joining-a-later-group) and [replacing](#replacing-a-voter)** also start from what the node was told, so they find a range that has none of its first voters left.

**Limits.** The hint names a node by its ID, not the address of its client endpoint. The nodes are authenticated only [with certificates](running-a-node.md#certificates-between-nodes). A node that was told of nobody and has no voter knows only the map. A range whose first voters all moved away is founded again if their three nodes lost their disks, or their directories were removed by hand, and no node that knows better answers. A node that comes back under its ID at another address is reached by scans over several groups only when every range that names it does so with the new address, which takes a [replacement](#replacing-a-voter) in each: steps of different ranges have no order between them.

| Case | Test |
| --- | --- |
| A client that begins at any node; scans of all groups from each node; the new voter leads or not | `RangePlacesIT` |
| A group ends twice while scans run from every node | `RangePlacesIT` |
| A founding on a node whose voter was replaced and deleted, and on one that nobody of the range knows | `RangePlacesIT`, `RangePlacesTest` |
| Old and new steps, a node that starts again, another cluster | `RangePlacesTest` |
| A node that refused connections or went silent is asked and told again | `NewestGroupTest`, `RangePlacesTest`, `PeerChannelsTest` |

### Requests, leaders and shared limits

**Client endpoint.** `RatisPointHost.serveLoopback` opens one endpoint for all groups of the node. It does not forward: a request for a group that is led elsewhere gets `UNAVAILABLE` with a hint, and the [other answers](../specifications/point-api.md#deadlines-results-and-sdk-retries) are typed. A `Scan` must stay inside one range; [`OpenScan`](#scans-over-several-groups) reaches over several and is switched off by default. Each group has its own page slots: 64 divided by the voters of the node, at least 2 and at most 16.

**Preferred leaders.** After 60 s a healthy leader hands over to the voter that the map prefers, if that voter serves, has applied everything committed, has a low debt and enough space, and syncs in at most 30 ms or twice the leader's time. It and enough voters for a majority must also sync in less than the shortest election timeout, 500 ms, so that the first election succeeds. Meanwhile the group refuses every request, Gets included, with `LEADERSHIP_MOVING`: for at most about 8 s and usually much less. Its open scans have to start again. The wait doubles with each attempt up to an hour and starts small again after two quiet hours. A handover at the debt bound goes first. Before it does, it waits for the [scans that run](#time-and-limits-of-a-scan-view).

**Shared limits of a process:**

| Property | Default | Meaning |
| --- | --- | --- |
| `hisardb.point.process.block-cache-bytes` | 512 MiB | One block cache for all stores |
| `hisardb.point.process.memtable-bytes` | 512 MiB | Divided evenly; at least 4 MiB for each voter |
| `hisardb.point.process.log-cache-bytes` | 256 MiB | Closed Raft log segments in memory, by their size on disk, divided evenly. A segment takes a quarter of the share, from 4 to 32 MiB, and the open one comes on top |
| `hisardb.point.process.unapplied-entries` | 1,000,000 | Entries that the voters know to be committed and have not applied. Above it, a follower that holds more than 4,096 of them takes no more until it has applied enough. If the group needs it meanwhile, because another voter is away, writes wait until it has caught up ([M1-66](../adr/0005-ratis-append-acknowledgement-patch.md)) |
| `hisardb.point.process.log-entries` | 1,000,000 | Entries that the voters' checkpoints could remove from their Raft logs. Above it, the voters that hold many entries for a long time take a checkpoint ([M1-52](../research/2026-12-25-log-memory-bound.md)). A voter without a host has no such limit |
| `hisardb.point.process.checkpoints` | 2 | Checkpoints that are hashed and published at once |
| `hisardb.point.preferred-leader.after-ms` | 60000 | How long another voter leads before it looks; 0 turns it off |

One compaction step, one image fetch for an install, one for a rebuild at the start, and one handover to a preferred leader run at a time. Images that arrive claim the space that they will use, and no compaction step runs beside them, so that no two voters count on the same free bytes. An image waits for a step that already runs. While an image arrives, no voter of the node compacts: for an install that is at most its fetch deadline, for a rebuild at the start at most the time it is given, by default half an hour. A voter that waits for the fetch of another one ends its attempt when the term moves, because a new leader may need it for a majority. A checkpoint that waits more than 30 s for those of other voters is logged. The turns go in order, so with many busy voters a group waits for all that asked before it and may hand over its leadership at its debt bound meanwhile. How long is not measured. A voter that starts counts what the others may still take, a replay and an arriving image included. A voter whose compaction step found another one or an arriving image asks again after a second. The [space reserve](#storage-space-levels) follows the logs of all voters, and one headroom serves all of them (M2-08).

**Tests.**

| Case | Test |
| --- | --- |
| The division of the keys, the canonical digest, and files that are refused | `KeyspaceMapTest`, `KeyspaceMapFileTest` |
| Commands and images of another map or group; formats without a map stay byte for byte | `OwnershipTest`, `PointPlacementIT` |
| A voter with another map or without one, as leader and as follower, at the first start, live and at a restart; an install and a rebuild from an image of a range | `PointPlacementIT` |
| Every key through every node; stale routes; a retry that follows the leader; scan tokens | `PointRoutingIT` |
| 48 voters; memory of their stores under writes; the order of the turns; claims of free space | `ProcessLimitsTest` |
| Two checkpoints at a time on a running host, while others wait and a waiting and a publishing voter restart | `PointSharedLimitsIT` |
| The limit of log entries: who takes a checkpoint, and that the total comes back under it | `LogEntriesTest`, `PointHostLogEntriesIT` |
| An install that waits for the fetch of another voter ends with the term | `FollowerInstallTest` |
| Leaders spread, come back after a restart, and stay away from a node that is slow or low on space | `PointPreferredLeaderIT` |
| A group whose apply, lock or log stands still, on the shared endpoint | `PointStalledApplyIT` |
| Three processes, four groups, clients through every node, seven kinds of faults at random; histories checked for linearizability; no write in a group without a quorum while the others go on | `PlacementHistoryStormIT` |

**What a fault costs.** A follower that restarts has to receive and replay its log first. If a second node dies before that, the group waits for the first one, as with a single group. In the history test on macOS that took up to about 10 s.

**Not covered:** voters on separate machines, a real disk for each node, 48 voters with full stores, and a power loss of a single node with several groups in one process. A map cannot be changed.

## Holding the answers of a group

A snapshot over several groups needs one moment at which all of them are pinned ([ADR 0013](../adr/0013-cross-group-snapshot.md)). Until then, no pinned group may let a client know what it applied after its pin. M2-02a builds this for one group. The [coordinator](#one-coordinator-for-snapshots-over-several-groups) calls it. Clients reach it through [`OpenScan`](#scans-over-several-groups).

- **A round** calls `RatisPointNode.pinRound` with an ID for the attempt and its place in the order of all rounds (`RoundOrder`). The leader reserves a pin in the `ScanRegistry` and commits a `ScanMarker`. The apply step of the marker pins the snapshot and begins the hold (`AnswerHold`).
- **What waits.** Every answer that the state machine decides leaves through `RatisPointNode.propose`: Put, Delete, Get, the result of a repeated mutation, a rejection and the start of a scan. The answer to an entry with a higher index than the marker waits while the hold runs. Pages of views that were handed out before, the markers of rounds and errors that say at most that the outcome is unknown do not wait.
- **The end.** `releaseRound` ends the hold at once and then commits a second marker, which must commit in the term of the pin. It fails if the hold has ended before, and then the pin is gone. A repeated release shares the marker and the result of the first. A hold also ends after 250 ms, when the answers that a process keeps back exceed 64 MiB together with their requests, and with whatever takes its pin away: a lost leadership, a cancellation, the lease, a close. Held answers leave on a virtual thread, one for each hold.
- **No pin** is given while the group holds or pauses, to a request older than 150 ms, to an attempt that is over, also if its cancellation came first, or while the group keeps its place for a lower round. After a hold of *t* the group pauses for 3 *t*, at most 750 ms. `askRound` asks without a commit and keeps a place for one second, `giveBackRound` gives it back.
- **Page slots.** A held start of a scan gives its slot back. When a hold ends, the starts take at most a quarter of the slots again, so that pages of other scans still find one. The 64 pins of a group also bound its held starts.

**Tests.**

| Case | Test |
| --- | --- |
| The rules of the hold, with a controlled clock: which answers wait, the limit against the release, the pause, places, the byte limit | `AnswerHoldTest` |
| Every order of the steps of the [model](../../scripts/research/cross_group_hold_model.py) on small cases with the real `ScanRegistry` and `AnswerHold` of each group: 1.28 million states without a contradiction, and a contradiction for each of the five rules that is taken out | `AnswerHoldModelTest` |
| The hold ends with every loss of its pin | `ScanRegistryTest` |
| Slots of held starts | `PageSlotsTest` |
| Three voters: each kind of answer waits, pages go on with a single slot, the limit, the pause, a marker that is late or canceled, a leader that loses its role before and after the release | `PointAnswerHoldIT` |

Six deliberate breakages each failed `PointAnswerHoldIT`: pages that wait, a start that keeps its slot, no second marker, a hold that outlives its pin, a late marker that holds, and rejections that do not wait.

An independent review found no way to a wrong snapshot. It found that a cancellation which overtakes its request still led to a hold, that the byte limit did not count held Puts, and that the model test left out two cases with two rounds. Its second pass found that a repeated release could take the view of a round that had succeeded. All are corrected.

Histories of clients under faults are [below](#histories-of-snapshots-under-faults). What a hold costs the writers is in the [acceptance measurement](../research/2026-12-25-snapshot-acceptance.md).

## One coordinator for snapshots over several groups

M2-02b takes the holds of several groups together into one snapshot ([ADR 0013](../adr/0013-cross-group-snapshot.md) decisions 3 to 5). **It is off:** `hisardb.point.snapshots.enabled` is `false` by default, and only then do the peer endpoints offer the two new methods. `RatisPointHost.startSnapshots` starts a node's part, and [OpenScan](#scans-over-several-groups) is the call for clients.

- **The search** (`SnapshotRouter`). The node at which a scan starts hands it to the node that leads the first group of the map (`SnapshotRounds/Acquire`). It asks the leader of the next group if there is no receipt within 200 ms or no sign of life for 300 ms, or if the coordinator says that it cannot reach a group. A coordinator that was silent is asked last for 5 s. After 5 s the scan fails with `SnapshotUnavailable`, which names the group that failed last.
- **The coordinator** (`SnapshotCoordinator`) is a state machine on one thread. It takes waiting scans that need common groups in one round, and a group is in one round at a time. A group is released once every scan that reads it has all its pins or can no longer get them. A scan that failed keeps its number, and its next round asks the groups first, without a hold.
- **The leader's side** (`RoundSession`). Coordinator and leader have one ordered stream for each group (`SnapshotRounds/Rounds`). When it ends, the leader cancels what the coordinator began there and gives its places back. The stream passes the gate of the group's voter like every other peer call, and a node that does not lead the group ends it and names the leader it knows.
- **A group that is late** for a pin (150 ms) or a confirmation (250 ms) takes part again after three probes in a row that committed within 120 ms. Its scans wait, scans of other groups go on. A question that has no answer within 150 ms means that the group cannot be reached. A probe that was received and has no result is followed by another one after 1 s, because a leader can vanish without the end of its connection.
- **A group without room** for another view (64 views, [Scan views](#scan-views)) says so to a pin and to a question. It stays out of the rounds for 250 ms, and then a waiting scan asks it first, so that the other groups do not hold for nothing.

The result names, for each group, the node that holds the view and a token that reads it. Scans of one round share the snapshot of a group, but each has a view of its own ([Scans over several groups](#scans-over-several-groups)).

**Tests.** `SnapshotCoordinatorTest` runs the real router, coordinator, sessions and holds in virtual time. Its simulation checks each snapshot for a moment, after the start of the scan, at which all of its groups held, and for the proof of each part. The times of commits and messages in it are assumptions, so its latencies are no performance results. Twenty-eight deliberate breakages of the coordinator and the router each failed it.

An independent review found no way to a wrong snapshot. It found that a leader which vanished during a probe kept its group out for good, that a full group made the others hold for nothing, and that a number without a successor stopped a coordinator. The simulation could show none of them and now has a case for each. The acceptance measurement (M2-02e) found that a round could stop halfway: gRPC ends the calls of a connection that is given up, and sending on such a call throws. The groups of that round then took part in no other. A later pass found that a round whose oldest scan had expired gave its places back only after the next round had asked. The groups told the next round to wait for the old place, and under load no round pinned for almost 5 s. The places are now given back first.

| Case | Test |
| --- | --- |
| A result that is lost, that arrives after its call has ended, or that is not confirmed; a connection that is given up in the middle of a round, or while a result waits; the end of a view after a broken connection and after a change of the leader | `SnapshotPeersTest`, `SnapshotCoordinatorTest` |
| Random faults of connections and leaders for 15 s with a printed seed: no view without a reader is left, no round stays open, and at most 2% of the views that a scan has are ended by others | `SnapshotPeersStormTest` |
| Scans at one and at three nodes; two and three coordinators that do not know of each other; two of them in 2,000 orders of their steps, also with a slow group; the same scan at two coordinators | `SnapshotCoordinatorTest` |
| A coordinator that dies, starts again or cannot reach one group; a node that does not reach the coordinator; a group that stands still or has no room; leaders that change, or vanish without the end of a connection; messages that come after the end of a hold | `SnapshotCoordinatorTest` |
| A stream that ends before the pin, after it, during the release and after it | `RoundSessionTest` |
| Six groups on three nodes under a chain of writes: scans from every node, a node that stops, a connection that hangs, leaders that change, a group without a majority | `SnapshotRoundsIT` |

## Scans over several groups

`OpenScan` (M2-02c1, [ADR 0013](../adr/0013-cross-group-snapshot.md) decision 6) takes one snapshot of an interval, whichever groups it touches. **It is off** together with `hisardb.point.snapshots.enabled` and answers `UNIMPLEMENTED` with the reason `SNAPSHOTS_DISABLED` then.

**With [collections](collections.md#scans)** (M3-15), the interval is one of keys of the collection: all of a hashed collection, or any interval of an ordered one. Every group that can have some of them gives a part. A group that has not learned the collection holds no key of it, so its part is empty, and the scan does not teach it the definition. A group that knows another collection under the number, or this one under another number, gives no view, and its node writes a warning at most once a minute. The rest of this section holds for both.

- **The call.** Any node takes it. It has the bounds and the page size of a `Scan` start and answers with parts in key order, without gaps. A part has the group, its interval, the node that holds its view and a token. An empty interval, whose bounds are equal, has no parts.
- **Reading.** The client sends `Scan` with the token as the continuation to the node of the part, for one part after the other or for several at once. Every page confirms the term, as for a scan of one group. The first page can be asked for again with the same token. `CloseScan` with any token of a part ends its view.
- **Tokens.** The layout is the one of [ADR 0004](../adr/0004-single-group-scan.md). An empty last key stands before the first row; earlier builds refuse it as malformed.
- **Own views.** The coordinator names a view for each scan in the release. The leader makes them from the snapshot of the round when the second marker has confirmed the term, and answers with their tokens. The snapshot stays until its last view ends. The limit of 64 counts snapshots, and a group has at most 4,096 views. If a round has more scans than views fit in, the oldest scans get theirs and the others wait for the next round. A scan that waits for one full group keeps newer scans from its other groups that are full as well. Above the limit of views, those whose last page was read end first. At the limit of 64 such a view makes room only if nobody else reads its snapshot.
- **Nobody's views.** The coordinator ends the views of a scan that got no result or was canceled after it. It also ends them if the node that asked does not confirm the result: after a result the call of `Acquire` stays open until that node closes its side. A confirmation that is lost with its connection looks the same, so a client can get `SCAN_RESTART_REQUIRED` for a snapshot it has just received. If the call ends more than 30 s after the result, the coordinator ends nothing: an unread view has ended with its lease by then. The end of a view goes to the node that has it, also when another one leads the group by then. It has no answer, so what the ordered stream sent in the last 5 s before its end is sent once more over a new connection. That second message, and one to a node that no longer leads, is not repeated; if it is lost, the lease ends the view. A node that gets a result for a search that is over, or for a client that has left, gives the views back. What is lost on the way ends with its lease, such as the answer to a client that leaves after the answer left the node.
- **Renewal** (M2-02c2). `RenewScan` takes 1 to 1,024 tokens, any one of a part, at the node that issued them. It commits nothing and answers for each part with the time that is left, or with the reason why the view has ended. The [time of a view](#time-and-limits-of-a-scan-view) follows its signs.

| Error | Meaning | What a client does |
| --- | --- | --- |
| `UNAVAILABLE`, `SCAN_SNAPSHOT_UNAVAILABLE` | No common snapshot in time (5 s, or the deadline of the call). `hisardb-failed-group` names the group that failed last. | Ask again after a pause, at any node |
| `FAILED_PRECONDITION`, `KEYSPACE_MAP_MISMATCH` | The request names another map | Load the map again |
| `SCAN_RESTART_REQUIRED` from `Scan` | The view of this part has ended. `hisardb-scan-ended` names the limit, if one ended it | Start the whole scan again with `OpenScan`. A new view of one part alone would show another moment |

**Tests.** `OpenScanIT` reads four groups on three nodes from every node while keys change after the snapshot, and checks the bounds of the parts, clients that leave, a group without a majority and a part whose leader changes. `ScanRegistryTest` checks the shared snapshot and its budget. `SnapshotCoordinatorTest` checks that a scan gets the view of its own query and that no view ends that its scan has. That check found an error in the first version: the search canceled its call when the result arrived, which could end the views just delivered.

## Time and limits of a scan view

M2-02c2 builds the rules of [ADR 0013](../adr/0013-cross-group-snapshot.md#how-long-a-client-may-read-m2-06) for every scan view, also that of a scan of one group. A view that is older than 30 s is an *extended* view.

| Limit | Reason in `hisardb-scan-ended` | Setting |
| --- | --- | --- |
| 30 s after the last sign of the client. A page and a `RenewScan` are signs, also a page that is repeated or refused for want of room | `NO_SIGN` | `hisardb.point.scan.lease-ms`, for tests |
| 10 minutes after the reservation, whatever the client does | `MAX_AGE` | `hisardb.point.scan.max-age-ms`, from the lease to one day |
| The bytes written since the pin of the oldest extended view of each group, added over the groups of the process: 4% of the volume. The oldest extended views end until the rest fits. Views of a group without a Put or Delete since the pin stay, because their end would free nothing. Pages of a scan do not count as writes | `WRITTEN_BYTES` | `hisardb.point.scan.written-bytes`, 0 for the default |
| Low space ends the extended views, and Critical all views | `LOW_SPACE` | [Space levels](../adr/0006-storage-failure-restart-and-disk-full.md) |
| All 64 snapshots of the group are in use and a new scan starts, or all of its 4,096 views and a new scan over several groups starts: the youngest extended snapshot ends, but none of the 32 oldest of the group. For the limit of views as many end as are needed, and none if that would not be enough | `SNAPSHOT_LIMIT` | None |

- A view whose last page was read stays 10 s more and is not renewed. A new scan that finds every snapshot in use ends the oldest such view first.
- Views of one round have one snapshot and end together at the limit of bytes.
- The limits are checked about once a second and at every access. A group remembers the reason of its last 1,024 ends, and loses them at a restart. Then the trailer is missing.
- A change of the leader ends the views at once, as before, without a reason in the trailer.
- **When all 64 snapshots are in use** (M2-02c4), a scan is refused with `SCAN_CAPACITY_EXHAUSTED` as long as every snapshot is younger than 30 s or among the 32 oldest. The 32 others are free again after 30 s at the latest, so new scans get places also while clients renew for ever. If the 32 oldest snapshots hold all 4,096 views, new scans over several groups wait until one of them ends.
- **More long scans than places still finish.** The youngest gives way, not the oldest, and the 32 oldest stay. A snapshot moves only toward the older ones, so one that is among them stays until its scan ends or meets another limit. If the oldest gave way, long scans would end each other shortly before their end, start again, and none would finish. The rule promises that some scans always finish, not that each one does: a scan that is ended and starts again is among the youngest.
- **Scans over several groups:** each group decides for itself, but no group of a scan is released before all of its pins are known. If the snapshot of another scan is older in a shared group, all pins of that scan were therefore known earlier. So the first 32 scans, by the time at which their last pin was known, are among the 32 oldest in each of their groups. A scan of one group that is captured while a round holds the group can be one place further back.
- **Test:** in a simulated time of 80 minutes, 200 clients read for 4 to 8 minutes each from one to three groups and start again at once after a loss. About 16 scans a minute finished. With the oldest giving way, and also without the 32 that stay, not a single one did. **Scans over several groups finish much less often there:** of about 1,260 in a run, 5 to 8 read three groups and about 65 two, because such a scan must be among the 32 oldest in each of its groups. In the test each scan has a snapshot of its own; scans that start in the same round share one.

**The return to the preferred leader** (M2-02c3) ends the views of the group, so it waits for scans, but only for a fixed time. The leader notes when the preferred voter could take over for the first time in its term.

- It waits for the views that were reserved up to this moment. Later ones do not count and end with the return. So scans that follow each other, or a client that renews for ever, do not put it off.
- It waits at most the greatest age of a view, 10 minutes. Neither a preferred voter that does not qualify for a while nor a hold at the debt bound moves this end. When the wait is over, the voters are asked at once.
- There is one such wait in a term, also when the return fails and is tried again. A handover at the debt bound never waits.
- After an election that the same node wins, for example because a failed return raised the term, scans count again, but the end stays the first one. The node starts anew only after it did not lead for a minute.

`PointPreferredLeaderIT` opens a scan every 200 ms on a leader whose preferred node came back, renews all of them and closes none. With a greatest age of 6 s the preferred node led again after 5.8 s; when the only scan was closed after 2 s, after 2.3 s. `LeaderHandoverTest` checks each rule, and each one taken out fails it.

`PinnedSpaceTest` rewrites a store of 8 MB again and again while a scan renews. The table files peaked at 21 MB without a scan, 23 MB with a limit of 4 MB and 38 MB without a limit (macOS, December 24, 2026).

| Case | Test |
| --- | --- |
| Signs, the greatest age, the last page, both levels of space, the order in which views end and the sum over the groups | `ScanRegistryTest`, `StorageSpaceTest` |
| Four parts read one after the other for longer than two leases; a client that is silent, that never stops, or that meets the limit of bytes; repeated pages; malformed renewals | `OpenScanIT` |
| The client code of the guide with a lost part and a slow reader | `ScanUsageExampleIT` |

## Histories of snapshots under faults

M2-02d checks what clients saw against the promise of [ADR 0013](../adr/0013-cross-group-snapshot.md): every snapshot shows all of its groups at one moment between the request and the answer.

**The checker** (`SnapshotHistory`). Each key has one writer, which numbers its writes and starts each one after the answer to the one before. So the order of the writes of a key is known. A read comes after the writes that it saw, before the next ones, and after everything that had ended when it began. There is an order for the whole history exactly if this graph has no cycle. A failure names a short cycle, such as two writes and the snapshot that saw only the second.

**The load** (`SnapshotHistoryStormIT`). Three processes hold four groups. Six writers go from group to group, each write after the answer to the one before. Clients of every node read one or several groups with `OpenScan`, one group with `Scan` and single keys with `Get`. Meanwhile the coordinator or another node is killed or stands still, a node or the leader of a group is cut off, the coordinator does not hear one leader, or a group has no majority. A run fails if one of the eight kinds did not happen, if only one node coordinated, or if a hold, a view or work of a coordinator stays in the end for longer than the lease. A scan that loses a part is checked with the parts that it had read.

- **Slow paths** (`SlowPath`). On one machine all groups of a round are pinned within a millisecond, which is less than a write takes, and then a missing rule does no harm. So the messages between coordinator and leaders take up to 4 ms, one in six up to 60 ms and one in sixty up to 500 ms, which is longer than a hold may last. Without them three of the broken servers passed.
- **Two coordinators.** Often one node does not reach another one for snapshots, so its scans go to a second coordinator that works beside the first.

On macOS the test is skipped on a disk that syncs slowly, because a commit then takes longer than a round allows. It runs with `java.io.tmpdir` on a disk in memory and small storage limits (`-Dhisardb.point.storage.reserve-bytes=461373440 -Dhisardb.point.storage.headroom-bytes=67108864 -Dhisardb.point.replay-debt.max-bytes=67108864`). On Linux it always runs.

**The rules.** Each of the five was taken out of the server once:

| The server without | Found by |
| --- | --- |
| one hold at a time | `SnapshotHistoryStormIT` |
| the wait for all pins | `SnapshotHistoryStormIT` |
| the ban to join a round after its first marker | `SnapshotHistoryStormIT`, `SnapshotCoordinatorTest` |
| the end of a round whose release comes late | `SnapshotCoordinatorTest`: a coordinator that stops for 300 ms between two pins, whose own wait of 150 ms does not see the stop. `SnapshotHistoryStormIT` found it only when the coordinator also waited for pins for a second, because its stops do not fall between two pins |
| the second marker | `SnapshotLeaderChangeIT` |

`SnapshotLeaderChangeIT` is the coordinator itself, with holds that have no limit. It pins one group, cuts its leader off, waits for the next leader, writes to both groups and pins the other one. The old leader still holds and does not know, so only the second marker refuses. Chance does not bring this about, because an election after a timeout takes longer than a hold may last.

**With collections** (M3-15). `everySnapshotOfACollectionIsOfOneMoment` has the same load and faults on a map for collections. New hashed and ordered collections are created all the time, and writers and scans begin to use each at once, so many scans meet groups that do not know it yet. A run of one minute (December 31, 2026, macOS ARM64, a disk in memory, seed 15) had 34,736 writes, 2,285 scans, of which 777 of several groups were complete, 18 collections and all twelve kinds of faults. One order explained it.

**Runs without collections** (December 24, 2026, macOS ARM64, a disk in memory). Two runs of four minutes had 453,458 writes, 16,708 scans, of which 2,665 of several groups were complete, and 90 faults. One order explained each history. With a rule taken out, the first failure came within a minute, except once: the ban to join was found in six of seven runs of a minute. `SnapshotCoordinatorTest` finds it every time.

An independent review compared the checker with a search through all orders on a million small random histories, without a difference. It found that a scan which lost a part was thrown away together with what it had shown, and that a path which should hang was refused after a while. Both are corrected.

## Purge profile with install

M1-02e7 sets the purge and checkpoint profile that the node derives from its switches ([ADR 0003](../adr/0003-follower-checkpoint-install.md) decision 7). `RatisPointNode.properties` applies it after the test tuning, so an explicit `purge.upto.snapshot.index` in a tuning is kept.

- **Purge bound.** With both `hisardb.point.follower.install` and `hisardb.point.checkpoint.transfer` on, the node purges up to its published base. A follower that needs the purged prefix then installs. With either switch off, the Ratis default bound (the lowest known peer commit index) stays, as in [Lagging follower and the purge bound](#lagging-follower-and-the-purge-bound). Both switches are on by default since M1-08, so the untuned node purges up to its base; before M1-08 they were on only in tests.
- **Checkpoint trigger.** Every profile now turns on the Ratis trigger: the updater checkpoints once the configured number of entries (Ratis default 400000) has been applied since the last base. Before this change nothing triggered a checkpoint outside explicit requests, so the log was never purged in normal operation.
- **Failed checkpoints.** Ratis logs a failed checkpoint and asks again after the next apply batch. The state machine spaces out automatic attempts after a failure, from 1 second doubling up to 5 minutes, and a success resets the spacing. Within the spacing an automatic attempt returns no snapshot, so Ratis records and purges nothing. A requested checkpoint (`takeCheckpoint`) and an install's own checkpoint ignore the spacing. Ratis completes a request with whichever attempt ends next, so when the published base is still below the applied index sampled before the request, `takeCheckpoint` sends one more request, which every later attempt sees. A runtime exception reaches Ratis as an `IOException`, because Ratis 3.2.1 stops the updater and closes the server on any other exception from `takeSnapshot`; an `Error` still does that. Staging now checks the file count and size limits from the file sizes before it reads any file for its digest, so a store above the manifest's structural limits (4096 files, 1 TiB) fails without hashing it.
- **Same switches on every voter.** The leader decides the purge and the follower installs. A leader with both switches leaves a follower without install stalled. Since M1-08 the committed cluster profile checks the switches across voters ([Install on by default](#install-on-by-default)).

Evidence:

- `RatisPointNodePropertiesTest` checks the derived purge setting for no switch, each switch alone and both, that the trigger is on with the Ratis threshold, and that an explicit tuning value is kept in both directions.
- `PointLaggingFollowerIT` (three voters, 16 KB segments, both switches, trigger threshold 300, nothing else tuned for the purge) isolates a follower and writes 4000 entries in four rounds of 1000. After each round the leader's retained log fitted the bound of 1524 entries (gap 1024, threshold 300 and 200 for a segment). One run retained 932, 468, 158 and 1234 entries, with the published base at 1799, 3899, 5999 and 7799. The leader purged past the follower. After healing, Ratis reloaded the follower from an installed base, the follower applied the leader's commit index and published a base above its old log end, and all three voters applied 10 more writes. The two cases of the default bound still pass.
- `RatisPointStateMachineTest` drives the backoff with a controlled clock: a failed automatic attempt is not repeated within 1 second, the next failure doubles the spacing, a success resets it, a requested checkpoint and an install's own checkpoint try within the spacing, and a runtime failure reaches Ratis as an `IOException`. `PointPurgeRestartIT` now sets a one-hour spacing in its publication-failure case, so its control run publishes only because a requested checkpoint bypasses the spacing.
- Deliberate breakages each made a test fail: forcing the derived purge setting off (the property test and the bounded-log case), removing the backoff gate, the request bypass, the install bypass, the runtime wrap and the reset after success (`RatisPointStateMachineTest`), and removing the node's request mark (`PointPurgeRestartIT`, after a first breakage that left the counter negative and so still bypassed was corrected).

Independent review. A read-only review of the first version found a blocker and several should-fix items, all addressed above: a persistent checkpoint failure retried after every apply batch, a runtime exception that closed the server, a store above the limit hashed before failing, a test that did not prove an install, and documentation that called the test-only profile production. A second review of the fixes found no blocker. It found that a request could be answered by an automatic attempt that the spacing skipped, which `takeCheckpoint` now handles by asking once more, and that an `Error` still closes the server, which the text now states.

Limits:

- (Superseded by M1-08.) The switches stayed off outside tests until the ADR 0003 decisions on peer authentication and on bandwidth and space limits; a mixed switch configuration had no check.
- The cost of a checkpoint on the updater thread is not measured. Apply pauses for a memtable flush, hard links and several digest passes over the store. With the default threshold that happens once every 400000 applied entries.
- Until M2-11 a short absence across one checkpoint needed a full install, and a follower could be sent into repeated installs under sustained writes of large values. See [Log kept for followers](#log-kept-for-followers).
- Real checkpoint failures (full disk, an oversized store) were not produced; failures were injected through the publisher hook. While checkpoints keep failing the log grows without bound.
- The retry in `takeCheckpoint` for a request answered by a skipped attempt is derived from the Ratis bytecode and not driven by a test.
- The bounded-log case ran on one machine with in-process voters and loopback.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 114 server unit and 67 integration tests. The same tests passed on Linux x86-64 in [CI run 47811672814](https://github.com/hisardb/hisardb/actions/runs/47811672814) for commit aa545a8.

## Log kept for followers

A leader removes log up to its newest base, but nothing from the last entry on that a follower has confirmed (M2-11, [ADR 0003](../adr/0003-follower-checkpoint-install.md) decision 7). So a follower that was away for a short time, or that restarted, catches up from the log and takes no image. `KeptLog` holds the rule and the limits.

- **Who counts.** A follower that answered within 10 minutes (`hisardb.point.kept-log.silence-ms`; 0 turns the rule off). One that needs an image first counts only while it answers. A voter that does not lead keeps nothing.
- **Limits.** For a voter the size of its newest image plus the bound on its replay debt. For a node half of what is free above the reserve and the headroom, and nothing below the Normal level. For a process 1,000,000 entries (`hisardb.point.process.kept-log-entries`). Above a limit the follower that is furthest behind does not count, and on a node the voter that keeps the most lets go first.
- **When it goes.** Each voter looks about once a second, in every role and also without writes. Kept log also goes when an image, a copy in advance, a new voter, a voter that starts or its first compactions would otherwise be refused for lack of space. For 10 seconds after that nothing is kept.
- **At a start** the kept log is read but not replayed, and it does not count for the reserve of the node. If the node is below Normal then, the voter removes it before it asks for room.
- **Without follower install** none of this applies. Ratis then keeps what the slowest voter needs, without a limit. A voter that has restarted and has not heard from a leader yet can still remove too much (M1-64).
- **Not covered.** After a change of leader a follower may need an image, because the new leader has only its own log. A copy in advance for a new voter keeps no log.

Evidence: `KeptLogTest` (the rule and the limits), `KeptLogIT` (a short absence without an image; log that goes after the time, at low space, after the leader stepped down, a restart that does not count it, and a start with little space that removes it, but not without install), `ProcessLimitsTest`, `CheckpointFetcherTest` and `RestartRoomTest` (an image, a copy and a start get the space), `PointHistoryStormIT` (random faults with log kept for 10 minutes, for a second or not at all, by the seed), and the [measurement](../research/2026-12-29-follower-catch-up.md), which also covers the memory of the leader.

## Install on by default

M1-08 turns follower install and checkpoint transfer on by default in the reference profile ([ADR 0003](../adr/0003-follower-checkpoint-install.md) decisions 8 to 10, maintainer decisions of December 9, 2026). A test may still turn either off with `hisardb.point.follower.install` or `hisardb.point.checkpoint.transfer`.

- **Cluster profile.** The bootstrap command carries the proposing voter's switches, and a voter admits a bootstrap only with its own (`Bootstrap profile must match this voter's switches`). The store writes the profile of the first committed bootstrap once, under the metadata key `cluster-profile`, and a checkpoint image carries it. A voter whose switches differ fails stop when it applies the bootstrap (also when a restart replays it from the log) or reloads an installed base, and refuses to start when the base it restores holds another profile. The reason names both: `The committed cluster profile (follower install on, checkpoint transfer on) differs from this voter's (follower install off, checkpoint transfer off)`. A store bootstrapped by an earlier build has no key and counts as both switches off, so a restart from such a base refuses the new defaults until the voter turns both off (not driven by a test). A base published by an earlier build (manifest command version 1) is still accepted.
- **Point log format v2.** A bootstrap ends with a profile byte (bit 1 install, bit 2 transfer). Every entry is written as v2; v1 entries still decode, and a v1 bootstrap has both switches off.
- **A voter without install that the leader purged past** fails stop (`The leader purged past this voter, whose follower install is off`) instead of stalling unseen. The peer interceptor admits the install notification on every voter for this; Ratis runs in notification mode and answers a chunk request with a configuration mismatch.
- **Peers outside loopback.** A voter refuses to start unless every peer address is a numeric loopback address: `Peer communication outside loopback requires mutual TLS, which this build does not provide; every peer needs a numeric loopback address only (127.0.0.1:port)`. The peer server binds to 127.0.0.1. After the tuning the node checks the binding Ratis will use: one gRPC server on 127.0.0.1 at the peer port, no separate admin or client server and no data stream; anything else refuses the start with the same reason. The program that runs a node names peers by their IDs instead (`hisardb:///node-a`), and its configuration says where they are ([running a node](running-a-node.md#move-nodes-to-other-addresses)); those places have to be on `127.0.0.1` too until M3-04b.
- **Image size.** No image limit: M1-11a removed it ([ADR 0003 decision 10](../adr/0003-follower-checkpoint-install.md), amended December 14, 2026), so every store publishes checkpoints. An image is bounded only by the manifest's structural limits, 4096 files and 1 TiB in total. A checkpoint that exceeds either fails and is retried, publishes nothing, and so purges nothing. With RocksDB's default 64 MiB table files the file count binds first, at roughly 256 GiB of tables (inference from the defaults, not measured). The removed setting `hisardb.point.checkpoint.max-image-bytes` is ignored if a voter still sets it. ADR 0006 rule 8: a follower fetches an image only if its free space minus the image stays at least `R`; without that room the install attempt is retried with backoff and the voter keeps running (`PointImageSpaceDiskFaultIT`). No rate limit.
- **Profile change.** The profile of a running cluster cannot change, like its voter set.
- **No base before the bootstrap.** The state machine publishes no checkpoint before it has applied the bootstrap, where it checks the cluster profile; otherwise a voter with unchecked switches could purge the entries before it.
- **Chunked installation.** A tuning that enables Ratis chunked snapshot installation refuses the start: the peer interceptor admits InstallSnapshot on every voter, which is safe only in notification mode.
- **A dead follower and the disk.** `PointDeadFollowerSpaceIT` gives each voter a volume that its own Raft log fills (a probe subtracts the measured log directory from a fixed capacity: reserve and headroom 128 KB each, 600 KB for the log). With the reference profile and one follower cut off for 4000 Puts, the other voters' logs peaked at about 143 KB and stayed Normal, and the follower installed on return. Without install the same Puts reached Low after about 2850 and Critical after reads: both voters stayed up, rejected without effect, and, once a base covered the last applied entry, the returning follower caught up from the pinned log but did not end Critical, because Ratis purges only at a new checkpoint (a follower that returns before the next spaced checkpoint request can still end it); once space was freed the leader served again and the next checkpoint purged the log to about 106 KB. One run each, macOS ARM64, in one JVM.

## Rebuild a damaged base from a peer

M1-09 implements [ADR 0011](../adr/0011-rebuild-a-damaged-base-from-a-peer.md). A voter whose checkpoint root is damaged no longer stays down until an operator repairs it: at start, before its Ratis server starts, it replaces the `checkpoints` root with a verified base fetched from another voter of its group. It keeps its Raft log, term, vote, voter manifest and witness ledger, and it serves nothing until the rebuild is done and the restart's checks pass.

**What starts a rebuild.** Opening the root reports `BaseDamaged` (`StorageErrors`) only for damage to the base's content: a pointer that is truncated, fails its digest or names a missing or different image, a manifest that is truncated or fails its digest, and image files that differ from the manifest's inventory or digests. Another identity, a size limit, a missing lock file or an I/O error still refuse the start. A start also resumes an interrupted rebuild, recognized by a `checkpoints-damaged-*` root without a `checkpoints` root, and rebuilds when the pointer is missing while the retained log no longer begins at its first entry, index 0, which only a purge after a published base allows.

**Steps.** The voter removes any `checkpoints-new-*` left by an earlier attempt and renames the damaged root to `checkpoints-damaged-<uuid>`. It computes `need`, the largest of `F - 1` (`F` is the first retained log index) and every witness: ledger and generation positions, the damaged pointer's position if it still decodes, and the `install-base` positions. It asks the voters of the group in the group's order, each through the checkpoint transfer with an idle timeout, and again after a backoff from 250 ms doubling to 10 s, until the deadline. A peer that refuses, times out, offers a base below `need` or serves an image that fails verification is skipped. The candidate base `B` must pass `RatisLogRecovery.verify` with every witness and `B`, so it leaves no gap and agrees with every committed entry of the log. An offer that lies inside the voter's log and contradicts the term of the voter's own entry at its index meets an uncommitted tail that the voter wrote as a cut-off leader: the voter takes it, and this start drops its log (M1-35). Any refusal by `verify` cannot depend on the offer, because every witness lies at or below `need`, so it refuses the start (`refused reason=verify`). Then the voter replaces `install-base` with `B` alone, writes `rebuilt-base`, publishes `B` into `checkpoints-new-<uuid>`, renames that to `checkpoints` and syncs the voter directory, records the rebuild in `point-rebuilds`, and deletes the damaged root once the publisher opens the new one. Once the new root is in place the rebuild is done: a failure to write the history entry loses only that entry (the `completed` line then says `history=not-recorded`), unless it is an I/O error, which fails the start as any other, and no other peer is tried. The restart then continues as from any published base.

**The term of a rebuilt base.** A peer's base can carry a term above the voter's persisted term. The restart refuses such a base, except the one base that `rebuilt-base` names: a binary record of `B`'s term and index with a CRC32C, written atomically before the swap. A damaged or missing `rebuilt-base` keeps the strict check. The normal restart and the install path never relax it. A start that accepted another published base deletes the record.

**Rebuild history and limit.** `point-rebuilds` is a text record with a CRC32C trailer: the total, the last reset token and up to 64 entries, each a rebuild (time, base, peer, bytes, cause) or a reset. A start refuses a fourth rebuild counted within one hour after the latest reset. An operator lifts the limit without editing either file: restart the voter with a new token in `hisardb.point.rebuild.limit-reset` (1 to 64 characters of `A-Z a-z 0-9 . _ : -`). A token not yet recorded appends a reset entry, which starts a new window; a token the history has seen, the last one or an older one among its entries, does nothing, so leaving it set is harmless. The window starts at the latest reset entry by its place in the history, and a rebuild dated after the current time still counts, so a clock stepped back never lifts the limit. A reset keeps the total and the history. A damaged history refuses the start with a message naming the key; any configured token then replaces it with a history that holds only that reset, and the `history-replaced` line says so. The old counts are lost either way, so a disk that keeps damaging this file can lift the limit once per damage, and each time prints that line. Deleting `point-rebuilds` drops the history but not the acceptance of the rebuilt base, which `rebuilt-base` alone carries.

**Visibility.** Each step writes one line to standard error, prefixed `HisarDB rebuild: `: `started cause=…`, `peer-skipped peer=… need=… reason=…`, `completed peer=… base=term:index bytes=…`, `refused reason=off|limit|history|verify|local|no-usable-peer|io-error …`, `limit-reset token=… total=…` and `history-replaced token=… detail=…`. `RatisPointNode.rebuildCounters()` reports the total, the rebuilds of the last 24 hours, the time of the last one and its cause. Exporting them as metrics and health is part of M3-01. Repeated rebuilds of one voter point to a failing disk.

**Peers capture on request.** A transfer request whose minimum lies above the peer's published base used to fail with `FAILED_PRECONDITION`. If the peer has applied at least the minimum and its checkpoint backoff lets it request a capture, it now requests one and answers `UNAVAILABLE` ("A checkpoint at or above the requested index is being captured; retry"), and the rebuilding voter retries it. A minimum above the peer's applied index still gets `FAILED_PRECONDITION`. The check runs before the peer takes its single transfer slot.

| Key | Default | Meaning |
| --- | --- | --- |
| `hisardb.point.rebuild` | `automatic` | `never` refuses the start on a damaged base, as before M1-09 |
| `hisardb.point.rebuild.limit-reset` | unset | A new token lifts the hourly limit |
| `hisardb.point.rebuild.idle-timeout-ms` | 60000 | A fetch that waits this long for the peer's next message moves to the next peer; time spent writing and syncing received files does not count (at most one hour) |
| `hisardb.point.rebuild.deadline-ms` | 1800000 | The whole rebuild, every peer and retry included (at most one day) |

**Crash states.** A stop before the swap leaves a damaged root set aside and possibly a `checkpoints-new-*`; the next start deletes the new root and rebuilds again, so an `install-base` or `rebuilt-base` already written for a base that never became the pointer only adds a witness or names a base that is not published. A stop after the swap starts from the new root, and the next start deletes the damaged root it finds next to it. A stop between the swap and the history record loses that one entry: the limit then counts one rebuild less, and acceptance of the base does not depend on the history.

**Evidence.**

- [`PointBaseRebuildIT`](../../server/src/test/java/io/github/hisardb/point/PointBaseRebuildIT.java) (12 tests, three voters in one JVM):
  - a damaged base rebuilds and the voter then equals a healthy voter, with four kinds of damage: a values table shared with the live store, the pointer, the manifest and a missing image file;
  - rebuilds off refuse the start and change nothing;
  - the hourly limit and its reset token;
  - a base above the persisted term is accepted only through `rebuilt-base`;
  - a peer serving a damaged image is skipped;
  - a voter that installed a base rebuilds at or above it and catches up on an idle group;
  - an in-process stop after each step;
  - a history that fails after the swap loses only its entry;
  - an offer inside an uncommitted conflicting tail raises the minimum.
- [`PointRebuildCrashIT`](../../server/src/test/java/io/github/hisardb/point/PointRebuildCrashIT.java) kills a child voter held after each step. [`PointRebuildDiskFaultIT`](../../server/src/test/java/io/github/hisardb/point/PointRebuildDiskFaultIT.java) cuts its power there instead (Linux disk fault workflow).
- `RebuildRecordTest` (8), `CheckpointPublisherTest` and `CheckpointStageTest` cover the records, the limit, the reset rules and the classification of damage.

The [ADR's implementation notes](../adr/0011-rebuild-a-damaged-base-from-a-peer.md#implementation-notes-m1-09-december-18-2026) map each acceptance test to its evidence and list the limits. Among them:
- a missing pointer over an empty retained log still refuses the start;
- no rebuild test uses a peer of another group;
- no test drives the install path's term refusal;
- cuts land between steps only.

## M1 crash matrix evidence

M1-02f checks each row of the [M1 crash matrix](../specifications/durable-recovery.md#crash-matrix-for-m1) against recorded evidence and adds the two cases that had none.

| Row | Evidence | Status |
| --- | --- | --- |
| After append, before commit | [Restart from the retained log](#restart-from-the-retained-log): a process killed before commit | Covered |
| After commit, before the batch sync, including a sync error | [Restart from the retained log](#restart-from-the-retained-log): a kill before the committed batch; [Leadership and apply failures](#leadership-and-apply-failures): an I/O exception injected at the synchronous RocksDB write fences the voter with no effect | Covered; a real storage error was not produced |
| After the batch sync, before or after the reply | [Restart from the retained log](#restart-from-the-retained-log): a kill after the batch and before the acknowledgement; [Leadership and apply failures](#leadership-and-apply-failures): a lost acknowledgement and its retries | Covered |
| After staging, before the durable pointer replacement | [Checkpoint publication](#checkpoint-publication): a restart from a copy of the root at each cut; [Crash tests around publication and purge](#crash-tests-around-publication-and-purge): SIGKILL at each publisher cut | Covered |
| After durable publication, before or after the purge; an earlier apply failure blocks publication | [Crash tests around publication and purge](#crash-tests-around-publication-and-purge): kills inside the purge; [Local checkpoints in the node](#local-checkpoints-in-the-node): an apply failure fences the voter and no later base is published | Covered |
| A local publication delayed past a follower installation at a later position and a purge | [Checkpoint publication](#checkpoint-publication): a delayed lower publisher cannot replace a higher base; new: `PointFollowerInstallIT` holds the follower's own publication across an install (below) | Covered |
| An interrupted transfer, or a corrupt or wrong-identity image | [Leader changes and fail stop](#leader-changes-and-fail-stop-during-a-follower-install): the leader dies mid-transfer; [Offers and images](#offers-and-images-through-the-install-path): a damaged image; [Checkpoint transfer](#checkpoint-transfer): another group, incarnation or voter set | Covered; wrong-identity images through the transfer client only |
| The follower publishes S, then dies before or after the callback, or during reload or purge | [Restart during a follower install](#restart-during-a-follower-install); [Kills during a follower install](#kills-during-a-follower-install); new: `PointInstallCrashIT` kills the follower inside Ratis's purge after the install (below) | Covered |
| A leader or division change between publication and consumption | [Leader changes and fail stop](#leader-changes-and-fail-stop-during-a-follower-install): a process with one voter exits and the restart recovers; [with several](#several-voters-in-one-process) only the voter restarts | Covered |
| Restore an older backup into a fresh incarnation and retry an old mutation | [Crash tests around publication and purge](#crash-tests-around-publication-and-purge) (`PointRestoreFenceIT`): a start with another incarnation and a base of an older incarnation are refused; `PointRpcIT`: a mutation with another incarnation is rejected without effect | Open: no backup or restore procedure exists |

The text under the matrix asks for two more checks, and neither has evidence: I/O failures were injected through hooks, and power loss and the sync behavior of a selected filesystem were not tested (every kill test keeps the page cache); and the node reports no availability state that could be compared with its serving gate, which answers `UNAVAILABLE` while fenced. M1-04 later added the first: real write errors of the Raft log and of the store ([Raft log write failure](#raft-log-write-failure), [Point storage write failure](#point-storage-write-failure)) and power-loss cuts of the crash tests on ext4 ([Power-loss cuts](#power-loss-cuts)). The availability state remains with M3-01.

New cases:

- **A local publication held across an install** (`PointFollowerInstallIT`). The isolated follower's own checkpoint of its prefix (index 12) is held on its updater thread at `POINTER_STAGED`, before its pointer switch. The other voters write 300 entries and purge past it, and the network heals. The install attempt waits behind the held publication: its thread was blocked in `CheckpointPublisher.current`, the publisher's monitor, which the held publication owns. The `snapshotLock` in front of `beginInstall` is a second layer, and the publisher's refusal of a lower position a third. For 2 seconds nothing was installed or published. After the release the local base was published, then the install published the leader's later base, the follower caught up, the pointer named the installed base after the cluster stopped, and a restart over the retained log used it. Removing only the `snapshotLock` from `beginInstall` did not fail the case, because the publisher's monitor already serializes the two; the case checks the outcome, not that layer.
- **A kill inside the purge after an install** (`PointInstallCrashIT`, three repetitions). The follower holds 20 segments when it is isolated past a purge. After the heal it installs, and the test kills it as soon as the first of its old segments disappears. Every kill landed inside the purge: the first run left 15, 18 and 15 segments, the full build 13, 14 and 17. The remaining segments were contiguous, the pointer named the installed base, and the restart used that base, applied the leader's committed index, cleared the install record and equaled both other voters in values, retry outcomes and expiry entries. Ignoring the install record at restart made all three restarts refuse to start, so the case depends on the record that explains a base beyond the retained log. Skipping the restart's removal of retained segments below the base did not fail it: Ratis closes the old open segment when it syncs with the installed snapshot, so every segment left by this purge is closed, and Ratis removes closed segments below the snapshot itself. That removal matters only when an open segment stays below the base, as in the cases of [Restart during a follower install](#restart-during-a-follower-install).

Limits. Both cases ran with loopback on macOS ARM64 and on Linux x86-64 in CI; SIGKILL keeps the page cache. The held-publication case holds one cut (`POINTER_STAGED`) and one interleaving. The open items are listed above.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with six protocol, 114 server unit and 71 integration tests. The same tests passed on Linux x86-64 in [CI run 47820658462](https://github.com/hisardb/hisardb/actions/runs/47820658462) for commit 7a094fe, where the three purge kills also landed inside the purge (20, 19 and 19 segments left).

## Scan contract

M1-03a adds the wire contract of the single-group scan ([ADR 0004](../adr/0004-single-group-scan.md)) without serving it. `PointService` declares `Scan` and `CloseScan`; the server answers `UNIMPLEMENTED` (`PointRpcIT`). The log format gains `ScanMarker` (operation 4, a 16-byte scan ID). Every replica applies it like a Get marker: it needs a bootstrap, advances the applied position and writes no user data (`RocksPointStoreTest`). A binary that predates it rejects the entry as an unknown operation and fences the group, as for any unknown persisted command.

- `PointWireTest`: exact bytes of a start with unset and present empty bounds, of each request arm and of a final and a non-final page; an unset request arm is visible; the scan marshaller preserves a page.
- `PointCommandTest`: the marker's exact encoding, a short or long scan ID, and operation 5 is unknown.
- `ScanQueryTest`: limits 0, 1, 1024, 1025 and values above 2^31 as unsigned; set empty and oversize bounds; equal bounds are empty; reversed bounds, also where only unsigned order or a prefix decides, are invalid; containment over the keys 00, 00ff, 7f, 80, ff and ff00 follows the reference order.
- `ScanTokenTest`: the version 1 layout; the MAC binds the process key, incarnation and store generation; every altered byte fails the MAC or the layout; another version is unknown, a broken layout malformed; the largest last key fits the limit.

Deliberate breakages each failed a test: comparing bounds as signed bytes, rejecting equal bounds, and leaving the store generation out of the MAC. The constant-time comparison of the MAC is not tested.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with nine protocol, 124 server unit and 71 integration tests. The same tests passed on Linux x86-64 in [CI run 47844214833](https://github.com/hisardb/hisardb/actions/runs/47844214833) for commit b8a1c59.

## Scan views

M1-03b adds the views that a scan reads, without serving them: the scan RPC still answers `UNIMPLEMENTED`, and pages and tokens come with M1-03c ([ADR 0004](../adr/0004-single-group-scan.md) decisions 2, 3 and 8).

- **Acquisition.** `RatisPointNode.openScan` runs only on a ready leader. It reserves a pin in the process's `ScanRegistry` with a random 16-byte scan ID, the current term and the current store generation, then submits a `ScanMarker`. A full budget (64 pins per process) refuses the scan before anything is submitted. The view is returned only after a successful Ratis reply, and only if the marker's apply captured it, the node still leads, and the term and store generation are still the ones it was reserved for; otherwise the scan must restart. Any other outcome, including a timeout and a cancelled future, releases the reservation.
- **Capture.** `RocksPointStore.apply` runs the capture after the marker's progress is persisted, under the store monitor. It pins a RocksDB snapshot only for a live reservation of this process whose term equals the marker entry's term and whose generation is the applying store's, and only when Ratis applies the entry as leader. Otherwise the reservation is released. A failed or null snapshot fails only the scan; it never reaches the error path that fences the store. Each opened store instance has a random generation ID, so a reservation from before a restart or an install reopen never captures on the new instance.
- **Lifetime.** Every view has a 30-second lease from its reservation. Access does not renew it, and a sweeper thread ends expired views every second, so a view lives at most about 31 seconds. A view also ends when it is released, when its generation closes, when the registry closes with the node, and on every change of leadership: Ratis 3.2.1 reports a change of known leader through `notifyLeaderChanged` and every end of this node's leadership through `notifyNotLeader`.
- **Native lifetime.** `PinnedSnapshots` owns every snapshot of a generation and every iterator over one. A released view whose snapshot is still borrowed is released when the borrower returns it. Closing a generation refuses new pins and borrows, waits for open iterators and releases every snapshot, and `RocksPointStore.close` does it before it closes the database. The state machine ends the views of a generation outside its monitor before it closes the store or swaps in a reopened one after an install; a store that never served (after a failed start or restore) has none. A reload that swaps in a store after a close has finished closes that replacement too. A close repeats the view release until the store it released is the current one. A replacement has never applied an entry, so it has no view, and closing it never waits for a borrower under the monitor.
- **Lock order.** State-machine monitor, store monitor, registry monitor, pin monitor. A borrower reads without a lock.

Evidence:

- `ScanRegistryTest` (9 tests, with a controlled clock):
  - A view holds exactly the state through its marker, while later writes stay invisible.
  - Each refused capture pins nothing and returns its reservation at once: on a follower, for a marker of another term, on another generation, after a cancellation, in a replay by a new process and after the lease.
  - A null or throwing snapshot source and a throwing capture fail only the scan. A failed persist fences the store and pins nothing.
  - The budget refuses the next reservation, and every release returns budget and snapshot (RocksDB's `rocksdb.num-snapshots` back to 0).
  - The lease is not renewed by access.
  - A release while borrowed waits for the borrower.
  - Closing a store waits for an open iterator, which still reads the pinned data, and releases every snapshot first.
  - The state machine captures only as leader, ends every view on `notifyLeaderChanged` and `notifyNotLeader`, and closes outside its monitor: another caller got through while the close waited for an iterator.
- `PointScanViewIT` (five tests, three voters):
  - Only the leader pins: one snapshot on the leader, none and no reservation on the followers, and a follower's `openScan` fails as unavailable.
  - 64 views fill the budget; the 65th is refused without a new committed entry.
  - A cancelled acquisition released its reservation within 5 seconds, well inside the lease.
  - An acquisition whose marker took 7 seconds to apply timed out after 5 and released its reservation at once; the marker then applied and pinned nothing.
  - A cancellation after the capture and before delivery released the view within 5 seconds. A leader isolated after the capture and before delivery stepped down, released the view, and the acquisition failed as restart-required.
  - Closing the leader with an open iterator waited for it outside the state-machine monitor, and the iterator still read the data.
  - An isolated leader ended its view 0.4 seconds after the scan opened, through `notifyNotLeader`, while its iterator stayed borrowed. After the other voters purged past it and the partition healed, its install swap waited for that iterator in `RatisPointStateMachine.reinitialize` while the monitor stayed free. Then it released the old generation, installed and caught up on a new generation with no snapshots. With a failure injected before the reopen, the reload failed stop (fenced in this test), and the node close then waited for the borrowed iterator outside the monitor; the iterator still read the old generation.

Deliberate breakages each failed a test:

- Waiting for iterators under the state-machine monitor in `close`. With the failed reload this deadlocked: the run never finished and was stopped after 900 seconds; the JUnit timeout could not end it.
- Dropping the release before the install swap.
- Not releasing on `notifyNotLeader`, which left the isolated leader's view to the 30-second lease.
- Not releasing on `notifyLeaderChanged`.
- Not releasing a cancelled acquisition, both before and after the capture.
- Capturing on a follower.
- Capturing before the persist.
- Ignoring the term or the generation in capture.

The first version of the test let ignoring the term or the generation pass, because a later lease advance released the wrongly captured view; the test now checks each case at once. Closing the database without first releasing the snapshots was not run, because the expected failure is a native crash.

An independent read-only review found no blocker. It asked for the timeout, cancel-after-capture, leadership-loss and failed-reload tests above, and found that a close overlapping a reload could swap in a store after the close had ended the old one's views. Ratis normally prevents that overlap, because it joins the updater before the node closes the state machine again. The close now repeats the view release until the store it ended is the current one, and a reload that swaps after a finished close closes its replacement; no test forces that overlap. A first fix made the reload throw instead of swapping once the node was closing. That deadlocked the existing `PointInstallRestartIT` case that closes a follower held before its reload, three runs out of three. The Ratis 3.2.1 updater answers an exception from `reinitialize` by closing the server itself (`StateMachineUpdater.run`), while the node's own close was waiting for that thread. The hold in that test also ran its full 120 seconds, so the close does not interrupt the updater; this is inferred from the test, not read from Ratis. The review also led to a release that throws now returning the budget and counting the failure instead of skipping the remaining views or stopping the sweeper, and to a capture that fails with a linkage error failing only its scan.

Limits:

- The release after a terminal initial page belongs to the page reader of M1-03c.
- A timeout after the capture was not produced; it takes the same release path as the timeout and cancellation tested above.
- RocksDB's snapshot count cannot be read after a database closes. On the close and install paths the evidence is the generation's own count of held snapshots (0) and an iterator that still read correctly while the close waited.
- A replay after a real restart was modeled in the unit test by a new registry; no test restarts a node with a live view.
- The wait for borrowers is not interruptible and has no deadline. It relies on borrowers copying at most one page.

On December 7, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with nine protocol, 133 server unit and 76 integration tests.

The first Linux run, [CI run 47877820769](https://github.com/hisardb/hisardb/actions/runs/47877820769) for commit a7097c9, failed two `ScanRegistryTest` cases. The tests ran their background steps on the common fork-join pool. On that runner the pool evidently had a single thread, so a close that correctly waited for a borrower took that thread, and the check that should have run beside it, and every later background step, never started. A one-thread common pool (`JDK_JAVA_OPTIONS=-Djava.util.concurrent.ForkJoinPool.common.parallelism=1`) reproduced the same two failures on macOS. The tests now give each background step its own thread, and pass with that setting too. The server code was not changed. The same tests passed on Linux x86-64 in [CI run 47883165755](https://github.com/hisardb/hisardb/actions/runs/47883165755) for commit 75dd271, where the isolated leaders released their views 0.6 seconds after opening them.

## Scan pages

M1-03c adds the pages and tokens of a scan over a pinned view ([ADR 0004](../adr/0004-single-group-scan.md) decisions 6 and 7) in `ScanPages`. M1-03d serves them ([Scan RPC](#scan-rpc)).

- **Reading.** Each page borrows the view's snapshot and opens a fresh iterator. A first page seeks to the lower bound, or to the first key. A continuation seeks to the token's exclusive last key and skips it only if the iterator lands on an equal key; it never derives a next key from bytes. The iterator status is checked after every seek and next, including the lookahead. RocksDB's default comparator orders keys as unsigned bytes, as `ScanQuery` does, and every row is checked against that order, the bounds and the key and value limits.
- **Limits.** A page stops at the row limit that the client asked for, at most 16,384 (M2-07; 1,024 before), or before the next row would make the serialized `ScanResponse` exceed 2 MiB with its token. The token is reserved for every row, since the row may not be the last one, so a page can end one row early but never above the cap. A legal maximum row (1,024-byte key, 1 MiB value) always fits. One lookahead step decides whether a token follows, so the token of a page that ended for one of these reasons leads to at least one more row.
- **Deleted values (M1-46).** RocksDB keeps a deleted value and its deletion until a compaction. Values written after the start of the scan are entries too. The iterator of a page stops after 500 entries without a value, and the page looks at the time. For 250 ms it goes on from the key the iterator reached; then a page with rows ends at its last row, and one without a row at that key. RocksJava 9.10.0 names the key but does not promise it, so a second iterator over the same snapshot first proves that no value lies before the place where the page found its next row or ended. The proof reads the same entries again, and without it the page looks for its next row with no limit. A step reads the deleted values too, so 500 entries of 1 MiB can add their read time to the 250 ms, and on a cold disk the proof can read them once more. The 250 ms are therefore not a strict upper bound: the proof and the search without a limit do not look at the time ([ADR 0004](../adr/0004-single-group-scan.md) decision 7 names the remaining risk). The page looks at the time after every row as well, so a slow disk or a pause of the process can also end a page without deleted values. A page that ended by time has a token even if no other row follows.
- **Release.** A terminal first page releases its view at once. A terminal continuation keeps the view for a terminal hold of 10 seconds, never past its lease, so the same token replays a lost terminal response; a replay does not extend the hold. It returns the same rows and the same token bytes, unless one of the two pages ended by time (M1-46); a page with a token then has to be continued within the rest of the hold. Since M1-03e3 a finished view also gives way, the oldest hold first, to a new scan that finds every pin in use, so clients that never close a finished scan do not exhaust the pins.
- **Tokens.** `ScanPages` holds a random 32-byte key per process, in memory only. A malformed token, and a token whose MAC fails while its scan ID is live, are invalid arguments. A token of an unknown version, or whose scan ID is not live in this process (another process, an earlier run, a released or expired view), requires a restart of the scan.
- **Failures.** A storage or invariant failure discards the page, closes the borrow, releases the view, then fences the node (`RatisPointStateMachine.fenceStorage`) and throws. A view that ends between the token check and the read requires a restart.

Evidence, `ScanPagesTest` (13 tests, real RocksDB stores, a controlled lease clock):

- A reference sorted map, in 48 seeded cases with keys drawn from the notable keys 00, 00ff, 7f, 80, ff and ff00 and from one- to three-byte keys of the bytes 00, 01, 7f, 80, fe and ff, random bounds and limits 1 to 4 or the largest. Puts and deletes land after the pin, before the first page and between pages, and each continuation is replayed. Every key appears once, in unsigned order, with its value at the pin. Every page fits the cap, and every token leads to at least one more row.
- Every pair of bounds from none, 00, 00ff, 7f, 80, ff and ff00, with limits 1, 2 and the largest, over twelve keys that include each bound and its neighbors. Each scan matches the reference, and each released its view.
- Limit 1 over the six notable keys returns them one per page in unsigned order.
- Three maximum rows give one row per page, each under 2 MiB. Twenty 300 KiB rows stop each page where the next row and its token would exceed the cap. Two rows that fit only without a token go on two pages. The reserved token size equals the issued token's serialized field for last keys of 1, 2, 127, 128 and 1,024 bytes.
- A terminal first page, and an empty one, release the view. A terminal continuation keeps it, and its replay after a later write returns the same page. A replayed continuation returns the same rows and token bytes. 64 concurrent continuations of one token, with writes alongside, returned the same page and left no borrower.
- A restarted process (new registry and key) asks for a restart; a MAC from another key, an altered byte or a truncated token on a live scan is an invalid argument; version 2 asks for a restart; a view that expired, was released, or was released between the token check and the read asks for a restart.
- An injected status failure at the first seek (to the first key or the lower bound), at a next, at the skip of a continuation and at the lookahead, with the iterator left valid or invalid, throws a storage failure with no page, closes the borrow before the fence, fences once, releases the view and leaves no snapshot. A cursor that reports a key below the lower bound, and a failure while the cursor is created, do the same.

Deliberate breakages each failed a test: no equality skip, no lookahead, no status check after the lower-bound seek or after a next, an ignored lower bound, an inclusive upper bound, no token in the size, no release of a terminal first page, no fence or no release on failure, an unknown scan ID as an invalid argument, and no MAC check. Since M1-46 the last key of a token can be a deleted one, so skipping without the equality check loses a row.

An independent read-only review found no blocker. It asked for the enumerated bounds, mutations between pages, the lower-bound seek failure, the borrow closed before the fence, invariant and iterator-creation failures, concurrent continuations and the token size check above, and found that the lookahead copied a value of up to 1 MiB that it then discarded; the lookahead now reads the key only. It also noted for M1-03d that `ScanPages` checks neither the fence nor the lease after the read: the scan RPC must submit a marker before every page and check the term, generation and lease before it replies (ADR 0004 decision 5).

On December 8, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with nine protocol, 153 server unit and 76 integration tests. The same tests passed on Linux x86-64 in [CI run 48060817712](https://github.com/hisardb/hisardb/actions/runs/48060817712) for commit b4ef978.

**Evidence of M1-46** (December 24, 2026), `ScanPagesTest`: 40 seeded stores with 400 keys, of which at most 8 are live, with bounds inside and around the deleted runs, steps of 20 to 79 entries, a time for one to four steps, and half of the stores flushed. Every live row comes once and in order, each token is replayed, and more than 100 pages end without a row. A page with time passes a deleted run of six steps and returns the row behind it; with time for one step it takes 5 to 7 empty pages. A wrong stop key (a later one, the live row itself, an earlier one, an empty, an outside or an oversized one) never hides a row. A page with ten proofs held two iterators at a time. Without the proof, without the time limit, and without going on inside the page, these tests fail. On an Apple M2 with the real limits a scan passed 1 million deleted keys in one page of 250 to 414 ms, and 8 million in 7 to 10 pages and 2.8 to 4.1 s without the markers; the longest page took 451 ms. These numbers are from the store, not from a cluster.

Limits:

- Errors other than linkage errors (for example `OutOfMemoryError`) close the borrow but skip the release and the fence. The production JVM is to exit on `OutOfMemoryError` (M3-01).

## Scan RPC

M1-03d serves Scan and CloseScan on the leader ([ADR 0004](../adr/0004-single-group-scan.md) decisions 5 to 7). Since M1-03e4 they are served by default; `hisardb.point.scan.rpc` turns them off, and both then answer `UNIMPLEMENTED`. The [scan usage guide](scan-usage.md) shows client code. The status codes and reasons are in the [point API](../specifications/point-api.md#deadlines-results-and-sdk-retries).

- **Start.** `ScanQuery` validates the bounds and the limit. Equal bounds answer an empty final page without consensus. Otherwise the node reserves a pin, commits a `ScanMarker` and captures the view when the marker applies on the reserving process (M1-03b). The first page is read only after the successful Ratis reply, on a separate daemon pool instead of a Ratis or gRPC thread. A caller that leaves before the reply cancels the acquisition, which gives the reservation back; a first page with a token that is not delivered releases its view, since no client holds its token.
- **Continuation.** The token is checked first (malformed or altered on a live view: invalid argument; unknown version or scan ID: restart required). The node then checks the view's term and generation, commits a fresh marker, checks them again after the reply and once more after the read. NotLeader, another term or another generation releases the view and requires a restart. A timeout or other transient failure in the same term keeps the view, so the same token can be retried while the lease lasts.
- **Lease.** Every lookup of a view checks its lease, and the sweeper releases expired views. Since M2-02c2 each page renews it ([limits](#time-and-limits-of-a-scan-view)). A page whose lease ends while it is read requires a restart. `hisardb.point.scan.lease-ms` overrides the 30-second lease for tests.
- **Close.** CloseScan releases the view of a token at once. It succeeds for an unknown, closed or expired view and for a token of another version or process.
- **Failures.** A storage failure while a page is read answers `INTERNAL` with no rows, releases the view and fails stop the node ([permanent fences](#permanent-fences-fail-stop), M1-04i; M1-03c fenced it). A closed or busy component fails only the page.
- **Submission timeout.** A local submission, a marker included, waits five seconds for its Ratis reply and then answers `DEADLINE_EXCEEDED`. The limit starts when Ratis has the request. No request waits for a running apply before that or before its reply: the checks read the voter's state without the lock that an apply holds (M1-39). So a request that meets a stalled apply ends in time, with an unknown outcome, and keeps no server thread. Ratis lets 4,096 requests or 24 MiB wait and refuses the rest with `UNAVAILABLE`. Both limits are below those of the Raft log's queue (8,192 entries, 32 MiB): a request that meets a full queue would wait for it without a time limit. That can still happen to a voter that becomes the leader while more than about 8 MiB of an earlier term wait in its queue; it lasts until the log goes on, or until the leader is stopped for making no progress. `hisardb.point.submission-timeout-ms` overrides it for tests.
- **Page limit (M1-03e3).** The service serves at most 16 scan requests at once, each from its marker to its reply. A start whose caller leaves is answered at once but keeps its slot until its marker's submission ends, so cancelled starts cannot propose markers without limit. A non-empty start or a continuation beyond that answers `RESOURCE_EXHAUSTED` with `SCAN_PAGE_CAPACITY_EXHAUSTED` before anything is proposed; a refused continuation keeps its view, so the same request can be retried. Equal bounds and CloseScan need no slot. Pages are read on a pool of one thread per slot, so a read never waits in a queue; idle readers end after a minute. `hisardb.point.scan.page-limit` overrides the limit for tests. With 16 slots a process holds at most about 64 MiB of rows and serialized responses for scans.

Evidence, `PointScanRpcIT` (eight tests on three voters over gRPC, about 60 seconds, without setting the switch; one test turns it off and gets `UNIMPLEMENTED` for both RPCs):

- Eight keys, among them 00, 00ff, 7f, 80, ff and ff00, read with limit 1 while each page is preceded by a put and a delete. The pages return the keys at the pin, once each and in unsigned order. Each continuation is sent twice and returns the same page; the terminal continuation is sent a third time, as after a lost terminal response, and returns it again. Each call committed one marker, and the term did not change. CloseScan releases the view and its snapshot; the closed token then requires a restart, and a second close succeeds.
- 70 terminal initial pages, half of them empty, leave no view and no snapshot. With 64 live views a further start answers `RESOURCE_EXHAUSTED` with `SCAN_CAPACITY_EXHAUSTED`; closing them leaves no view or snapshot. With the lease and the terminal hold set to 10 minutes, so that no view ends by time, 70 two-page scans read to their terminal page and never closed all succeed: each finished view waits for a replay, the newest replays its terminal page, and the oldest give way to new scans, so 64 views remain. Equal bounds return an empty final page without a commit. A request with no position, reversed bounds, limit 0, and an altered token in Scan and in CloseScan are invalid arguments; token version 2 requires a restart and closes nothing. A follower answers a start `UNAVAILABLE` and the leader's token with restart-required.
- With election timeouts of 3 to 6 seconds and a 700 ms submission timeout, the leader is isolated between pages. The continuation answers `DEADLINE_EXCEEDED` from the server within two seconds while the node still leads in the same term and keeps the view; after healing, the same token returns the rows at the pin although one of them was overwritten. A longer isolation makes the leader step down: its view is released, and the same token sent to the same process requires a restart while a new leader serves a higher term.
- With a 2-second lease the sweeper releases a view and its token requires a restart. A leader closed and recovered from its directory refuses the earlier token with restart-required and holds no view.
- A start whose marker is held for 3 seconds in apply and whose client deadline is 1 second releases its reservation within 1.5 seconds; the marker applies later and pins nothing.
- A first page read after its view was captured that takes 2 seconds, with a 1-second client deadline, is not delivered and releases its view at once instead of at lease expiry.
- An injected iterator failure at the lookahead of a two-row first page answers `INTERNAL`, fences the node, releases the view and leaves no snapshot. The next scan on that node answers `INTERNAL`.
- With one page slot and the marker of a start held in apply, a second start and a continuation answer `RESOURCE_EXHAUSTED` with `SCAN_PAGE_CAPACITY_EXHAUSTED`, and no further marker is committed. Once the held start returns its page, the same continuation returns the next row. A start with a 1-second deadline whose marker is held answers `DEADLINE_EXCEEDED`, and a further start is still refused until that marker applies.

Deliberate breakages each failed a test: a continuation without a marker, a transient failure that releases the view, no cancellation of a start, a CloseScan that ignores its token, an empty interval sent through consensus, an undelivered first page that keeps its view, a full pin budget reported as restart-required, and a switch that is ignored (`PointRpcIT` asserts `UNIMPLEMENTED` with the switch off).

An independent read-only review found no correctness bug. It traced every exit path to one reply or a cancelled call and to the release of its reservation or view, and found the term check sound: terms only grow, so leading in the view's term before the submission and at the reply places the marker in that term. Following it, a first page whose term check fails after the read now releases its view, the submission timeout is validated before Ratis starts, and the tests above for the pin budget, a CloseScan of another version and an undelivered first page were added. It also noted that the NotLeader and after-reply term checks of a continuation are defense in depth: no test fails without them, because leadership loss already releases the views (`notifyNotLeader`) and the token then requires a restart.

On December 8, 2026 `mvn clean verify` passed on Java 25.0.2 and macOS ARM64 with nine protocol, 153 server unit and 82 integration tests. The same tests passed on Linux x86-64 in [CI run 48075849980](https://github.com/hisardb/hisardb/actions/runs/48075849980) for commit 1012af2. After M1-03e4, `mvn clean verify` passed locally with 9 protocol, 184 server unit and 96 integration tests, and on Linux x86-64 in [CI run 48271057667](https://github.com/hisardb/hisardb/actions/runs/48271057667) for commit 644aa37, with scans served by default. After M1-03e3, on December 9, 2026, `mvn clean verify` passed locally with 9 protocol, 184 server unit and 92 integration tests, and on Linux x86-64 in [CI run 48260450034](https://github.com/hisardb/hisardb/actions/runs/48260450034) and [disk fault run 48260529566](https://github.com/hisardb/hisardb/actions/runs/48260529566) for commit 38401e6. An independent read-only review of M1-03e2 and M1-03e3 found that a cancelled start returned its page slot while its marker was still proposed; that, a timing-dependent count in a test and reader threads that never ended are fixed.

Covered without an RPC history:

- **Install with a live view.** Only a leader holds views, and a leader does not install; it must first lose its leadership, which releases its views, as the quorum history shows. The release of live views before an install replaces the store, with a borrower active, is tested in M1-03b, and a token whose view is gone requires a restart (`ScanPagesTest`).
- **Expiry during iteration.** `ScanPagesTest` tests a view released between the token check and the read; the RPC history tests expiry between pages.
- **Marker sync failure after capture.** Tested in M1-03b; it leaves no pin.

Limits:

- The retained storage of pinned views is measured in the [pinned view note](../research/2026-12-09-pinned-view-storage.md); the storage levels bound it, not a byte budget per view.
- A page is sent after a check that the voter serves, without the lock that an apply holds (M1-39). A fence that comes at the same moment may therefore overlap the sending; the page holds only rows that were committed and applied before. Until M1-39 the page was sent under that lock; M1-03e1 measured about 0.5 ms per 2 MiB page and no effect on Put latency ([page delivery note](../research/2026-12-09-scan-page-apply-delay.md)).
- The page limit bounds concurrency, not rate: 16 clients that each retry at once can still commit a marker per page as fast as Raft allows.
- A client that loses a start response after the view was delivered keeps the view until its lease ends.

## Raft log write failure

M1-04b fails a voter's Raft log writes with a real kernel I/O error and checks the fail stop of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md). The fault layer is the one chosen in the [disk fault layer note](../research/2026-12-08-disk-fault-layer.md): `DiskFaultDevice` puts an ext4 filesystem on a dm-flakey device over a loop device of an image file, and can make every later write fail (`error_writes`) without syncing first.

`PointLogFailureDiskFaultIT` starts three child voters, stops one in an orderly way, moves its `raft` directory alone onto such a device, restarts it through the verified path and lets it catch up; its RocksDB generations and checkpoints stay on the normal disk. It then fails the device's writes while the cluster takes writes, once with the voter as a follower and once as the leader, and checks:

- The voter exits with status 70 and the console reason `Persistent Raft log failed`. The stack shows Ratis 3.2.1's log worker failing a `WriteLog` task and calling `notifyLogFailed`.
- As a follower, the two healthy voters keep committing: 20 writes succeed while it fails. As the leader, its first write after the fault got no answer (`UNAVAILABLE`, the connection closed by the exit) and none was acknowledged; a retry with the same mutation ID on the new leader settled it.
- After the device is restored, `e2fsck -fy` repairs it as an operator would and the voter restarts through the verified path on the same log. It catches up, writes go on, and its new generation holds the same values, retry outcomes and expiry entries as the other voters, including every acknowledged value.

The repaired logs held a preallocated open segment of 4 MiB as the last file. `e2fsck` reported status 1 only because the test removes `lost+found` after each mount (the Raft storage directory holds nothing else); it reported no other repair.

The suite needs Linux and passwordless sudo, so it runs only in the [disk fault workflow](../../.github/workflows/disk-faults.yml), which fails rather than skips without them; the default build excludes `*DiskFaultIT`, and it cannot run on the macOS reference host. Evidence: the follower case passed in [run 48098832251](https://github.com/hisardb/hisardb/actions/runs/48098832251) (kernel 7.0.0-1020-azure); both cases passed in [run 48100580058](https://github.com/hisardb/hisardb/actions/runs/48100580058) on the same kernel.

Limits:

- `error_writes` fails every write of the device, not only the log's: the log failed on its first failed write, and nothing else lived there.
- Two runs on one kernel. Whether a failure in another log task (segment start, purge, truncation) also reaches `notifyLogFailed` was not tested: Ratis 3.2.1 calls it only for a failed `WriteLog` or `FinalizeLogSegment` task (ADR 0005).
- A restart with a damaged log tail was not produced: the failed writes never reached the device, so the repaired log ended at its last durable entry, followed by preallocated space. The child voters have no SLF4J binding, so Ratis's own messages during the restart are not recorded; only its result is checked.


## Point storage write failure

M1-04c fails the writes of a voter's RocksDB store with a real kernel I/O error and checks the [storage fail stop](#leader-changes-and-fail-stop-during-a-follower-install). The store marks every `RocksDBException` from committed application as a `StorageFailure`, and the state machine then fails stop with the console reason `Point storage failed` instead of fencing and staying up. A closing node refuses entries before they reach the store, so its own close never takes this path.

`PointStoreFailureDiskFaultIT` starts three child voters and stops one in an orderly way. It moves that voter's directory onto a [dm-flakey device](../research/2026-12-08-disk-fault-layer.md), keeps its `raft` directory on the normal disk with a bind mount, and restarts the voter through the verified path. It then fails the device's writes while the cluster takes writes, once with the voter as a follower and once as the leader, and checks:

- The voter exits with status 70, and its console holds exactly one `HisarDB fail stop: Point storage failed` line, so the write was not retried and no second failure followed. The cause was a `RocksDBException` from the WAL sync: `While fdatasync: .../points-replay-<uuid>/000004.log: Input/output error`.
- After the device is restored, `e2fsck -fy` repairs it (status 1, only for the removed `lost+found`). The voter then restarts through the verified path, builds a fresh generation from its retained log, and holds the same values, retry outcomes and expiry entries as the other voters.

Since M1-18 the store writes without a sync ([State machine sync policy](#state-machine-sync-policy)), so the device's error no longer reaches the first write: the victim keeps acknowledging from the page cache, and the test requests a checkpoint, whose capture sync meets the EIO. The reason is then `Point storage failed while checkpointing`, or `Point storage failed` if an ext4 journal commit meets the failing device first. Both roles passed this way in [run 50243938532](https://github.com/hisardb/hisardb/actions/runs/50243938532). The runs below are from before M1-18.

Evidence: both cases passed in [run 48110602480](https://github.com/hisardb/hisardb/actions/runs/48110602480) and [run 48111460560](https://github.com/hisardb/hisardb/actions/runs/48111460560), on kernel 7.0.0-1020-azure. The unit test in `RatisPointStateMachineTest` checks three cases with an injected exception:

- a `RocksDBException` fails stop once, and no later entry reaches the store;
- another `IOException` only fences;
- a closing node refuses the entry before the store.

An independent review of the change found no defect.

Limits:

- `error_writes` fails every write of the device. The first failure was the WAL sync of an applied entry. A failure in a flush or a compaction, which RocksDB reports as a background error at the next write, was not produced separately.
- At the time, a RocksDB failure while a local checkpoint was created (then retried after a backoff) and a failed scan page read (then a fence) were not tested with a real disk error. M1-04g made both fail stop and tested them ([Local storage I/O errors](#local-storage-io-errors)). The review flagged that a WAL tail torn by a failed sync could make every restart refuse to start; the failed writes here never reached the device, so this was not produced. A file-level probe showed that the strict witness read does refuse a cut-short or zeroed tail; since M1-04e a restart accepts damage confined to the tail ([Witness ledger and torn store WAL tails](#witness-ledger-and-torn-store-wal-tails)).
- Running out of space also raises a `RocksDBException`, so it still fails stop. Since M1-04e a restart deletes old generations, and since M1-04f space levels and a restart reserve keep a full disk exceptional ([Storage space levels](#storage-space-levels)).

## Local storage I/O errors

[ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md) makes an I/O error of a local storage operation fail stop on every path, with no retry, unless an explicit exception applies. M1-04g applied it to EIO, recognized by the C library's text. M1-04h applied the revision of the same day: the default covers every I/O error, `EROFS` included, and the classification no longer reads the error text.

`StorageErrors.classify` gives each failure a kind: `IO_ERROR`, `CORRUPTION`, `OUT_OF_SPACE`, `TRANSFER`, `VALIDATION` or `STATE`. Only `IO_ERROR` fails stop.

- **Chains.** A chain that passed through gRPC is a transfer. A chain with a link that reports a fenced, closed or unavailable component is state. Otherwise the origin of the chain decides:
  - a RocksDB failure by its status code;
  - a failure HisarDB raises by the kind it declares (`CheckFailed`, `TransferFailed`, `Inactive` and the existing typed failures);
  - an interruption or a closed channel is state;
  - any other `IOException` is an I/O error.
- **Text.** The one text it reads is `No space left on device`, which makes a JDK failure out of space. Under a translated locale the text is not recognized, and the failure fails stop instead (M3-03 pins the image's locale).
- **Suppressed failures.** The most severe kind among a failure's chains, suppressed ones included, wins.

The table in the ADR lists the paths and what changed on each:

- A local checkpoint that meets an I/O error fails stop. One that fails for another reason is still retried after the backoff: out of space, a HisarDB check, or a fenced or closed component.
- A prune that meets an I/O error fences the publisher. It then fails stop from a new thread, because it runs under the publisher's monitor.
- A scan page read that meets an I/O error fails stop. Since M1-04i a corrupt block or a failed check fails stop too ([permanent fences](#permanent-fences-fail-stop)).
- The checkpoint transfer service fails stop on an I/O error while it reads its published image. A requester that cancels is not a storage error.
- A follower install fails stop on an I/O error while it stages, records or publishes an image, retires its record, or retires the generation it replaced. These are still retried:
  - a failed or refused transfer;
  - a peer whose stream breaks its protocol or whose data does not match the manifest;
  - a fetch refused for lack of space (ADR 0006 decision 8).
- The restore of a base copies a table file only on a filesystem without hard links. A link that fails with an I/O error refuses the start, or fails stop a reload.
- A RocksDB background flush or compaction that fails still waits for the next committed entry, which fails stop through ADR 0006 decision 6. RocksJava 9.10.0 and 10.4.2 drop the main flush reasons before an event listener runs, and a probe confirmed that a failed flush reached no listener (ADR 0007 consequences).
- A free-space sample that fails with an I/O error fails stop. The level stays until then.
- `RocksPointStore.advance`, the metadata path of `notifyTermIndexUpdated`, runs the store's test write hook with a null command, so a test can inject a failure into it.

Unit tests:

- `StorageErrorsTest` covers every kind:
  - I/O errors whatever their text: EIO, a translated text, `EROFS`, `EUCLEAN`, `EACCES`, a missing file, and RocksDB `IOError` with any subcode but out of space;
  - RocksDB status codes against a misleading message;
  - out of space, also translated (an I/O error);
  - HisarDB's checks, state reports and chains that passed through gRPC;
  - suppressed failures and a cycle.
- `RatisPointStateMachineTest`:
  - Checkpoints: out of space backs off, then a read-only filesystem fails stop once, and no later checkpoint is published.
  - The metadata path: an injected RocksDB failure fails stop once, the entry is not applied, and no later entry reaches the store. Another failure only fences.
  - Scan reads: an I/O error fails stop, and a corrupt block only fences.
  - A free-space probe that fails with an I/O error fails stop.
- `CheckpointRestoreTest`: a filesystem without hard links falls back to a copy, and a link that fails with `EROFS` refuses the restore and leaves no generation.

`PointStorageIoErrorDiskFaultIT` uses a real kernel EIO on a dm-flakey device, as in [Point storage write failure](#point-storage-write-failure). The voter's directory is on the device, and its Raft log stays on the normal disk.

- **Checkpoint, as a follower and as the leader.** The test waits until the victim has applied everything committed. It then fails the device's writes (`error_writes`) and requests a checkpoint, while no entry commits.
- **Checkpoint on a read-only filesystem, as a follower.** The test sets ext4's error behavior to `errors=remount-ro` and raises a filesystem error through `/sys/fs/ext4/<device>/trigger_fs_error`. ext4 then remounts the device read-only, which it otherwise does after it detects an error. The device itself stays healthy, so the checkpoint's first write fails with `EROFS`. Before the revision this was retried after the backoff.
- **Scan page.** The victim leads and holds 240 rows of 1 KiB random values. A requested checkpoint flushes them into table files. The test reads a first page of 32 rows and drops the page cache. A few writes then read the filesystem metadata back, and the test fails the device's reads (`error_reads`, writes still succeed) before it asks for the continuation. The continuation's marker applies, and the page read is the first operation to fail.

Each victim exits with status 70 and exactly one fail-stop line with the path's reason, and its console reports EIO, or `EROFS` on the read-only filesystem. After `e2fsck -fy` repairs the device, the victim restarts through the verified path, rebuilds a fresh generation and equals the other voters. The scan rows are deleted first, because the convergence check compares the tracked keys alone. The checkpoint's cause was RocksDB's directory sync while it created the checkpoint: `RocksDBException: While fsync: a directory: Input/output error`. The scan's cause was `RocksDBException: While pread offset 34629 len 4169: .../points-replay-<uuid>/000010.sst: Input/output error`, and the client saw `UNAVAILABLE`: the process ended before it answered.

Evidence: all three cases passed in [run 48280575339](https://github.com/hisardb/hisardb/actions/runs/48280575339) on Linux 7.0.0-1018-aws, and again after the review's fixes with every other disk fault suite (38 tests) in [run 48282308977](https://github.com/hisardb/hisardb/actions/runs/48282308977) on Linux 7.0.0-1020-azure. An independent review found no blocking defect. Its fixes are in: the musl text, a prune EIO kept visible behind an earlier publisher failure, a restore that no longer copies a table file after an EIO, and a device sync before each fault so that a failed journal commit cannot turn the error into `EROFS`.

M1-04h evidence: the read-only remount case and every other disk fault test (39 tests) passed in [run 48309171895](https://github.com/hisardb/hisardb/actions/runs/48309171895) for commit 9a5747e on Linux 7.0.0-1018-aws. The voter that went read-only failed stop with `Point storage failed while checkpointing`, caused by `FileSystemException: …/checkpoints/staging/…: Read-only file system`, and rebuilt after the repair. [CI run 48309122810](https://github.com/hisardb/hisardb/actions/runs/48309122810) and a local build each passed 196 unit and 96 integration tests. An independent review found a background error listener that RocksJava never calls for the main flush reasons (dropped, ADR 0007 consequences) and undeclared checks in `PointRecoveryWitness` and `WitnessLedger` (now declared).

Limits:

- `drop_caches` drops the page cache of the whole runner, not only that of the device. The fault itself stays on the isolated loop device.
- `EUCLEAN` and `EBADMSG` have no real-disk test. Like every errno other than `ENOSPC`, the JDK reports them as an `IOException`, which `StorageErrorsTest` covers.
- A failure to release the publisher's lock at the node's own close is dropped (ADR 0007 decision 3): the process is ending, and the next start verifies the voter.
- The serving side of a transfer, pruning, the install record, the retirement of a replaced generation, and the free-space sampler have no real-disk test. Their classification is the same `StorageErrors` check, and the sampler has a unit test.
- A failure that HisarDB raises without declaring its kind counts as an I/O error. A review of a new failure site must check its kind.

## Permanent fences fail stop

[ADR 0008](../adr/0008-fenced-voter-by-role-and-evidence.md) (accepted with changes, December 9, 2026) ends the permanent fence of M1-04i. Before it, a fenced leader kept its leadership and refused every request, which stopped the group, and a fenced follower kept acknowledging appends and could be elected. Now every permanent fence fails stop on every role:

- class A, local state damaged: a scan page read that fails with a corrupt block or a failed check, and a HisarDB check of stored rows that fails during committed application;
- class B, history or role untrusted: a committed command that does not decode or exceeds its limit, a noncontiguous application, a committed configuration that is not the fixed voter set, a group removal, an unexpected snapshot installation, an entry beyond an offered base, and a leader apply while an install is pending.

The node prints `HisarDB fail stop: <reason>` and exits with status 70, as for the other fail stops; a leader's exit lets the two other voters elect. A running node whose division Ratis closes by itself, for example after an `Error` reached the state machine updater, fails stop too (`Ratis closed the point state machine by itself`); before M1-04j it stayed up without serving. A JVM pause longer than the Ratis close threshold closes the division the same way, so it now ends the process with status 70. A close that waits forever on a stuck updater, and an `Error` in the Raft log worker, are not covered. A local checkpoint publication whose outcome is uncertain fences the publisher for good and fails stop too (`Point checkpoint publication is uncertain`). During the node's own orderly close, or once a failure already fenced it, a fence does not stop again; a close that Ratis starts, such as a group removal, is not the node's own. A failure that only reports a closing or installing node refuses the entry without a stop. Transient refusals are out of scope and keep serving afterwards: a pending install, the replay after a start, the node's close, `STORAGE_SPACE_LOW`, `SCAN_PAGE_CAPACITY_EXHAUSTED`, and a refused publication. A scan page read that fails because a component is closed or busy (a `STATE` failure), or because the volume is full, fails only that page.

**Health.** `RatisPointNode.health()` reports `serving`, or the reason the node refuses requests and whether it failed stop. A permanent fence reports through the fail-stop line and status 70. M3-01 exposes the state through the deployment's probes. In-process clusters (`PointFaultCluster`) run with the `fence` fail-stop action by default, so a stopped node stays in the JVM; it answers `UNAVAILABLE`, because a fail stop also blocks reloads as an install does.

**Tests.**
- `RatisPointStateMachineTest`: a corrupt block or a failed check under a scan fails stop, and a closing store fails only the page; a failed check in committed application and in the metadata path, an undecodable command and a noncontiguous application fail stop; a configuration that is not the fixed voter set, a group removal, an unexpected snapshot installation and an entry beyond an offered base fail stop; an uncertain local publication fails stop; `health()` reports a transient reason, serving, and the reason of a fail stop.
- `PointPurgeRestartIT`: an uncertain pointer switch on every voter fails stop each of them, and nothing is purged.
- `PointScanRpcIT`: a corrupt block under a scan on the leader answers `INTERNAL`, releases the view and fails stop the leader; once that node is closed, as its exit would, a new leader commits a write.
- `PointApplyFailureIT`: a failed leader batch fails stop the leader; the waiting write and read end with an unknown outcome (`INTERNAL` or `UNAVAILABLE`, whichever answers first); the majority commits through a new leader. An `Error` in a follower's application makes Ratis close its division, and the follower fails stop while the leader keeps serving.
- `PointCheckpointIT`: an apply failure on a follower fails stop it, and its base ends before the failed entry.

**Evidence.** [CI run 48353067758](https://github.com/hisardb/hisardb/actions/runs/48353067758) (202 unit, 97 integration tests), [disk fault run 48347763308](https://github.com/hisardb/hisardb/actions/runs/48347763308) (40 tests), a local build. An independent review found no blocker; its fixes are in.

**Limits.** A voter whose damage is also in its published base, for example in a table file hard-linked into the base, refuses to start after the fail stop and stays down; rebuilding it from a trusted peer is M1-09. If every voter fails the same committed entry, every voter stops. A deterministic failure in the read path, such as a row that never fits a page, fails stop each leader that serves the scan. `health()` waits behind a long application or checkpoint. No child-process test covers a class A or B fail stop with a real exit.

## Storage space levels

M1-04f implements decisions 4 to 8 of [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md). Each node samples the usable bytes of the filesystem that holds its voter directory, once a second, and sets its level from the sample:

| Level | Usable bytes | The leader admits |
|---|---|---|
| Normal | at least `R + H` | every request |
| Low | at least `R` | reads and Deletes; Puts are rejected |
| Critical | below `R` | nothing that needs consensus; pinned scan views are released |

- **Admission** reads the last sample and never touches the filesystem. Only the leader rejects, before it proposes anything, so a rejected request has no effect. Ratis entries of its own, such as the leader's first entry and configuration changes, are never rejected. The bootstrap request goes through admission like any other. The rejection is `RESOURCE_EXHAUSTED` with reason `STORAGE_SPACE_LOW` ([point API](../specifications/point-api.md)). A scan continuation after Critical released its view gets `SCAN_RESTART_REQUIRED`. When space returns, the next sample restores service without an operator.
- **Checkpoints.** Below Normal, the node asks Ratis for a checkpoint, at most once per 30 seconds, so that a purge can free log space, and replaces a published image that alone holds tables a compaction replaced (M1-24). A follower's level only does this: a follower cannot refuse appends.
- **The reserve of a node with several voters** (M2-08). It is `R`, or the sum over the voters of `2.5 × L + F` if that is more. `L` is the Raft log after the published base, which a restart replays; it is read about once a second. `F` is what an empty store takes: 145 MiB for one voter, 98 MiB each for 12, 27.5 MiB each for 48. All voters of the node have the same level. With 12 voters and the defaults the node needs about 2.2 GiB to be Normal at rest, and at most 9.7 GiB when no checkpoint succeeds. A node with one voter always has `R`.
- **Restart.** A voter that starts needs its own `2.5 × L + F`, not the reserve, so a node that ended at Critical can start again. The need is checked once its old store generations are gone (`RestartRoom`). What other voters may still take for their replays, and what arriving images will take, is not free for it. If the room is not enough for all, the voters start one after the other, on every node in the order of their ranges, and those that have started serve meanwhile. `recover` returns then, and the status of the voter is `RECOVERING` with the reason `Storage space below the restart reserve`. The voter tries again with a pause of one second to five minutes. A node with one voter refuses the start instead. Nothing is lost: the witness ledger keeps the retired witnesses, so a later start with space still checks them.
- **The order to start.** `RatisPointHost.announce` names all voters before the first one starts, so that their logs count for the reserve from the beginning.
- **Compaction after a start.** While a store replays its log, RocksDB does not compact by itself, because what a compaction takes does not follow from the log. In a measurement the replay of 200 MiB into a store of 1 GiB took up to 930 MiB with the compactions and 380 MiB without. RocksDB compacts again once the replay has ended and the node could still start again after the first compactions, also below the reserve. What they may write (levels 0 and 1, and up to 128 MiB of the deeper ones) counts as taken for 60 s, for the compactions of the other voters and for arriving images, on top of the reserve. That time is an assumption: compactions that wait longer for their turn, and those that follow the first ones, are not counted. If there is less room than that, the store does not compact and grows with each value that is replaced. Then the node needs more space from the operator.
- **Install fetch.** A follower fetches an offered checkpoint only if the usable bytes minus the image size leave at least 64 MiB and the reserve of the node. A node that is below its reserve already must only be able to start again after it, one voter after the other. A rebuild at the start and a voter that joins a later group follow the same rule. A copy in advance always leaves the reserve. Otherwise the fetch fails with `Not enough free space for the offered checkpoint and the storage reserve` and the attempt retries after a backoff, before it has staged anything.
- **Configuration.** `hisardb.point.storage.reserve-bytes` (`R`) and `hisardb.point.storage.headroom-bytes` (`H`) are Ratis properties of the node. Both default to 1 GiB (M1-03e2): with the RocksDB and Ratis defaults the node uses, WAL preallocation, memtable flushes, an L0 to L1 compaction and a log segment can take about 800 MiB between two samples ([pinned view note](../research/2026-12-09-pinned-view-storage.md)). The sizes are derived from those settings, not measured on Linux. A voter volume therefore needs about 2 GiB beyond its data to stay at Normal.
- **Start check.** Before it writes anything, a start refuses with `StorageSpace.VolumeTooSmall` if the voter volume holds fewer bytes in all than the reserve of the node without logs and `H`; the message names both properties. A new voter also needs the reserve of the node and `H` usable, less what the voters that were created before it may have taken. A restart needs only the size check and, later, the room for itself, so a voter at Low can rejoin and let checkpoints and purges free space. The sample interval, the checkpoint spacing and an admission switch have internal keys for tests.

Evidence: `StorageSpaceTest` checks the level boundaries, the checkpoint spacing, the release of views at Critical, admission by command type, the preflight, and an unreadable filesystem keeping the last level. `PointStorageSpaceIT` sets each level on the leader of three in-process voters through a probe and checks the rejections, that a rejected Put proposed nothing, the released views, a follower's checkpoint at Critical, the return to service, and a refused restart that built no generation and kept the ledger. `CheckpointFetcherTest` checks that an offer which would cut into the reserve is refused before the first chunk. `PointStorageSpaceDiskFaultIT` fills a 256 MB ext4 device with a ballast file on Linux and checks the levels on the leader, a fail stop at `ENOSPC` on a follower restarted without admission, the preflight refusal on the full device, and the restart and convergence after the ballast is removed. Linux: [disk fault run 48182670669](https://github.com/hisardb/hisardb/actions/runs/48182670669) passed on a 1 GB device with `R` = 128 MiB and `H` = 256 MiB. The ballast brought the device to 256 MiB, and the checkpoint asked for at Low left 194 MiB usable, still Low: the WAL preallocation described below. Critical was reached at 66 MiB, the full device at 1 MiB, and the follower failed stop with `Point storage failed` after 5 large writes. Its restart, which the first run had refused over the unfinished batch that the failed write left (see the ADR 0006 implementation note), then converged with the other voters.

Limits:

- A node samples only its own voter directory. In the disk fault test the Raft log lives on another filesystem through a bind mount, and no level covers it. A deployment gives each voter one volume (M3).
- The leader check before admission is not atomic with the proposal: a request that reaches a node just before it becomes the leader is proposed without a level check. The window lasts from the leader check to the proposal.
- **Deleted values return only through a compaction.** RocksDB's default triggers start one after large Deletes, but not always after smaller ones: Deletes of 40 or 80 MiB in a 400 MiB store freed nothing ([measurements](../research/2026-12-21-space-test-failures.md#when-no-compaction-runs)). Below Normal the voter therefore compacts deleted and overwritten values itself, in bounded steps that start only if they fit above `R` (M1-27, [ADR 0009 F](../adr/0009-checkpoint-off-the-apply-path.md#f-compacting-deleted-and-overwritten-values-below-normal)). A step needs from about 400 to 920 MiB above `R` with the default sizes. With less room, for example with an `H` below about 400 MiB, no step may fit; the voter logs that and stays Low until space is freed.
- A RocksDB WAL reserves about 1.1 times the write buffer (about 70 MiB with the defaults) with `fallocate` when it is created, and a checkpoint asked for below Normal flushes and starts a new WAL. One such reservation can move a node from Low to Critical at once. The 1 GiB defaults count two of them; the disk fault test, whose sizes are smaller, shows the jump.
- The leader's levels protect the followers only when their volumes are the same size and their use is close; a follower that still runs out fails stop. Follower levels reported to the leader are a follow-up.
- **ext4 can lose synced writes with its default options.** On Linux 7.0 and later, ext4 can zero data that it has just written, although `fsync` succeeds. It needs a volume that is nearly full, or that was until files were deleted: the loss also happened with more than 1.1 GiB free ([measurement](../research/2026-12-29-nearly-full-ext4.md)). HisarDB finds such a table or entry by its checksum and stops, but if a majority loses the same acknowledged entry, it is gone. So a voter runs only on an ext4 volume that avoids this ([below](#ext4-volumes)).
- **Voters that start one after the other.** Each entry at the end of the log that is not committed yet counts with the size of the largest one, about 1.1 MiB. A node that is short by less than 2.5 times their sum may need another node before its last voters start. A voter that has replayed counts with one write-ahead log. Its next flush can take one memtable more, which the slack in the factor of 2.5 covers.
- A voter that has ended and waits for room after a restart cannot be deleted before it has started (M2-09).

### ext4 volumes

A voter refuses to start on an ext4 volume that can lose synced writes (M2-10, [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md)). This holds for new voters and restarts, on every kernel version. The volume must

- be mounted with `dioread_lock` (recommended) or `nodelalloc`, for example `mount -o dioread_lock`, or `mountOptions: [dioread_lock]` in a Kubernetes StorageClass. `tune2fs -E mount_opts=dioread_lock <device>` makes it a default of the volume where the mount options cannot be set.
- not use fast commits. `tune2fs -O ^fast_commit <device>` turns them off while the volume is not mounted. `mkfs.ext4` leaves them off by default.
- not be mounted with `buffered_iomap`, an option of Linux 7.4.

The error names the volume and what to change. The voter's data stays as it is, and the voter starts once the volume meets the requirement. The check covers the voter's directory, everything mounted below it, such as a Raft log on a volume of its own, and the targets of links in the place of `raft` and `checkpoints`. It does not follow other links. To find fast commits, it makes a file without a name and syncs it up to five times; the voters of a node that start within a minute share that. While the voter runs, it looks again with every sample of the free space. It fails stop with `The volume of the voter can lose synced writes` if the volume was mounted anew with other options, or if fast commits show only then because the volume was too full at the start. A voter that waits to be named does not run yet. Its node checks the volume when it starts and before the voter takes a copy, and refuses the replacement. Between these moments it does not look, because no samples are taken for such a voter.

XFS and other local filesystems start without a check. On an overlay or a network filesystem the voter logs a warning, because it cannot see what is below. It also logs one if it cannot read `/proc/fs/ext4/<device>/options`. Then it knows only the options that differ from the defaults of the volume, and does not see fast commits.

Evidence: `VolumeCheckTest` checks the rule against files as the kernel shows them. `VolumeCheckDiskFaultIT` checks it on real volumes: refused starts that leave nothing behind, a restart, a volume mounted anew while the voter runs, fast commits that are turned off, also with an ACL on every new file, a prepared voter on a node with another volume, a Raft log on another volume, and XFS.

Limits: writes between a new mount and the next sample are not protected. With `dioread_lock` and not one free block left, the reserve of ext4 included, some kernels can still drop written data without an error by their source; it did not happen in the measurements. `HISARDB_TEST_ANY_VOLUME=1` in the environment turns the check off. It is for tests only.

## Power-loss cuts

M1-04c repeats the M1 crash tests with a power loss instead of a plain kill. `VoterDisks` puts each voter's directory on a [dm-flakey device](../research/2026-12-08-disk-fault-layer.md) of its own. After the test kills a voter and its process has exited, `DiskFaultDevice.cut()` drops every write of that voter that was not synced, as a power loss of that machine would:

1. Suspend the device without syncing the filesystem, and load the `drop_writes` table.
2. Unmount; the unmount's flush is dropped.
3. Restore the normal table and mount again.

The other voters keep running. Every cut fails if a sector reaches the backing loop device between the suspend and the remount; none did. The three `*DiskFaultIT` subclasses run the same tests and assertions as their parents, with two exceptions noted below.

| Suite | Cuts | What the power loss showed |
| --- | --- | --- |
| `PointRestartDiskFaultIT` | The old leader at `BEFORE_COMMIT`, `BEFORE_BATCH` and `BEFORE_REPLY` | As with a kill: the majority holds exactly the committed prefix, and the restarted voter builds a fresh generation from it, with the same values, retry rows and marker. |
| `PointCheckpointDiskFaultIT` | The victim at every `CheckpointPublisher.Cut`, and inside the first purge (three repetitions) | Before `POINTER_SWITCHED` the restart used the first base, and at `DIRECTORY_SYNCED` the new one. At `POINTER_SWITCHED` the power loss undid the unsynced rename in all three runs, and the restart used the first base, where a kill always keeps the new one. In all nine purge cuts every deleted segment came back (31 or 32 of 31 or 32). The pointer survived, the retained log was contiguous and reached the base, and the restart converged. |
| `PointInstallDiskFaultIT` | The follower at every publisher cut and install step, also after a leader change; the leader during the transfer and before the answer; the follower inside the purge after an install | Each restart used the base its surviving pointer named, or replayed its own log and installed again, and then equaled the other voters. The install record survived every cut, and after a leader change so did the configuration that Ratis persisted for the notification. In the purge after an install, the deletions came back in five of six cuts. In one cut none of the 21 old segments and no new one remained, and the restart recovered from the base alone. |

The two exceptions:

- **Pointer switch.** At `POINTER_SWITCHED` the pointer may name either base, because only the directory sync makes the rename durable. The checkpoint suite accepts the first base, and the install suite accepts no pointer, when the power loss undid the switch.
- **Leader change in the install suite.** Ratis 3.2.1 does not make a purge's deletions durable before a power loss (observed, not traced in the source). After its power loss the old leader held its whole log again (first segment 0), led again and fed the isolated follower from its log, so the install the test needs never started ([run 48117604119](https://github.com/hisardb/hisardb/actions/runs/48117604119)). The leader change is only the means to a new term, so the test syncs the old leader's disk before its kill and checks that the purge survived.

A purge undone by a power loss did no harm here: the segments that come back hold committed entries the voter already had, and every such restart converged.

Evidence: all 33 disk fault tests passed in [run 48118906001](https://github.com/hisardb/hisardb/actions/runs/48118906001) for commit c18537e, on kernel 7.0.0-1020-azure. That is 3 restart cuts, 9 checkpoint cuts, 17 install cuts, and the 4 storage and log failure cases. The 31 cuts dropped 32 to 560 sectors and took 125 to 325 ms each. Earlier runs of the same suites passed too: [48111460560](https://github.com/hisardb/hisardb/actions/runs/48111460560) for the restart and checkpoint cuts, and [48118523098](https://github.com/hisardb/hisardb/actions/runs/48118523098) for the leader change cases after the fix. The full CI of the same commit passed in [run 48118521938](https://github.com/hisardb/hisardb/actions/runs/48118521938) with 9 + 154 + 82 tests, including the parent suites with a plain kill. Locally on macOS, `PointRestartIT` and `PointCheckpointCrashIT` passed after their refactoring, before the install suite changed.

Limits:

- A dm-flakey cut drops what had not reached the device when the table changed. Writeback may already have written some unsynced data, so a cut shows a legal outcome of a power loss, not the worst one. Each cut follows the kill within 0.4 s, but data older than `vm.dirty_expire_centisecs` (30 s) may already have been written back, and the ext4 journal commit interval was the default. That is probably why the install suite's pointer rename survived at `POINTER_SWITCHED` while the checkpoint suite's did not; this is an inference, not traced. Enumerating every flush point would need dm-log-writes.
- One kernel (the Azure variant) and ext4 with default mount options; since M2-10 with `dioread_lock`. The AWS kernel ran only the probe.
- A partially durable purge was not produced: each purge cut kept either all old segments or none.
- The power loss of these suites hits one voter at a time. [All nodes at once](#all-nodes-at-once) are a test of their own.

### All nodes at once

`ReplaceAllPowerLossDiskFaultIT` (M2B-08) cuts the power of four nodes at the same moment while a voter of a range is replaced: the three of the range and the one of the new voter. Each has a device of its own. All devices first stop to answer, so that nobody hears of a sync that is lost. Then they drop what was not synced, the nodes close, and all of them start again. Clients write all the time.

| When the power goes | Tests |
| --- | --- |
| At each durable step that a replacement was seen to take, on the new voter and on each voter that stays | `atEachDurableStep` |
| Before the first, second and third node syncs the entry that ends the group, and before each applies it | `atEachDurableStep` |
| At random moments, also again while the nodes come back or while the command is repeated | `atRandomMoments` |
| While the new voter is prepared, copies the state and enters the group, on a node that had no voter before | `aNodeThatHadNoVoterBefore` |
| While a voter that stays replaces a [damaged image](#the-images-of-the-voters-that-stay) | `whileADamagedImageIsReplaced` |

After each power loss the same command has to end the replacement, with the same answer if it had answered before. Each acknowledged write has to be there, at the end of a test on each of the three voters. No node may stop, no voter may restart by itself or replace its image from a peer, except the one whose image the test has damaged, and no older group may acknowledge a write after a newer one has.

The test found both kinds of missing syncs that were tried: it failed when the syncs of directories and checkpoints were left out, and when the sync of the Raft log was ([numbers](../research/2026-12-30-all-nodes-power-loss.md)).

## Raft timing

`RatisPointNode.properties` sets an election timeout drawn from 500 to 1000 ms (M1-28, approved by the maintainer on December 23, 2026) and a request timeout of 3 s. A tuning may still override them. Leader step-down and the other Ratis timing keys keep their defaults. Four limits follow from the election timeout: a voter whose sync takes 1 s or more does not count for a [handover at the debt bound](#handover-of-a-leader-held-at-the-bound) and one that takes 500 ms or more not for one to the preferred leader, the measurement of its three writes gets 3.5 s and its whole answer 5 s, a follower that installed an image repeats the notification every 167 ms until Ratis takes its answer, and the patched Ratis classes log a storage step from 167 ms on. They do not follow a tuning.

Until M1-28 the timeout was the default of Ratis, 150 to 300 ms. The [timing note](../research/2026-12-09-raft-timing-profile.md) of M1-07 measured three profiles under 0 to 16 fsync loads on the same disk (macOS ARM64, two runs each). No profile changed its leader in 60 s of writes, although single fsync calls took up to 1.27 s. After a SIGKILL of the leader, the defaults elected a new leader in 0.23 to 0.44 s and committed the first write after 0.35 to 0.60 s; a 1 to 2 s timeout took 1.2 to 2.7 s. A pause of the whole host longer than the timeout still changes the leader, as the [integration note](../research/2026-12-07-integration-execution.md#the-original-unavailable) observed; clients then retry on the new leader. Linux and separate hosts were not measured.

M1-28 repeated the measurement on Linux for the loss of a node with 4, 12 and 48 groups. On the faster of two disk models, 150 to 300 ms had the longer tail with 48 groups and with 1 MiB values, and with 48 groups it changed leaders without a fault. On the slower one it stayed ahead with 1 MiB values. The price of 500 to 1000 ms with 4 or 12 groups and small values is a new leader about 0.55 to 0.85 s later at the median ([numbers](../research/2026-12-09-raft-timing-profile.md#loss-of-a-node-with-several-groups-m1-28-december-23-2026)).

## A voter that comes back

A voter that was alone reaches a peer that comes back within seconds (`PeerReturn`, M1-62). gRPC waits longer after each refused connection, up to two minutes, and a connection to a node that went silent may hang for as long. Ratis asks for votes on that connection, so a group in which only the asking voter can win had no leader meanwhile. While a voter of the process has no leader, its peers now get a question on the same connection every two seconds. A peer that does not answer within the request timeout gets a new connection. With a silent peer one such round takes up to about ten seconds. On a link far below that of a cluster, under about 0.7 MB/s to one node in the review's runs, a question can wait too long behind entries, and a follower that catches up is slowed. A leader asks its followers too (M1-67): on a connection that went silent they would get no entries until TCP gives up. `PointReturnIT` shows these cases, also one in which only the connection for entries is silent and the one for heartbeats is good.

Two limits remain. If only the connection for heartbeats goes silent, it is not replaced (M1-68). And a peer that comes back at a new address behind the same name is reached once the name resolves to it, which the caches of the JVM and of the cluster's DNS may delay by about half a minute; this was not tested.

## A voter whose log is empty

Ratis does not count the vote of a voter with an empty log for a candidate that has committed entries (`LeaderElection.waitForResults`), because such a voter may have lost its disk and with it entries it acknowledged. A new group is therefore not yet tolerant of a failure when its first write succeeds: if the leader fails before the third voter has received its first entry, the two others elect no leader. The group serves again once the old leader returns. No acknowledged write is lost. Before a group takes traffic, an operator should see that every voter holds the bootstrap entry; HisarDB has no command for that yet.
