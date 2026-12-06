# Point RPC reference profile

The M1 reference profile runs one fixed Ratis group with loopback-only RPCs and a dedicated directory for each voter. It accepts binary Put, Get and Delete through the [v1 schema](../../protocol/src/main/proto/hisardb/v1/point.proto). The integration harness provisions a new group ID and incarnation and submits the incarnation and initial admission clock as a committed bootstrap. Every point operation, including Get, then submits its own Ratis write request to the local node. A missing key returns the missing arm. An empty stored value returns the value arm with zero bytes.

The server uses Apache Ratis 3.2.1 with its default metrics provider, RocksDB JNI 9.10.0, and the gRPC Java 1.86.0 shaded Netty transport. The Ratis log uses synchronous segmented storage. Storage writes the value effect, retry state and term/index together in a WAL-enabled synchronous RocksDB batch. Get captures the value during ordered application before syncing its marker. The point service rejects invalid fields before submission and caps the inbound message at 2 MiB. Application rejections expose the [specified status and reason](../specifications/point-api.md#deadlines-results-and-sdk-retries) through the gRPC status code and the ASCII `hisardb-reason` trailer. A deadline can expire after submission while the command is still eligible to commit.

## Persisted formats

The internal command envelope is independent of the public RPC wire format. It starts with four ASCII bytes `HSDB`, a one-byte version and a one-byte kind. Version 1 uses the fields below. Lengths are four-byte big-endian integers followed by the exact bytes. Clock samples are eight-byte big-endian integers constrained to the unsigned 48-bit millisecond range. The decoder rejects unsupported versions, unknown kinds, malformed fields and trailing bytes.

| Kind | Tag | Fields in order |
| --- | --- | --- |
| Bootstrap | 0 | 16-byte incarnation, clock sample |
| Get | 1 | Length-prefixed key |
| Put | 2 | Length-prefixed key, 16-byte incarnation, 16-byte mutation ID, clock sample, length-prefixed value |
| Delete | 3 | Length-prefixed key, 16-byte incarnation, 16-byte mutation ID, clock sample |

The RocksDB `values` column family uses raw keys and values and the default unsigned bytewise comparator. The `outcomes` family stores each key followed by its 16-byte mutation ID, with the canonical SHA-256 digest as its value. The `expiry` family prefixes this outcome key with the eight-byte big-endian expiry time. The default column family's `point-state` record holds the four-byte format and policy version, 16-byte incarnation, eight-byte term, index and watermark, and four-byte occupancy, in that order. Its watermark is `-1` until a bootstrap commits.

## Verification

Run `mvn clean verify` on JDK 25. The reactor runs the wire, command, RocksDB and Ratis adapter tests, then a [loopback integration test](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/PointRpcIT.java) through real gRPC and three Ratis voters. The protocol-only build is `mvn -pl protocol clean verify`.

The M1-01b clean reactor build passed 18 unit tests and one integration test on Java 25.0.2 and macOS ARM64. The unit tests cover the published fingerprint vector, command version rejection, contiguous application, persistent marker inspection after orderly close, retry capacity and bounded pruning. The integration test checks omitted values, exact and oversized payloads, empty and missing results, conflicting concurrent retries, and consensus behavior with one and then two closed voters. It also verifies that the peer transport rejects an admin request.

Fresh genesis requires a new directory. An existing voter opens through the [retained-log recovery path](#restart-from-the-retained-log). Snapshot creation, snapshot installation, and membership changes are disabled. Linux and Kubernetes/OpenShift runtime validation remain pending. The initial integration test runs all three voters in one JVM and exercises orderly peer shutdown.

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

Recovery preflights the existing Ratis 3.2.1 term, vote, configuration and contiguous segmented log from index zero before invoking Ratis recovery. Old RocksDB generations are inspected read-only for their last durable term/index. Each witnessed position must exist at the same term in the retained log. This rejects a suffix loss even at a valid record boundary when it contradicts the prior applied position. Evidence of missing metadata, gaps, corruption or a nonzero torn tail fences startup. An empty Raft directory is rejected before Ratis can initialize it. [Ratis storage recovery](https://raw.githubusercontent.com/apache/ratis/ratis-3.2.1/ratis-server/src/main/java/org/apache/ratis/server/storage/RaftStorageImpl.java)

Ratis establishes commitment and supplies the ordered replay into a new `points-replay-*` RocksDB generation. The prior generation provides a position check only. The node waits for the existing committed bootstrap and the validated startup prefix before accepting point operations, and each Get still requires a new committed marker. If initial formation was interrupted before any bootstrap committed, this recovery path keeps the group fenced. The reference profile retains old generations and needs space for another full replay. Coordinated storage loss or rollback of the log and its witnesses, snapshot recovery, and device-level durability remain outside the verified profile.

The [process termination test](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/PointRestartIT.java) runs three voters in separate JVMs. It forces the original leader process down at each boundary below, elects another leader, and checks the newly built RocksDB generation after the original voter rejoins.

| Process cut | Recorded target index | Recorded flush / commit / apply indexes | Verified result |
| --- | --- | --- | --- |
| Local log entry flushed, without quorum commitment | 9 | 9 / 8 / 8 | The surviving majority and the replayed store had no value or retry outcome for the uncommitted Put. A previously acknowledged value survived. |
| Committed Put held before the synchronous RocksDB batch | 9 | 10 / 10 / 8 | The new leader read the committed value. After an overwrite, retrying the original request acknowledged without replacing the later value. The restarted voter rebuilt the value, watermark, applied marker and retry fingerprints. |
| Synchronous batch applied, successful reply held | 9 | 10 / 10 / 9 | Both the new leader and the restarted voter preserved the committed result and retry behavior. The original caller received no successful response. |

The single-voter case also serves a committed read after rebuilding from its own retained log. It rejects missing hard state, a missing log and a truncated suffix without reformatting the voter. Validation ran on macOS ARM64 with Java 25.0.2.

```sh
mvn '-Dit.test=PointRestartIT' verify
```

## Checkpoint staging

M1-02d1 adds an internal, unpublished checkpoint stage. `RocksPointStore.checkpointTo` holds the store monitor, so ordered application cannot advance while RocksDB creates a checkpoint. The returned term/index equals the checkpoint's embedded marker. A closed or fenced store, a store with no applied entry, and a target on a different filesystem than the live store all refuse the request. A failed attempt does not fence a healthy store. A test holds an apply in its batch gate and shows that the checkpoint waits and then includes that entry.

`CheckpointStage` then works on the immutable image. It hashes each file with SHA-256, syncs each file, the checkpoint directory, the stage directory and the staging root, and writes the `manifest` file last. A stage is a directory with exactly `checkpoint/` and `manifest`. The manifest records the group ID, incarnation, a 32-byte fixed-voter digest, the point-state format, command version, comparator name, term, index and the sorted file inventory with lengths and digests. Total file length is capped at 1 TiB. A final SHA-256 over the manifest detects truncation and edits. It is not authentication. Verification takes a size limit and checks the digest, identity, formats, exact inventory and every hash before opening the checkpoint read-only. It then requires the embedded marker to equal the manifest position and hashes the files again to show that the open changed nothing. A verified stage describes the files only at that moment.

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

Limits of this evidence: Power-loss durability of file and directory entries is not tested. Linux behavior of the read-only open, directory sync and hard links is unverified, as is cross-filesystem copying. Storage I/O failure injection, cleanup failure and process-termination cut points for staging are not covered. A mid-checkpoint RocksDB failure was not injected, so re-enabling of file deletion after one is assumed. A checkpoint needs a Raft term above zero to pass the witness check, and a genesis checkpoint with no applied entry is refused. The group ID and voter digest are caller assertions. The embedded marker carries only the incarnation, and no applicable configuration index is recorded. The size limit counts logical bytes and is checked after the checkpoint exists, so the disk budget and deadline from the recovery specification remain open. The flush runs inside the store monitor and stalls application, which has not been measured.
