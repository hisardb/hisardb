# ADR 0010 | State machine sync policy: the durable Raft log carries durability

**Status** Accepted (maintainer decision, December 18, 2026); implemented in M1-18, with the findings in "Implementation notes" below. It changes a documented guarantee's wording, not what a client can observe. Evidence: [research note](../research/2026-12-18-state-machine-sync.md).

## Context

A voter writes every applied entry as one RocksDB `WriteBatch` with `sync=true`. That cost shows up in three places:
- **Write rate.** On the Linux runner, three voters took 612 to 805 small Puts per second with that sync, and 1,493 to 1,653 without it, with the Raft log synced in both.
- **Restart.** A restart replays the retained log through the same path, so the replay runs at the device's sync rate: 932 to 5,041 entries per second (M1-16). Reads wait for it. At the 400,000-entry checkpoint trigger that means minutes.
- **Cold devices.** Apply at 20 to 50 entries per second made a fill Put exceed the 5 s submission timeout.

The sync makes the store WAL durable. HisarDB reads that WAL only at a restart, and only to take a position witness. Every restart retires the old store generation and rebuilds a new one from the published base and the retained log ([ADR 0006](0006-storage-failure-restart-and-disk-full.md) rule 2). Live reads come from the memtable and table files. The durability of an acknowledged mutation comes from the Raft log: an entry is applied only after a majority has flushed it, and the log is purged only behind a durably published base.

## Decision

1. **Apply without a sync.**
   - The store writes each entry's batch with the WAL on and `sync=false`, on the live path and in the restart replay.
   - The batch keeps its content: the effect, the retry outcome, the clocks and the applied marker, atomically as today.
2. **Sync at defined points.** The store syncs its WAL (`FlushWAL(true)`, or `SyncWAL` with the manual flush off) at these points; a failure there fails stop (ADR 0007):
   - Before the checkpoint capture starts, so that a writeback error of the WAL surfaces before RocksDB links or copies any WAL file into an image. This also bounds the witness lag after a power loss to the entries since the last capture.
   - At the end of a restart replay, before the serving fence lifts.
   - When an install reload opens its generation.
   - At an orderly close.
3. **Acknowledgement.** A mutation is acknowledged after quorum log durability under the selected Ratis profile and successful local application. The [durability contract](../specifications/durable-recovery.md) rule 3 changes from "successful local durable application" to that wording, with a pointer to this ADR. A storage or invariant failure still fences the group or fails stop.
4. **Amendment to ADR 0006 rule 3: an unsynced tail across WAL files.** After the last store sync, the store may have written many batches, and across a memtable switch into more than one WAL file. RocksDB does not sync a closed WAL file at the switch: it syncs closed files only when the next flush runs (`SwitchMemtable`, `SyncClosedWals` in the RocksDB source; the review read a copy whose version was not confirmed as 9.10.0). At a power loss, an older WAL file can therefore be damaged while the newest one is intact. The amended rule:
   - The store enables `track_and_verify_wals_in_manifest`, so the MANIFEST records each WAL file's synced size.
   - Each WAL file must hold complete, intact batches up to its recorded synced size. After that size, in any file, the check accepts the prefix of complete batches up to the first record that is not intact, in WAL order. It no longer refuses an intact batch start after it. That prefix is what `PointInTimeRecovery` returns.
   - Damage below a recorded synced size, or a failing paranoid open, still refuses the start.
   - If the witness probe on RocksDB 9.10.0 shows that the MANIFEST does not record what this needs, the fallback is the weaker rule: accept the complete-batch prefix across all WAL files of the generation. That rule refuses only damage that `PointInTimeRecovery` itself rejects.
5. **Amendment to ADR 0004 decision 3.** The capture still runs after the marker's batch is written, under the store monitor. Its rationale changes: a pin never outlives the process, and no store generation is reused after a crash. The marker itself is durable in the Raft log.
6. **Documents that change with this decision.**
   - The durability contract's definition of A ("verified durable in the live RocksDB store") becomes "applied in the live RocksDB store". The ordering `S.index <= A.index <= C.index` still holds for the live store. After a power loss, the witness may lie below the last applied position.
   - ADR 0006's paragraph "Why this keeps the check's strength" rests on "Each store batch is synced". It is restated for the synced sizes of decision 4.
   - ADR 0004's consequence "a synchronous store write on every replica" changes accordingly.

Everything else is unchanged:
- every restart rebuilds a new generation;
- the witness ledger, its positions and the log check;
- the checkpoint stage syncs every file it publishes;
- the Raft log profile (synchronous flush, unsafe flush off).

The serving fence of a restart is the highest of the last witness, the committed metadata and the configuration (`RatisLogRecovery`). After a power loss it can lie below the last position the voter applied before the loss. This is safe, because every read waits for its own committed marker and no read is served from the restored state directly.

## Consequences

- **Small-value writes are no longer bound first by the store sync.** The runner measured 2.1 to 2.4 times the rate. The next bound is the point API's 65,536 retained retry outcomes per 60 s, about 1,008 mutations per second: Put timestamps may run up to 5 s ahead, so retention reaches 65 s. The sustained gain on the runner is therefore about 1.25 to 1.65 times. Raising that bound is a separate point API decision.
- **A restart replay no longer waits for a sync per entry,** so reads return sooner after a restart and after M1-09's rebuild. Not yet measured.
- **The witness is weaker after a power loss.**
  - After a power loss it falls back to the last store sync, at the latest the last checkpoint capture. After a process kill it stays exact.
  - Within the failure model nothing is lost: the log holds every entry the store applied.
  - The witness checks for an out-of-model loss of the log. Its detection window after a power loss shrinks by the entries since the last sync. Where storage ignores syncs, a synced witness was no more reliable.
- **The rule 3 check gets weaker.** It no longer detects corruption inside the newest WAL file that a later intact record follows. Such a record was taken as evidence of media corruption; with an unsynced tail it is a legal state.
- **Storage errors surface later.** A writeback error of the store WAL surfaces at the next store sync or memtable flush (which syncs the closed WAL files), rather than at the entry. Live reads do not read the WAL, so a read cannot return data lost to such an error. The Raft log keeps its per-flush sync on the same volume.

## Alternatives considered

- **Keep the sync per entry.** It keeps every document as written. It costs about half the small-value write rate and keeps the restart replay sync-bound.
- **Group commit.** A sync thread syncs pending store writes and completes the apply futures after each sync. It keeps the contract's wording, and under load one sync covers many entries. It still needs the rule 3 amendment and adds a thread, deferred futures and their failure handling. Its only beneficiary is the witness. It was not measured; it is the choice if the maintainer wants the store durable before a reply.
- **Unsynced restart replay only.** It shortens the restart without changing the live contract. A replay generation that stops before it is complete would need to be ignored as a witness; the ledger written before the replay already holds every accepted position. It keeps half the write rate.
- **Store WAL off.** It also saves the WAL writes. It ties the witness to memtable flushes, and the checkpoint without a WAL was not examined. Not proposed.

## Acceptance tests (for the implementation)

1. `PointRecoveryWitnessTest` and the witness probe on RocksDB 9.10.0 cover the amended rule 3. An unsynced tail of many batches, with pages persisted out of order, is accepted at its intact prefix. Damage before the newest file still refuses. The behavior of closed WAL files is confirmed.
2. On the disk fault runner, power-loss cuts under sustained writes on each role restart and converge with the committed history, including cuts after a memtable switch and before the next flush. No cut refuses a legal unsynced tail.
3. The M1 crash matrix passes unchanged: the publication, install and restart cuts, the store and log failure tests, and the M1-02 histories.
4. A store sync failure at each of the four sync points fails stop.
5. `StoreSyncThroughputProbe` is repeated against the implementation. The restart replay at the replay debt bound is timed against M1-16's synced figures.
6. An independent review of the amended rule 3 and of the contract change.

## Implementation notes (M1-18, December 18, 2026)

- **The active WAL file has no recorded synced size.** RocksDB 9.10.0 records a WAL file's synced size in the MANIFEST only for a file that is no longer the newest (`DBImpl::MarkLogsSynced`), so the store's own syncs of the active file leave no record. The same holds for a file that such a sync covered while it was active and that a memtable switch then closed, until the next flush or sync records it. `ManifestWalsTest` confirms this: a closed file's whole size is recorded, the active file's is not. Decision 4 therefore treats the whole active file as possibly unsynced. Damage in its middle, which the earlier rule refused, now drops the witness to the complete batches before the damage (`PointWitnessRestartIT.damageInTheActiveWalGivesThePrefixBeforeIt`). Within the failure model this damage can only be an unsynced tail. Outside it, media corruption of synced records in such a file is no longer detected by the witness check; the log restores the dropped batches either way. Damage below a closed file's recorded size still refuses (`PointWitnessRestartIT.damageBelowTheSyncedSizeOfAClosedWalRefusesAndChangesNothing`).
- **Every open of a generation must enable WAL tracking.** A read-only open with `track_and_verify_wals_in_manifest` off, of a MANIFEST that tracks WAL files, crashes RocksDB 9.10.0 with a segmentation fault: `DBImpl::Recover` then clears the tracked WAL files through the recovery context, which a read-only open does not have. The full build found it in `PointRestartHeapIT`, at the witness open. The witness and the test inspection now open with the store's options. With tracking on, the read-only open also runs RocksDB's own check that each tracked WAL file exists and has at least its synced size. A HisarDB binary from before M1-18, or a RocksDB tool run with default options, crashes on such a generation; HisarDB has made no downgrade promise.
- **The accepted prefix and `PointInTimeRecovery`.** The test that first seemed to show one batch fewer counted WAL records instead of batches: a batch that crosses a block boundary is a first and a last fragment. Counted in batches, the framing prefix and the recovered marker agree in every case of `PointRecoveryWitnessTest`, including damage in a closed, unsynced WAL file that a newer file follows (`damageInAClosedUnsyncedWalGivesThePrefixBeforeItDespiteANewerFile`). The witness is the marker that `PointInTimeRecovery` recovers, not the framing prefix: recovery continues into the next WAL file when its sequence numbers are contiguous (`db_impl_open.cc`), so it may return more than the prefix, still at most the last applied position.
- **Acceptance test 1 as implemented.** Its sentence "Damage before the newest file still refuses" assumed that closed files are synced. As decision 4 states, the implementation refuses damage below a recorded synced size, in any file, and accepts damage in a closed file that no sync covered.
- **A store write error now surfaces at the next sync.** With a failing device, the store's unsynced writes succeed in the page cache, so a voter keeps acknowledging until a sync point. `PointStoreFailureDiskFaultIT` therefore requests a checkpoint, whose capture sync fails stop; an ext4 journal commit that meets the failing device first aborts the journal and fails the next WAL write instead, which also fails stop. Without a sync point, the error surfaces at a memtable flush or at the restart.
- **Every sync failure fails stop.** The review found that a capture sync failing with a status other than an I/O error, for example out of space, fenced the store but went to the checkpoint backoff, leaving a voter that neither applied nor stopped. A sync failure of any status now fences the store with a `StorageFailure`, and the capture path fails stop on it (`RatisPointStateMachineTest.aFailedStoreSyncBeforeACheckpointCaptureFailsStop`: I/O error, out of space, corruption and a runtime failure).

## Acceptance results (M1-18, December 18, 2026)

1. **Amended rule 3.** `PointRecoveryWitnessTest` (22 tests), `ManifestWalsTest` (7) and `PointWitnessRestartIT` (6) pass on RocksDB 9.10.0: an unsynced tail of many batches is accepted at its intact prefix, also in a closed file that no sync covered and that a newer file follows; damage below a recorded synced size refuses; the MANIFEST records a closed file's whole size and nothing for the active file.
2. **Power-loss cuts.** `PointUnsyncedStoreDiskFaultIT`, four cases, passed in [run 50243938532](https://github.com/sefamertkaya/hisardb/actions/runs/50243938532) on Linux 7.0.0-1020-azure: each role, with and without a memtable switch, restarted and converged; no cut refused. After the switch the closed file shrank from about 39 KB to 4,096 B across the cut while the newer, synced file kept its batches. RocksDB's strict read accepted these generations on its own, so the framing check itself did not run on the runner; criterion 1 covers it.
3. **Crash matrix.** The full disk fault suite (58 tests in 11 classes, the same run), CI ([run 50243930754](https://github.com/sefamertkaya/hisardb/actions/runs/50243930754), 382 tests) and `mvn -o clean verify` on macOS ARM64 (382 tests) passed at `297fa7f`.
4. **Sync failures.** `RocksPointStoreTest` (OPENED for a created and a restored generation), `RatisPointStateMachineTest` (REPLAY_END, CAPTURE with an I/O error, out of space, corruption and a runtime failure, CLOSE) and `PointStoreFailureDiskFaultIT` (a real EIO at the capture sync on both roles) fail stop.
5. **Throughput and replay.** [Probe run 50243942249](https://github.com/sefamertkaya/hisardb/actions/runs/50243942249): 1,461 to 1,927 Puts per second against 601 to 746 with the sync restored, no rejected Put. The replay at the debt bound applied 71,684 entries in 1.7 s (41,269 per second) against M1-16's 64,760 in 25.8 s; reads were ready after 2.9 s.
6. **Independent review.** One blocking finding, fixed: a capture sync failing with a status other than an I/O error did not fail stop. Its other findings are applied (implementation notes); a re-check found every finding resolved.

## Independent review (December 18, 2026)

A read-only adversarial review checked the central claim against the code. The claim: the per-entry store sync protects no client-visible state. The review found no blocking issue. It verified, with citations, four points:
- No content of an old generation is reused. `PointRecoveryWitness` reads only the state key, and a restart or an install reload retires the old generation before it builds a new one.
- The leader applies only what its own log has flushed. `RaftLogBase.updateCommitIndex` caps at the flush index, and the leader's majority includes its own flush index.
- Purge depends only on a durably published base.
- Retry outcomes, the watermark and expiry are rebuilt from the base and the log.

Its findings and their treatment:

| Finding | Treatment |
| --- | --- |
| RocksDB does not sync a closed WAL file at a memtable switch, only at the next flush, so the first wording of decision 4 would refuse a legal state | Decision 4 rewritten around the MANIFEST's synced WAL sizes, with a fallback; acceptance test 2 covers switches |
| The contract's definition of A, ADR 0006's argument paragraph and ADR 0004's consequence also assume a durable store; the serving fence can drop after a power loss | Decision 6 and the paragraph on the serving fence |
| ADR 0004's new rationale named a sync that no longer follows the marker | Decision 5 restated |
| Sync before the capture, not after | Decision 2 |
| WAL writeback errors also surface at the next flush | Consequences |
| The retry-outcome floor is about 1,008 per second, because timestamps may run 5 s ahead | Consequences and the research note |
| Probe limits: the sync mode ran first in each round, results were not checked for rejections, and no run filled a memtable | Research note, limits |
| Pre-existing, not caused by this ADR: at startup the Raft log worker sets its flush index to the last written index without an fsync (`SegmentedRaftLogWorker.start`) | Backlog task M1-19; the end-of-replay store sync stays |
