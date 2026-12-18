# ADR 0006 | Restart after a damaged store WAL, and a full disk

**Status** Accepted (maintainer approval as proposed, December 9, 2026; proposed in M1-04d on December 8, 2026 and revised after an independent review). It needed that approval for three reasons. It relaxes a restart safety check: a damaged tail of an old generation's WAL no longer refuses the start. It adds a public rejection reason. And it changes availability when the disk fills: the node rejects requests instead of failing stop. Evidence: [research note](../research/2026-12-08-storage-failure-restart.md).

## Context

M1-04c made every RocksDB write failure in committed application fail stop, as a Raft log write failure already did (M1-04b). After a failed sync neither the files nor the page cache can be trusted. The independent review of that change left two consequences open.

**A damaged store WAL blocks the restart.** A restart never reuses an old store generation. It restores a new one from the published base and replays the retained Raft log into it. The old generations are read only as witnesses: each one's last durable applied position must exist at the same term in the retained log, which rejects a log that lost a suffix. The witness read uses `WALRecoveryMode.AbsoluteConsistency`. The probe shows that this refuses a WAL whose last record was cut short, the shape a crash during a write leaves, and a zeroed tail whose size survived. Such a voter cannot restart without an operator, and M1 has no repair tool. The Raft log is the source of truth, so the data is not at risk. Only the witness is.

**A full disk ends in a crash loop.** An out-of-space error is a write failure, so the node fails stop. Old generations are never deleted, and each restart adds one, so the restart needs more space than the failed run had. The disk use of a voter has no bound or reserve. M1-03e is to set the process and storage budgets, and needs a policy to set them against.

## Decision

### Witnesses

1. **Witness ledger.** The voter keeps its applied-position witnesses in a small file, `point-witnesses`, in the voter directory, instead of in old generations. The file holds a format version, the incarnation, the list of `(term, index)` positions and a SHA-256 of the content. It is replaced as a whole: temporary file, fsync, rename, directory fsync. A damaged or unreadable ledger refuses the start. Only a restart or an install reload writes it.
2. **Restart order.**
   1. Remove leftover `points-retired-*` directories and a leftover temporary ledger file.
   2. Read the ledger, if present, and every old generation, under rule 3.
   3. `RatisLogRecovery.verify` the retained log against all of these witnesses and the base, unchanged.
   4. Sync the checkpoint root directory, so that the pointer to the base the restart relies on is durable. A kill at `POINTER_SWITCHED` can leave a switched pointer that only the page cache holds (M1-04c).
   5. Write a new ledger. It keeps every accepted position that `verify` matched against the retained log, the highest accepted position (which also sets the serving fence), and the base. Only positions that `verify` already drops, because they lie below the retained log and the base covers them, are left out.
   6. Retire every old generation, genesis included: rename it to `points-retired-<uuid>`, fsync the directory, then delete it.
   7. Run the space preflight (rule 7), then restore and replay into a new generation, as today.

   Amended December 18, 2026 (M1-19): before step 1 the restart syncs every file of the retained Raft log and the directories that name them, because Ratis 3.2.1 starts its log worker with the flush index at the last entry it finds, without a sync. A sync error refuses the start. It does not cover pages a failed log sync left marked clean (ADR 0007, "fsyncgate"): a restart on the same kernel reads them back and its sync succeeds. M1-20 tracks this residual.

   A start requires the ledger or the genesis generation; a voter directory without both refuses. An install reload retires the generation it replaces by the same steps, but only after three things: the old store closed without error, the installed base is durably published (the adopt path included), and the new generation holds the base marker durably. Its position lies below that base, because an install starts only for an offer ahead of the applied index.
3. **A damaged witness WAL.** Each generation is first read with `AbsoluteConsistency`, as today. If that open fails with a RocksDB `Corruption` status, the node checks the generation's WAL files itself, without RocksDB, using the WAL's record framing: 32 KiB blocks of records, each with a masked CRC32C over its type and payload (RocksDB `db/log_format.h`).
   - Every WAL file but the newest must be intact. Those files were closed and synced before the newest one began.
   - In the newest file, the check walks the records to the first one that is not intact; a header cut short at the end of the file is not intact. No intact record that starts a batch may start at any later offset: a full or first record, a metadata record, or a record of unknown type. Middle and last fragments may: a batch larger than the rest of its block continues in the next blocks, and the pages of the one unsynced last batch may survive out of order.
   - A record type the check does not know counts as not intact, so a format change fails closed.

   *Implementation note (M1-04e, December 9, 2026).* The independent review of the implementation found that the first wording ("no intact record may start at any later offset") and a header cut short at the end of the file refused two states that the safety argument below accepts: a torn header, and a fragmented last batch persisted out of order. Both were reproduced on RocksDB 9.10.0, where `PointInTimeRecovery` returns the previous batch. The rule above is narrowed to match the argument; it still refuses any later batch.

   *Implementation note (M1-04f, December 9, 2026).* The first Linux run of the full-disk test found a third such state: a large batch whose write failed with `ENOSPC` left intact first and middle fragments and no last fragment at the end of the newest file. Every record was intact, so the check answered "intact" and the restart refused, even after space returned. A fragmented batch is now intact only with its last fragment; one that the file ends inside, or a fragment out of sequence, is not intact from the batch's first fragment. This is the same unfinished last batch the argument below covers, and `PointInTimeRecovery` returns the previous batch (`PointRecoveryWitnessTest`, RocksDB 9.10.0). The independent review of the fix found that searching for a later batch from the batch's first fragment read the values of its intact fragments, so a client could plant bytes that frame a record and turn a torn tail into a refused restart; the search now starts where the walk of intact records stopped.

   Only if the check passes does the node open the generation read-only with `PointInTimeRecovery`, which stops at the first damaged record. Its marker becomes the generation's witness, and the start prints a warning that names the generation and the accepted position. Any other outcome refuses the start: an I/O error, damage before the tail, a failing paranoid open (for example a damaged MANIFEST; damaged SST files were not probed), or a generation with writes but no marker. The generation is then retired by rule 2, so the fallback runs at most once for it. The check ties HisarDB to the WAL format of the pinned RocksDB release; a RocksDB upgrade must re-run the probe.

Why this keeps the check's strength within the failure model. A batch is applied only after Ratis made its entry durable in the local log. `RaftLogBase.updateCommitIndex` caps the commit index at the flush index. This was measured for a follower; for the leader it was read from the Ratis 3.2.1 bytecode and not tested. Each store batch is synced, and the node stops at the first failed sync. So the only batch that can be damaged is the last one, whose sync did not succeed or was in flight at a power loss. Under the [failure model](../specifications/durable-recovery.md), which assumes storage honors successful syncs, every earlier batch is intact. The accepted marker is then exactly the last durable position, and the log holds it. A torn write of the sector that the last batch shares with the one before it may also damage that earlier batch; the witness then drops by one batch, which the log still holds. Outside the model, for example media corruption of synced records at the very end of the WAL, the witness drops to the last intact record. Corruption followed by any intact record still refuses.

### A full disk

4. **Levels.** Each voter samples the usable space of the filesystem that holds its directory. Two configured sizes define its level: the reserve `R` and the headroom `H`.

   | Level | Free space | Leader admission |
   | --- | --- | --- |
   | Normal | at least `R + H` | everything |
   | Low | at least `R`, below `R + H` | rejects new Puts; admits Delete, Get and Scan; asks for a checkpoint so that Ratis can purge, at most once per checkpoint backoff |
   | Critical | below `R` | rejects every request that would propose an entry: Put, Delete, the marker of a Get, scan start and continuation; releases the pinned scan views, whose snapshots hold back space |

   A rejection happens before anything is proposed. It answers `RESOURCE_EXHAUSTED` with the stable reason `STORAGE_SPACE_LOW`, and the attempt had no effect: back off and retry with the same handle. A retry of an earlier attempt is rejected like a new request, and any uncertainty about that earlier attempt remains. The node keeps its Raft role, keeps applying committed entries, and returns to service by itself when space returns. No level fails stop. Admission is a local decision taken before proposing, so state machine application stays deterministic.
5. **Followers.** A follower cannot refuse appends. Its level only asks for a checkpoint and, later, feeds metrics. The leader's admission protects the followers only with equal volume sizes, which the deployment must provide (M3). Even then their use differs: each voter checkpoints at its own index, only followers stage install images, and compactions run at different times. `H` must absorb that skew. A follower that still runs out fails stop by rule 6.
6. **Storage write failures still fail stop,** out-of-space errors included. An `ENOSPC` from a write leaves no dirty page and could in principle be retried. But RocksDB may then hold a background error, and the Ratis log worker fails every later task (ADR 0005). Keeping one rule is simpler. The levels make this path exceptional.

   *Note ([ADR 0007](0007-local-storage-io-errors-fail-stop.md), December 9, 2026).* Outside committed application, every I/O error of the local storage now fails stop too, with no retry. Out of space keeps the handling of this ADR.
7. **Restart preflight.** After rule 2 has retired the old generations, the restart requires at least `R` of free space before it builds the new generation. Otherwise it stops with the reason `Storage space below the restart reserve`, before writing anything else.
8. **Install fetch.** A follower fetches a checkpoint image only if the free space minus the image's size stays at least `R`. The reload then retires the generation the image replaces. Otherwise it fails the attempt, and the next notification retries it.
9. **Sizes.** `R` must cover:
   - one restart: the restore links, the replay of the retained log into the new store, and compaction headroom;
   - one checkpoint stage;
   - Ratis segment preallocation;
   - the ledger.

   `H` must cover the writes in flight while the leader's sample lags, and the skew between voters (rule 5). M1-03e measures both and sets the defaults, with the other budgets: the retained log under the purge bound, images, pinned scan views, and live store amplification.

   *Implementation note (M1-03e2, December 9, 2026).* Approved by the maintainer: `R` and `H` default to 1 GiB each and stay configurable. With the RocksDB and Ratis defaults, WAL preallocation, memtable flushes, an L0 to L1 compaction and a log segment can take about 800 MiB between two samples ([pinned view note](../research/2026-12-09-pinned-view-storage.md)); the sizes are derived, not measured on Linux. Pinned views keep the versions written during their hold, so their bytes grow with the write rate; the levels bound them (Low stops Puts, Critical releases the views), not `R` or `H`. A start refuses with an explicit error when the voter volume is smaller than `R + H`, and a new voter also when less than `R + H` is free. A restart keeps rule 7 and needs only `R` free, so a voter at Low can rejoin.

   *Amendment (M1-11, maintainer decision, December 14, 2026).* `R` and `H` do not budget for checkpoint images that diverge from the live store. An image costs nothing when it is created (hard links), but keeps up to its full size of its own once compaction has rewritten the files it shares, which took 0.6 to 1.4 times the store in overwrites ([measurements](../research/2026-12-10-checkpoint-image-limit.md)). The growth is gradual, so the levels see it. As a deployment guideline, not a guarantee, a voter volume should hold about four times the data (the live store, the current image and one more pinned by a running transfer) plus the retained log plus `R + H`; a smaller volume shows Low or Critical instead of failing. The measured peaks of an install (exactly the fetched image, rule 8) and of a restart (67 to 134 MB above the state before the stop, rule 7) fit the present rules on macOS; acceptance tests on the disk fault runner must confirm rules 7 and 8 before this is relied on (backlog M1-11a).

   *Acceptance results (M1-11a, December 14, 2026; Linux, `R` 128 MiB and `H` 256 MiB on a 1 GiB volume, [measurements](../research/2026-12-10-checkpoint-image-limit.md#acceptance-results-without-the-limit-m1-11a-december-14-2026)).* Rule 8 is confirmed: a follower without room refuses the image and keeps running, and an install adds exactly the image. Rule 7 is not sufficient by itself: a restart took 1.2 to 2.2 times the retained log, once above `R`. Rule 9 already asks `R` to cover the replay of the retained log, but nothing bounds that log in bytes yet; the byte trigger of M1-11b must keep about twice its threshold within `R`. *(Resolved December 16, 2026: [ADR 0009](0009-checkpoint-off-the-apply-path.md) bounds the leader's replay debt by admission and refuses a start when `2.5 × (D_max + G + P + 4096h + S) + F` exceeds `R`. A leader restarted over a log at that bound stayed within `R` on the disk fault runner. A follower's debt is not bounded by admission; ADR 0009 decision C5 leaves that open.)* Low comes before Critical, but a voter held at Low, or deleting its way back, passed through Critical in some runs; it stayed up, as this ADR specifies, and Deletes must be retried there.

## Alternatives considered

Witnesses:

- **Keep the strict read (status quo).** It refuses even the tail damage of an ordinary crash during a write, so the voter needs an operator, with no tool for it in M1.
- **`PointInTimeRecovery` alone.** It accepts damage before the tail and silently lowers the witness: the probe returned position 25 instead of 50.
- **Compare the last sequence numbers of `PointInTimeRecovery` and `SkipAnyCorruptedRecords`** (the first version of this ADR). The review found that RocksDB's reader skips the rest of a 32 KiB block after a bad record, so damage inside the last block passes: the probe accepted positions 30 and 45 of 50 although intact batches followed. The framing check refuses both.
- **`TolerateCorruptedTailRecords` alone.** It still refuses a zeroed tail with its size kept.
- **Delete or quarantine the damaged generation and skip its witness.** This loses the position check for that generation altogether.
- **Keep old generations and only change the read.** Each restart would still add a full generation, which the disk-full policy cannot bound.
- **Record the applied position in a separate synced file at every batch.** That costs a second sync per write, whereas the ledger is written once per restart.

A full disk:

- **Fail stop only (status quo).** It ends in a crash loop, or a node that cannot restart, with no reserve for recovery.
- **RocksDB's own recovery from out-of-space errors** (`SstFileManager`). It covers only the store, not the Raft log, and keeps serving from an instance whose write failed.
- **An emergency ballast file** (CockroachDB, TiKV). It guarantees space against other users of the filesystem, but it needs an operator to delete it. A dedicated volume per voter makes admission enough for M1; M3 can add a ballast file with the deployment.
- **A quota on store size** (etcd). It misses the log, images and staging, which share the filesystem.
- **Followers report their level to the leader** over a peer RPC, so that admission follows the fullest voter. Simpler than relying on equal use, and the better end state; deferred to keep M1 to local decisions, and listed as a follow-up.
- **Move leadership away from a leader at the Critical level.** This needs the followers' levels. It is deferred with the report above.
- **Keep reads available at Critical through Ratis linearizable read-only requests (ReadIndex),** which append nothing. A Get today proposes a marker for its ordering and expiry watermark semantics (point API), so this changes the read contract and is out of scope here.

## Consequences

- A voter restarts by itself after an ordinary crash or failed sync that tore its store WAL. Damage before the tail still needs an operator.
- The witness check now rests on the ledger and the current generation, not on every old generation. The ledger keeps every position that `verify` matched against the log, the highest one and the base, so a later restart checks the same positions as today. Step 4 first makes durable the base that the ledger relies on.
- A restart deletes old generations: disk use no longer grows with restarts, and the restart's own space need is bounded by `R`.
- `STORAGE_SPACE_LOW` is a new rejection reason of the point API, to be documented in [point-api.md](../specifications/point-api.md) when it is implemented. At the Critical level reads are rejected too, because every read proposes a marker.
- Equal voter volumes become a deployment requirement.
- **One dead follower can stop all service.** The production purge bound keeps the log entries the slowest voter still needs ([Lagging follower and the purge bound](../features/point-reference.md#lagging-follower-and-the-purge-bound)). A dead follower therefore pins the log on the other two voters, the checkpoint asked for at the Low level cannot purge it, and both reach Critical. Voters are fixed, so the operator cannot remove the dead one. Today the same case ends with both voters failing stop and crash-looping; with this ADR they stay up, reject requests and recover once space returns, but the group no longer tolerates the loss of one voter on a full disk. The real fix is to purge past a voter that lags beyond a bound and let it install a checkpoint when it returns. That needs the follower install enabled outside tests, which two ADR 0003 maintainer decisions still gate (peer authentication, bandwidth and space limits). This ADR does not decide it. *Note (M1-08, December 9, 2026): install is now on by default, and with it the other voters purge past a dead follower while their checkpoints succeed (`PointDeadFollowerSpaceIT`); see [ADR 0003](0003-follower-checkpoint-install.md#effect-of-enabling-install-by-default) for what remains of this outage. The same test, without install, found that once a base covers the last applied entry, a returning follower does not end the Critical level by itself: Ratis purges only at a new checkpoint, and at Critical nothing new is applied. A follower that returns before the next spaced checkpoint request can still end it. The voters serve again once space is freed, and the next checkpoint then purges.*

## Acceptance tests

- Unit tests through `PointRecoveryWitness`, one per damage shape of the probe, including damage inside the last block before an intact record. Tail damage is accepted at the last intact position. Damage before the tail, damage in an earlier WAL file, an unknown record type, an I/O error and a damaged MANIFEST refuse.
- A three-voter restart over a generation whose WAL tail was cut, and over one damaged before the tail. The first converges with the committed history and leaves one generation; the second refuses the start.
- Repeated restarts: the voter directory holds one generation and the ledger. A kill after the ledger rename, and one during the retirement, each restart cleanly. A damaged ledger refuses. A power-loss cut right after a restart at `POINTER_SWITCHED` keeps the switched base.
- A small dm-flakey device filled to each level: the documented admissions and rejections, no fail stop, and a return to service after space is freed. With admission disabled, `ENOSPC` fails stop and the preflight refuses the restart.
- An install whose image does not fit is refused before the fetch.
- A dead follower with a full disk on the other two voters: both stay up at Critical, reject requests without effect, and serve again once space is freed. *Implemented in M1-08 by `PointDeadFollowerSpaceIT`, in one JVM with a free-space probe that subtracts each voter's measured Raft log from a fixed volume; the real device fill stays in `PointStorageSpaceDiskFaultIT` without a dead follower.*
