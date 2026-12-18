# M1-18: does the state machine need a sync per entry?

**Status:** research result and proposal, December 18, 2026. Task M1-18 in the [backlog](../BACKLOG.md). The decision is proposed in [ADR 0010](../adr/0010-state-machine-sync-policy.md) for maintainer approval.

**Question.** A voter applies every committed entry as one RocksDB `WriteBatch` written with `WriteOptions.setSync(true)` (`RocksPointStore`). The restart replay after "ready" uses the same path. M1-16 measured that replay at 932 to 5,041 entries per second on the Linux runner. The maintainer asked:
- whether the sync is needed in the replay and on the normal apply path;
- whether it limits throughput;
- if so, for a state machine sync policy that takes into account that the Raft log is durable, as a Proposed decision.

## Result

- **The sync per entry is the first throughput limit for small values.** On the Linux runner, a three-voter group took 612 to 805 Puts per second with the production store. With only the store sync turned off it took 1,493 to 1,653, which is 2.1 to 2.4 times more. The Raft log stayed synced in both modes.
- **The sync protects no client-visible state.**
  - Every restart retires the voter's store generations and rebuilds a new one from the published base and the retained Raft log. The old generation serves only as a position witness ([ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) rule 2; feature doc: "The prior generation provides a position check only").
  - Live reads come from the memtable and table files, never from the store WAL. The store WAL is the only thing the per-entry sync makes durable, and it is read only at a restart, for the witness.
  - The durability of an acknowledged mutation comes from the quorum's synced Raft log. The leader applies an entry only after it is committed, which requires a majority to have flushed it.
- **What the sync does provide:**
  - an exact applied-position witness after a power loss;
  - an immediate fail stop when a WAL sync fails;
  - the premise of ADR 0006 rule 3 that only the last store batch can be damaged;
  - the wording of the [durability contract](../specifications/durable-recovery.md): "after quorum log durability ... and successful local durable application".
- **Proposal** (ADR 0010, for approval):
  - Write store batches without a sync. Keep the store WAL.
  - Sync the store at the points where its files must be durable: the checkpoint capture, the end of a restart replay, an install reload and an orderly close.
  - Acknowledge a mutation after quorum log durability and local application.
  - Amend ADR 0006 rule 3 for an unsynced tail of many batches.
  - The alternative that keeps the contract's wording is group commit: one store sync per run of applied entries, with replies released after it. It is costlier to build and was not measured.

## Measurements

**Probe.** [`StoreSyncThroughputProbe`](../../scripts/research/StoreSyncThroughputProbe.java):
- Starts three in-process voters on one disk with the production Ratis profile, which syncs the Raft log.
- In each round it starts a new group twice: first with the production store (`sync=true`), then with the sync of each voter's store `WriteOptions` turned off by reflection right after the start (`sync=false`). The store WAL stays on in both.
- Each run writes 200 warmup Puts and times 200 Puts one at a time. It then sends 20,000 Puts with 128-byte values, at most 256 in flight, to the leader, and waits until every voter has applied them.
- Run commands:
  - Linux: `gh workflow run research-probe.yml --ref m1-18 -f probe=StoreSyncThroughputProbe -f samples=3 -f puts=20000 -f writers=256 -f value_bytes=128`.
  - macOS: the same class with the arguments `DIR 3 20000 256 128` on the server's compile classpath.

**Linux runner** ([run 50178314456](https://github.com/sefamertkaya/hisardb/actions/runs/50178314456), commit `e27a805`, 2 CPUs, JDK 25.0.5.1). No Put failed.

| Round | Mode | One at a time (ms) | Puts/s, 256 in flight | All voters applied (s) |
| --- | --- | --- | --- | --- |
| 1 | sync | 6.80 | 612 | 32.75 |
| 1 | no sync | 2.68 | 1,493 | 13.41 |
| 2 | sync | 2.68 | 764 | 26.17 |
| 2 | no sync | 1.93 | 1,653 | 12.18 |
| 3 | sync | 2.27 | 805 | 24.87 |
| 3 | no sync | 2.01 | 1,647 | 12.15 |

The followers kept pace in both modes: every voter had applied all entries within 0.08 s of the last acknowledgement.

**macOS** (M2, APFS, JDK 25.0.2, December 17 to 18, 2026):

| Round | Mode | One at a time (ms) | Puts/s, 256 in flight | Failed Puts |
| --- | --- | --- | --- | --- |
| 1 | sync | 22.37 | 42 | 1,574 |
| 1 | no sync | 12.10 | 73 | 378 |
| 2 | sync | 22.26 | 45 | 1,635 |
| 2 | no sync | 23.56 | 67 | 109 |
| 3 | sync | 23.34 | 41 | 1,356 |
| 3 | no sync | 12.58 | 75 | 2,415 |

On macOS a sync is `F_FULLFSYNC`, and the Raft log's own sync bounds both modes. At about 70 Puts per second, 256 in flight wait longer than the 5 s submission timeout, so some Puts failed in both modes. The probe counted those failures but did not classify them, and the rate counts them as done. The macOS rates therefore show the direction only.

**Limits.**
- One runner and one Mac, three rounds each.
- One value size (128 bytes) and one concurrency (256). Three voters share one disk, so each Raft log sync and store sync competes with those of the other two voters. On separate disks the store sync costs a voter only its own device time.
- Each run lasted 12 to 33 s on Linux, without a checkpoint or a compaction of note.
- Group commit, the alternative below, was not measured. Its rate should lie between the two modes.
- The sync mode always ran first in each round, an order bias. The probe did not check the Put results, so a rejection would have counted as a success; none is expected at these rates. About 20,400 small Puts never fill a 64 MB memtable, so the cost of a flush, which syncs the closed WAL files, is not in the unsynced figures.
- **A second limit follows the first.** The point API retains 65,536 retry outcomes per 60 s, about 1,100 mutations per second by that note; the review found about 1,008, because Put timestamps may run up to 5 s ahead and retention reaches 65 s ([async checkpoint note, section 8](2026-12-15-async-checkpoint.md#8-admission-under-sustained-load-the-entry-overhead-and-the-restart-at-the-bound-adr-0009-acceptance-tests-2-and-7)). These runs stayed below it: 20,400 mutations in about 12 s. Without the store sync, sustained small-value writes would meet this bound at about 1,008 per second rather than the 1,500 to 1,650 measured. The sustained gain on this runner is therefore about 1.25 to 1.65 times, not 2.1 to 2.4.

**Restart replay.** It was not re-measured without the sync. It runs the same apply path one entry at a time with no client waiting, so the Linux rates above bound it from below. M1-16 measured the synced replay at 932 to 5,041 entries per second. Without the sync it should approach the cost of RocksDB's write into the memtable and WAL, about 10 to 50 µs per small entry. This is an inference, to be measured in the implementation.

## What depends on the sync per entry

| Dependency | Where | With the store written unsynced |
| --- | --- | --- |
| Durability of an acknowledged mutation | Durability contract, rule 3 | Unchanged in substance. The entry is in a majority of synced Raft logs before any voter applies it, and log purge follows only a durably published base. The contract's wording, "successful local durable application", changes. |
| Restart state | ADR 0006 rule 2 | Unchanged: a restart rebuilds from the base and the log and never serves the old generation. |
| Applied-position witness | ADR 0006 rules 1 to 3 | After a process kill: unchanged, because the page cache keeps the unsynced WAL. After a power loss: the witness falls back to the last store sync, at the latest the last checkpoint capture. Within the failure model the log holds every entry the store applied, because apply follows the log flush. The witness checks for an out-of-model loss of the log. Where storage ignores syncs, a synced witness is no more reliable. |
| Damaged witness WAL | ADR 0006 rule 3 | **Must change.** At a power loss the unsynced suffix of the newest WAL file can hold many batches, persisted in any order. An intact batch can then follow a damaged one legally, and the current rule refuses the start. |
| WAL files other than the newest | ADR 0006 rule 3 | Their claim that "those files were closed and synced before the newest one began" no longer holds without the per-entry sync. RocksDB does not sync a closed WAL file at a memtable switch, only when the next flush runs (`SyncClosedWals`; review, December 18, 2026, from a RocksDB source copy not confirmed as 9.10.0). ADR 0010 decision 4 uses the MANIFEST's synced WAL sizes instead. |
| Fail stop on a store I/O error | ADR 0007 | A write error still fails the apply. A writeback error of the WAL surfaces only at the next store sync. Live reads do not read the WAL, so a stale-read risk of the fsyncgate kind does not follow. Table files written by flushes and compactions are synced by RocksDB as before. |
| Scan capture after durable progress | ADR 0004 decision 3 | Its rationale is that "a failed sync after capture would leave a pin for a marker that may not be durable". A failed store sync now fails the process stop, and the pin ends with it. The marker itself is durable in the Raft log. The decision's wording changes. |
| Checkpoint image | ADR 0003, ADR 0009 | Unchanged. The image is whatever RocksDB's `createCheckpoint` links or copies, the WAL included, and the stage syncs every file it publishes before the pointer switches. |
| The leader's own flush | ADR 0006, "Why this keeps the check's strength" | Unchanged. Still read from the bytecode, not tested. |

## Alternatives

1. **Keep the sync per entry (status quo).** Simplest to keep and changes no document. It costs about half the small-value write rate on the runner. A restart replay of 400,000 entries, the checkpoint trigger, takes minutes at the measured synced rates, and reads wait for it.
2. **Group commit.** Write without a sync. A sync thread syncs the store WAL whenever writes are pending, like the Raft log worker. Apply futures, and with them the replies, complete after the sync that covers their entry.
   - It keeps the contract's wording.
   - Under load, one sync covers many entries.
   - It still needs the rule 3 amendment, because a power loss can cut a group in which pages persisted out of order.
   - It costs a thread, deferred futures and their failure handling, and a second sync per round trip for a single writer.
   - It protects only the witness, so it pays for a guarantee that no reader observes.
3. **Write without a sync; sync at defined points (proposed).** Store batches go to the WAL and the memtable without a sync. The store is synced at the checkpoint capture, the end of a restart replay, an install reload and an orderly close. A mutation is acknowledged after quorum log durability and local application.
   - Smallest code change.
   - Measured gain: 2.1 to 2.4 times on the runner up to the retry-outcome bound.
   - The restart replay becomes CPU-bound.
4. **Turn the store WAL off.** This would also save the WAL writes. The witness would then depend on memtable flushes, and the checkpoint's behavior without a WAL was not examined. Not proposed.
5. **Unsynced replay only, synced live apply.** This shortens the restart without touching the live contract. A replay generation that crashes before it is complete would need to be ignored as a witness: the ledger written before the replay already holds every accepted position. It keeps half the write rate. It is the fallback if the maintainer rejects option 3.

## Verification the implementation needs

Done in M1-18: see [ADR 0010 acceptance results](../adr/0010-state-machine-sync-policy.md#acceptance-results-m1-18-december-18-2026). The repeated probe and the replay at the bound are there; the retry-outcome bound was not reached at 20,000 Puts per run.


- Re-run `PointRecoveryWitnessTest` and the witness probe for the amended rule 3, with an unsynced tail of many batches.
- Power-loss cuts under sustained writes on the disk fault runner. Every cut must restart and converge with the committed history. None may refuse a legal unsynced tail. Corruption before the newest file must still refuse.
- The full M1 crash matrix: the publication, install and restart cuts, the store and log failure tests, and the M1-02 histories.
- Repeat this probe, add the restart replay time at the bound, and confirm the retry-outcome bound as the next limit.
- An independent review of the amended rule 3 and of the changed contract wording.
