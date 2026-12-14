# Checkpoint cost and the byte trigger threshold (M1-11b)

**Status:** measured on December 15, 2026; the proposed threshold awaits maintainer approval. The maintainer approved a byte-based checkpoint trigger in principle on December 14, 2026, with the threshold to be proposed after this measurement ([ADR 0003 decision 10](../adr/0003-follower-checkpoint-install.md)). Scope set by the maintainer on December 15: 1, 4 and 16 GiB on macOS; 1 and 4 GiB only on the Linux runner, in about two runs, for disk space and the Actions budget.

**Question.** What does one checkpoint cost as a function of the store size, and which byte threshold, fixed or proportional to the store, keeps that cost, the retained log and the restart within bounds?

## What a checkpoint does, from the code

`RatisPointStateMachine.takeSnapshot` runs `LocalCheckpoints.checkpoint` on the Ratis updater thread (or an install's thread), under the snapshot lock. While it runs, the updater applies nothing, so its whole duration is an apply stall. The steps:

1. `CheckpointStage.stage`: `RocksPointStore.checkpointTo` (a RocksDB checkpoint: flush the memtables, hard-link the table files); `inventory`, which reads and hashes every file with SHA-256; a sync of every file and directory; the manifest; then `verify`, which hashes every file again, opens the checkpoint read-only to read the position marker, and hashes every file a third time.
2. `CheckpointPublisher.publish`: a cheap manifest check, the move into the private image directory, `verify` again (two more hashing passes and one more open), a second sync of every file, and the pointer switch with its syncs.

So one checkpoint reads the whole image five times for SHA-256, syncs every file twice and opens it twice. All of it scales with the store, not with what changed since the last base.

## Method

[CheckpointCostProbe](../../scripts/research/CheckpointCostProbe.java) loads a `RocksPointStore` through `apply` (one synced batch per entry, as the state machine does) with random 1 MiB values under distinct keys, then repeatedly overwrites 5% of the keys and runs the production `stage` and `publish` on it. On each published image it times the parts separately: `verify` (two hashing passes and one open), the open alone, one sync pass, and a RocksDB checkpoint with nothing left to flush. It prints one `SAMPLE` line per checkpoint. On Linux it drops the page cache before the production checkpoint and before a second, cold `verify`.

- macOS: Apple M2, 8 cores, 16 GiB RAM, APFS on the internal SSD, Java 25.0.2; sizes 1024, 4096 and 16384 MiB, three samples each. The 16 GiB store exceeds the RAM, so its reads are mostly cold; the smaller ones are warm.
- Linux: the GitHub Actions ubuntu-24.04 runner through the manual workflow [research-probe.yml](../../.github/workflows/research-probe.yml); sizes 1024 and 4096 MiB, three samples each, warm and cold.

Run commands are in the probe's header. A threshold model then combines the measured cost `C(S)` of a checkpoint of a store of size `S` with a write rate `w` and a threshold `T`: a checkpoint every `T / w` seconds, an apply stall of `C(S)` each time, a retained log of up to `T` (plus what is applied while the checkpoint runs), and a restart that takes up to about 2.2 times the retained log (M1-11a), which ADR 0006 rule 9 asks `R` to cover.

## Results

macOS (M2), store loaded through `apply`, page cache not dropped. Times in seconds; `image` is the published image in GB (10^9 bytes):

| Store | Image | Checkpoint (stage + publish) | RocksDB checkpoint | One SHA-256 pass | Hash rate | Two sync passes |
| --- | --- | --- | --- | --- | --- | --- |
| 1 GiB | 1.13–1.23 | 2.8, 2.9, 3.1 | 0.015 | 0.52–0.57 | 2.0 GiB/s | < 0.01 |
| 4 GiB | 4.51–4.89 | 15.9, 19.9, 17.7 | 0.04 | 2.8–3.0 | 1.5 GiB/s | 0.01 |
| 16 GiB | 17.99–19.12 | 62.4, 57.4, 59.7 | 0.10–0.11 | 11.2–11.5 | 1.5 GiB/s | 0.03 |

Linux runner (GitHub Actions ubuntu-24.04: 2 vCPUs, 7.9 GiB RAM, 12 GB free on an ext4 root mounted `nobarrier,data=writeback`, Temurin 25.0.5), [run 49401764298](https://github.com/sefamertkaya/hisardb/actions/runs/49401764298), page cache dropped before each checkpoint:

| Store | Image | Checkpoint, cold start | RocksDB checkpoint | One warm SHA-256 pass | Two passes, first cold | Two sync passes |
| --- | --- | --- | --- | --- | --- | --- |
| 1 GiB | 1.13–1.23 | 8.5, 8.9, 13.4 | 0.002 | 0.82–0.90 (1.3 GiB/s) | 5.9–6.5 | < 0.01 |
| 4 GiB | 4.51–4.89 | 36.7, 42.0, 42.0 | 0.003 | 3.3–3.6 (1.3 GiB/s) | 24.6–26.7 | < 0.01 |

Loading through `apply` ran at 53 to 85 MiB/s on macOS and 62 to 71 MiB/s on the runner (one synced batch per 1 MiB Put).

## Findings

1. **The cost is linear in the image and almost all hashing.** A checkpoint takes 2.7 to 4.5 s per GiB of image on the M2 and 8.1 to 11.7 s per GiB on the runner when it starts with a cold cache. The RocksDB checkpoint itself takes 2 to 113 ms even at 16 GiB, and the measured syncs stay under 0.1 s. The rest is the five SHA-256 passes, which run on one thread: CPU-bound at 1.3 to 2 GiB/s when the image is cached, and limited by reads otherwise (one cold pass on the runner costs about 5 s per GiB). Since each checkpoint rehashes the whole image, the reads it costs per byte written are `5 × image / T`: 22 times at 1 GiB and 350 times at 16 GiB for a 256 MiB threshold.
2. **The sync costs here are a lower bound.** The runner's root file system is mounted `nobarrier,data=writeback`, and neither platform was measured on a disk with a real cache flush. A production disk adds an unmeasured cost for about 300 files and their directories at 16 GiB, synced twice.
3. **The whole checkpoint is an apply stall.** In Ratis 3.2.1 `StateMachineUpdater` calls `checkAndTakeSnapshot` and through it `StateMachine.takeSnapshot` inline in its apply loop (`javap -c` of `ratis-server-3.2.1.jar`). `RatisPointStateMachine.takeSnapshot` runs the whole checkpoint there, so no committed entry is applied for its duration. The leader keeps committing, but no reply is sent.
4. **Every checkpoint longer than the submission timeout times out the writes it holds.** The node's submission timeout is 5 s (`hisardb.point.submission-timeout-ms`), so a client whose write waits behind a checkpoint gets `DEADLINE_EXCEEDED` with an unknown outcome. That happens on the runner from 1 GiB and on the M2 from about 1.5 GiB. M1-11a's disk fault test had to retry such outcomes on 200 MB images. That they came from checkpoint stalls is an inference, not shown.
5. **Below Normal, checkpoints can run back to back.** ADR 0006 requests a checkpoint every `checkpoint-spacing` (30 s by default) below Normal. A checkpoint takes longer than that from about 8 GiB on the M2 and 3 GiB on the runner, so a volume below Normal would spend almost all its apply time checkpointing.

## Fixed against proportional thresholds

Model: sustained 1 MiB Puts at `w` = 60 MiB/s, image = 1.1 × store, `C` = 3.7 s/GiB (M2) or 9.5 s/GiB (runner, cold), one checkpoint each time `T` bytes are applied. A cycle is `T / w` of applying plus `C` of stall. The script is [checkpoint_cost_model.py](../../scripts/research/checkpoint_cost_model.py).

| Store | Checkpoint `C` (M2 / runner) | `T` = 128 MiB | `T` = 256 MiB | `T` = 448 MiB |
| --- | --- | --- | --- | --- |
| 1 GiB | 4 s / 10 s | 21 / 10 MiB/s | 31 / 17 MiB/s | 39 / 25 MiB/s |
| 4 GiB | 16 s / 42 s | 7 / 2.9 MiB/s | 12.5 / 5.6 MiB/s | 19 / 9.1 MiB/s |
| 16 GiB | 65 s / 167 s | 1.9 / 0.8 MiB/s | 3.7 / 1.5 MiB/s | 6.2 / 2.6 MiB/s |
| 64 GiB | 260 s / 669 s | 0.5 / 0.2 MiB/s | 1.0 / 0.4 MiB/s | 1.7 / 0.7 MiB/s |

The cells are the sustained write rate the model allows (M2 / runner). A burst shorter than `T` sees no checkpoint, but a write that arrives during one waits for all of `C`.

- **A fixed threshold** bounds the retained log to `T` plus what is committed during a checkpoint, and so the restart to about 2.2 `T`, at any store size. Its cost is the throughput above, which falls as 1 / `S` because `C` grows with the store and `T` does not.
- **A proportional threshold** `T` = `f` × `S` keeps the share of time spent checkpointing constant, but the retained log grows with the store. The restart then leaves `R` at 1 GiB default once `f` × `S` exceeds about 465 MiB: `f` must stay below 11% at 4 GiB, 2.8% at 16 GiB and 0.18% at 256 GiB. Keeping `f` fixed would therefore need `R` to grow with the store, that is a disk reservation proportional to the data. Neither form shortens the stall of a single checkpoint, which depends only on `S`.

## Proposal (for maintainer approval)

1. **A fixed byte threshold of 256 MiB of Raft log written since the last published base,** configurable per node, next to the existing 400,000-entry trigger (whichever comes first). A node refuses to start if 2.5 × the threshold exceeds `R`, so that ADR 0006 rule 9 holds by construction. M1-11a bounds the restart cost at 2.2 × and asserts it at 2.5 ×. With the default `R` of 1 GiB that allows up to 409 MiB. 256 MiB leaves room for what is committed while a checkpoint runs. A larger threshold gains at most 1.7× throughput at large stores (448 MiB against 256 MiB) and leaves little margin.
2. **No proportional threshold.** It conflicts with a fixed `R`, which keeps the restart and the disk reservation independent of the data, and it does not make any checkpoint shorter.
3. **A follow-up that the threshold cannot replace, M1-14:** take the checkpoint off the apply path and make its cost follow the change rather than the store. Only RocksDB's own checkpoint needs a frozen store (2 to 113 ms measured). Hashing, syncing and verification could run on the immutable hard-linked image off the updater thread, with the base reported to Ratis once it is published. Table files are immutable, so hashes could be reused for files already in the previous image. This touches ADR 0003 and ADR 0008 (when a base counts as published, fencing of an uncertain publication, purge only after publication), so it needs a design and an adversarial review before code. Until it lands, stores of several GiB under sustained writes see the stalls and timeouts above whatever the threshold.

The acceptance test that M1-11b's backlog entry names, a voter restarted over a log at the threshold that stays within `R` on the disk fault runner, needs the trigger, so it moves to the implementation.

## Limitations

- One machine per platform and three checkpoints per size. Random 1 MiB values are incompressible. Small values give more entries, more index and filter blocks and a different file count per GiB, which was not measured.
- No client load ran during a checkpoint. The stall is measured as the checkpoint's duration and derived from the code path, not observed as write latency under load.
- CPU time was not measured separately. That the warm passes are CPU-bound is inferred from their rate matching single-thread SHA-256 speed.
- The model assumes writes at the full apply rate. How much is committed during a checkpoint is bounded by Ratis's pending-request limits, which this study did not check. The acceptance test measures it.
- The second Linux run the maintainer allowed was not used: the first covered 1 and 4 GiB with a cold and a warm cache. What remains open (real cache flushes, CPU share) the runner cannot show.
