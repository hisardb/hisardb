# Checkpoint cost and the byte trigger threshold (M1-11b)

**Status:** plan and probe, December 15, 2026; measurements pending. The maintainer approved a byte-based checkpoint trigger in principle on December 14, 2026, with the threshold to be proposed after this measurement ([ADR 0003 decision 10](../adr/0003-follower-checkpoint-install.md)). Scope set by the maintainer on December 15: 1, 4 and 16 GiB on macOS; 1 and 4 GiB only on the Linux runner, in about two runs, for disk space and the Actions budget.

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

Pending.
