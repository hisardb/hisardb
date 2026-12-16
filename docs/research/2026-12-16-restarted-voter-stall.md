# M1-16: the restarted voter that stopped short of the commit

**Status:** research result, December 16, 2026. Task M1-16 in the [backlog](../BACKLOG.md). The maintainer asked for three incidents to be weighed together without assuming that they share a cause:
- M1-16;
- M1-02d3d, a voter at applied index 0;
- the `PointRestartIT` voter that did not exit after an orderly stop.

The maintainer also asked for an evaluation of RATIS-2523, a heartbeat INCONSISTENCY loop on an idle cluster, and for a check of whether the M1-05 patch covers it. A later successful run is not to be taken as proof of a fix.

## Result

- **M1-16 is a harness timeout, not a stall.**
  - A restarted voter replays its retained log after it reports ready. The replay goes through Ratis apply, and every entry is one synced RocksDB batch.
  - With 128-byte values and a log of about 70,000 entries, the replay took 11 to 72 s on the Linux runner. The test allowed a fixed 60 s.
  - Three of 30 instrumented runs exceeded 60 s. In each, the applied index rose in every 5-second sample until it reached the commit.
  - The failed run's numbers fit this: applied 69,503 at 60 s is about 1,160 entries per second. The runs with logs of the same size replayed at 1,093 to 1,204 entries per second.
  - RATIS-2523 cannot arise in this sequence.
- **M1-02d3d is consistent with the M1-05 defect followed by the RATIS-2523 loop.** That defect is a follower acknowledging an entry it never wrote. The failure ran on unpatched Ratis 3.2.1. The M1-05 patch removes the loop's precondition, and its regression test checks that removal. This explanation is not proven: the run left no logs.
- **The `PointRestartIT` exit hang remains unexplained (M1-17).** It did not recur in 57 runs. Its symptom differs from the other two: the voter had caught up and stopped only at exit. The harness now keeps a thread dump, the Ratis log and the Raft state if it recurs.
- **No common cause.** M1-16 is the replay time, M1-02d3d is the replication defect that ADR 0005 patches, and the third incident's cause is unknown.

## Evidence

### Instrumentation (commits `73204ac`, `9f95a13`, `1849cf2`)

Before this task, child voters logged through SLF4J's no-op provider, so no failure kept a Ratis log. Now:
- A test-only provider (`ChildLogProvider`) prints Ratis and node logs at INFO to each child's console. The test JVM stays silent.
- Each child publishes and prints its Raft state about once a second:
  - role, term and leader;
  - the last entry;
  - the flush, commit, applied, snapshot and start indexes;
  - on a leader, each follower's next and match indexes.
- A stalled voter makes the harness print every voter's state and keep each console and thread dump under `target/child-consoles`, which CI uploads.
- The disk fault workflow can run copies of a selection in parallel (`copies`).
- `PointReplayDebtDiskFaultIT` waits while the applied index moves. It fails if the index stops moving for 30 s, and prints the replay timeline.

### Repeat runs on the Linux runner

| Run | Commit | Selection | Copies | Result |
| --- | --- | --- | --- | --- |
| [49749016894](https://github.com/sefamertkaya/hisardb/actions/runs/49749016894) | `9f95a13` | `PointReplayDebtDiskFaultIT`, `PointCheckpointCrashIT` (19 cases), `PointRestartIT` (5 cases) | 20 | 19 copies passed. Copy 14 failed while filling the log: a Put timed out in consensus (below) |
| [49751708178](https://github.com/sefamertkaya/hisardb/actions/runs/49751708178) | `1849cf2` | `PointReplayDebtDiskFaultIT` | 30 | All passed; replay timelines below |
| [49753596200](https://github.com/sefamertkaya/hisardb/actions/runs/49753596200) | `1849cf2` | `PointCheckpointCrashIT`, `PointRestartIT` | 40 | 37 copies ran and passed (703 and 185 cases). GitHub did not start three jobs: "recent account payments have failed or your spending limit needs to be increased" |

**Replay after the restart at the bound, 128-byte values, 30 runs.**
- In every run the voter restored from no base (`base=-1`): the held publication left nothing published, so the whole log replayed from genesis.
- It reported ready 2.3 to 5.4 s after the restart began.
- It then applied 56,895 to 70,566 entries in 11.3 to 71.7 s, at 932 to 5,041 entries per second.
- The slowest runs:

| Committed | Applied after ready | Rate (entries/s) | Applied at the 60 s mark |
| --- | --- | --- | --- |
| 69,966 | 58.1 s | 1,204 | reached |
| 69,707 | 61.3 s | 1,138 | 68,470 |
| 70,566 | 64.6 s | 1,093 | 65,559 |
| 66,797 | 71.7 s | 932 | 56,695 |

M1-16's failed run had a log of the same size: committed 69,993 and applied 69,503 at 60 s. Its rate, about 1,160 entries per second, lies within the measured 1,093 to 1,204. With 1 MiB values the log holds about 180 entries and replays in 0.5 to 2.9 s.

**Why the replay is slow.** The restart replays the retained log through Ratis apply (`replayThroughIndex`). `RocksPointStore.apply` writes one `WriteBatch` per entry with `WriteOptions.setSync(true)`. The replay therefore runs at the device's sync rate. The same mechanism slowed the start of copy 14's fill:
- 0.9 s before the timed-out Put, the leader had committed index 589 but applied only 164;
- apply had run at about 20 to 50 entries per second on the new loop device;
- 256 Puts were in flight, so a Put queued behind apply for longer than the 5 s submission timeout.

The fill now sends a Put that timed out again with the same mutation ID, as a client does, and prints how many it resent. None did in the 30 later runs.

### RATIS-2523 and the M1-05 patch

[RATIS-2523](https://issues.apache.org/jira/browse/RATIS-2523) is open, affects 3.2.0 to 3.2.2 and has no fix version. Its mechanism, confirmed in the 3.2.1 source:
- A heartbeat carries no entries, so its first index is -1.
- When the follower replies INCONSISTENCY, `LogAppenderBase.getNextIndexForInconsistency` replaces the follower's hint with the leader's `matchIndex + 1` whenever that is larger.
- The leader then keeps sending heartbeats after an entry the follower lacks, until a write sends entries.

The loop's precondition is a leader `matchIndex` above the follower's real last index.
- **In M1-16 the precondition cannot arise.**
  - The new leader builds the restarted voter's follower record after that voter died, with `matchIndex` -1 (`LeaderStateImpl.addSenders`, `FollowerInfoImpl`).
  - `matchIndex` only grows: from SUCCESS replies, or at an install.
  - Under the patch, a SUCCESS reply acknowledges only the durable prefix whose terms match the request (`durableMatchIndex`).
  - Errors while the voter was down leave `matchIndex` unchanged.
  - The measurements above independently show that the voter never stopped.
- **In M1-02d3d it plausibly arose.**
  - That run was on 6 December. The patch went in on 8 December (`3ca2ae5`).
  - The M1-05 probe showed that unpatched 3.2.1 acknowledges entries it never wrote. Earlier, a decoded failure showed this acknowledgement followed by the loop on an idle group ([integration note](2026-12-07-integration-execution.md#a-follower-that-acknowledges-an-entry-it-never-wrote)). That is the loop's precondition.
  - On a new cluster the follower's commit is capped by its flush index, so its applied index stays low. Once writes stop, the loop holds it there.
  - The symptom, a voter at applied 0 on an idle cluster after 60 writes, matches. The run kept no log, so the match is an inference.
- **What the patch covers.**
  - It removes the acknowledgement of unwritten entries, which is the source of a too-high `matchIndex` in normal operation.
  - `RatisAppendAcknowledgementTest` asserts the next heartbeat at the acknowledged index. That heartbeat succeeds with the patch and gets INCONSISTENCY without it.
  - The leader-side rule is unpatched. A follower that loses acknowledged durable entries could still meet the loop: RATIS-2523's own case, a voter restarted with an empty log. Durable entries survive a restart, so that takes lost storage. A voter that lost its log must not rejoin under the same identity in any case. HisarDB has no membership change yet, so this remains a documented risk, not a reachable path in M1.
- **A gap in the patch found by the review.**
  - `overlappingAppendStart` is cleared only when an overlapping append completes normally.
  - An append that fails leaves the follower's commit capped below that append until a restart. Upstream likewise fails every later append once one has failed.
  - An I/O failure of the Raft log fails the HisarDB process stop (ADR 0007), so this cannot leave a live voter stalled. Only a synchronous exception from `log.append` remains, and no such exception is known in these sequences.

### `PointRestartIT`: no exit after an orderly stop

[CI run 49447219745](https://github.com/sefamertkaya/hisardb/actions/runs/49447219745) ran at `3541a43`, the commit that started background publications. In it, a follower restarted over a torn store WAL tail and reached the barrier, then did not exit within 20 s of an orderly stop. It has not recurred: not in later CI runs, and not in 57 Linux copies of the class here.

The source offers two waits that could hold an exit:
- The state machine close waits for a publication thread to end. A cancelled publication stops at its next cancellation check.
- Ratis's updater close waits until apply reaches the commit index it saw at the stop. A store that applies slowly delays this, but in this test the store holds three Puts.

Neither is confirmed; backlog task M1-17 waits for a recurrence, which will now leave a thread dump, the console with Ratis logs and the Raft state of every voter.

## Consequences

- `PointReplayDebtDiskFaultIT` no longer fails a replay that is still progressing. It still fails a voter whose applied index stops for 30 s, or that takes longer than 10 minutes.
- **A restarted voter needs about 60 s to replay 70,000 small entries on the runner, and serves no reads until it has.** The retained log can reach the 400,000-entry trigger, which would mean minutes. Every restart builds a new store generation and replays it from the base and the log. Whether a sync per entry is still needed during that replay is a design question for the restart path (ADR 0006), backlog task M1-18.
- The fill latency of copy 14 is queueing behind synced apply on a new device, not a stall. It adds to M1-14's open risk: the slowest Put came within 0.4 s of the timeout.

## Verification state

- CI passed on `1849cf2` ([run 49751708748](https://github.com/sefamertkaya/hisardb/actions/runs/49751708748)): 9 protocol, 228 unit and 132 integration tests.
- The full disk fault suite on `1849cf2` did not run. GitHub refused to start the jobs of [run 49757447261](https://github.com/sefamertkaya/hisardb/actions/runs/49757447261) and of three copies in run 49753596200 because of the account's billing state. The last full disk fault run was at `dd95a7d` (52 of 53 passed; the failure is M1-16). Since then, the Java changes under `src/main` are the Raft state summary for diagnostics. The test changes add diagnostics and the progress-based wait, and the repeat runs above cover `PointReplayDebtDiskFaultIT`, `PointCheckpointCrashIT` and `PointRestartIT`. M1-16 stays open until the full suite has run.
- An independent read-only source review checked the RATIS-2523 analysis and the patch's coverage (December 16, 2026). It found the `overlappingAppendStart` gap above and no path for the loop in M1-16.
