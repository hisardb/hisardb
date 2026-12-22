# A leader whose apply never returns

**Question.** What does the group do when one apply of its leader does not return, for instance because the leader's volume stops answering without an I/O error ([M1-40](../BACKLOG.md))? **Status:** the maintainer approved a fail stop on December 22, 2026, with progress instead of the length of one apply as the criterion; it is implemented ([ADR 0007 amendment](../adr/0007-local-storage-io-errors-fail-stop.md#amendment-a-leader-without-progress-fails-stop-m1-40-december-22-2026)). Found by the independent review of M1-39.

## What happens

[HungApplyProbeIT](../../scripts/research/HungApplyProbeIT.java) holds one Put inside the leader's apply. Copy it to `server/src/test/java/io/github/hisardb/point/` and run `mvn verify -pl server -am -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=HungApplyProbeIT -Dfailsafe.failIfNoSpecifiedTests=false`. On macOS, three voters in one JVM:

- For 93 s, until the probe let the apply go, the same voter led in the same term. Both other voters were healthy and followed it.
- No Put or Get was answered. Each ended at the client's deadline of 8 s, except the held Put itself, which got `DEADLINE_EXCEEDED` from the server after 5 s.
- After the apply returned, the next Put succeeded at once. No acknowledged write is at risk.

By source, nothing ends this: Ratis's leader steps down when it loses contact with a majority, not when it applies nothing; an I/O error would fail stop the voter ([ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md)), but a volume that hangs returns none; and the handover of M1-15 does not start, because requests wait for the apply's lock before they reach the debt bound. `health()` takes the same lock and hangs too. On a follower the same fault stalls that voter only.

## A log write that hangs

A volume that stops answering also stops the Raft log. [HungLogProbeIT](../../scripts/research/HungLogProbeIT.java) holds the leader's next log flush: in 60 s no write was acknowledged, although both followers were healthy, and leader and term stayed the same. Ratis commits at most up to the leader's own flushed index (`RaftLogBase.updateCommitIndex`). So the log belongs to the same fault, and has a clock of its own.

On Linux, `PointLeaderStallDiskFaultIT` suspends the device ([run 51139709298](https://github.com/hisardb/hisardb/actions/runs/51139709298)):

| Suspended | Limit | Another voter led after |
| --- | ---: | ---: |
| Log and store | 5 s | 5.5 s |
| Log | 30 s | 30.4 s |
| Store, at a checkpoint capture | 5 s | 5.5 s |

The stopped process stayed in the kernel until the device answered, and a second process was refused the voter's directory meanwhile. A follower with a suspended device held up nobody and caught up without a restart.

## The longest pause under load

Linux x86-64 runner, 1 MiB values. `AdmissionThroughputProbe` runs three voters in one JVM on one disk for 600 s, with 32 writers and further threads that sync to the same disk. The first runs showed a second fault: **a healthy leader stood still for minutes.**

| 4 GiB store, syncing threads | Longest standstill (apply clock) | Run |
| --- | ---: | --- |
| Before the fix, 8 | 205.8 s | [51139752480](https://github.com/hisardb/hisardb/actions/runs/51139752480) |
| Before the fix, 16 | 455.0 s | [51143434816](https://github.com/hisardb/hisardb/actions/runs/51143434816) |
| Before the fix, 8 | 7.7 s | [51143429387](https://github.com/hisardb/hisardb/actions/runs/51143429387) |
| With the fix, 8 | 4.9, 5.6 and 3.1 s | [51146107652](https://github.com/hisardb/hisardb/actions/runs/51146107652), [51146114035](https://github.com/hisardb/hisardb/actions/runs/51146114035), [51146120903](https://github.com/hisardb/hisardb/actions/runs/51146120903) |
| With the fix, 16 | 6.5 and 4.6 s | [51146126628](https://github.com/hisardb/hisardb/actions/runs/51146126628), [51146132288](https://github.com/hisardb/hisardb/actions/runs/51146132288) |

**Cause.** During the 455 s the leader's updater was inside `Checkpoint.createCheckpoint`, and level 0 of the values held 20 or 21 tables. RocksDB flushes before it links the tables, and waits with that flush until one more table would not slow writes down (from 20 tables on). The capture holds the store's monitor, so nothing is applied or read until a compaction is done.

**The same with one store in its own process** (`ApplyPauseProbe`, 4 GiB, 300 s, a capture after every 205 MiB, entries applied as fast as the store takes them):

| Syncing threads | Longest capture, always taken | Longest capture, put off while it would wait |
| ---: | ---: | ---: |
| 0 | 5.0 s, at 18 tables | 2.4 s |
| 8 | 12.5 s, at 18 tables | 1.2 s |
| 16 | 10.1 s, at 18 tables | 2.4 s |

Every capture above 5 s began at 18 or more tables. The remedy is [ADR 0009 decision A7](../adr/0009-checkpoint-off-the-apply-path.md#a-the-publication-runs-beside-apply). In the cluster the wait is longer because RocksDB gives a process one thread for compactions by default, which the three voters in one JVM share; a voter in its own process has it alone.

**The limit.** The longest standstill that was not this wait is 7.7 s, so 30 s leaves about four times that. Without a capture, one apply took at most 3.5 s although RocksDB had stopped writes again and again ([51140795949](https://github.com/hisardb/hisardb/actions/runs/51140795949), [51140803565](https://github.com/hisardb/hisardb/actions/runs/51140803565), [51140810146](https://github.com/hisardb/hisardb/actions/runs/51140810146)).

**What this does not show.** Stores above 4 GiB, volumes slower than the runner's, and runs above ten minutes were not measured. In five of the eight cluster runs in the table the leadership moved, and the measured leader's clocks end with it. With the fix that is the handover of M1-15, which each of these runs logged: RocksDB cannot keep up with this load, no base is published for 60 s, and the leader refuses writes meanwhile. Two further runs failed while they loaded the store and gave no number (51136656793, 51143422243). A deployment on slower volumes should raise the limit.

## Options considered

1. **Fail stop a leader whose apply runs longer than a limit (proposed).** A thread that needs none of the state machine's locks looks at the start time of the running apply. If this voter leads and one apply has run for 30 s, the voter fails stop, its heartbeats end and the others elect a leader. The committed entry is in the log of a majority, so a restart applies it again. The apply that hangs cannot be interrupted and the waiting requests cannot be answered, so nothing gentler frees them.
   - **Cost:** a leader that is only very slow is restarted. If all volumes are that slow, the leadership moves around, at most once per limit. 30 s is an assumption, to be set against the longest apply measured under load.
   - **To verify:** that the process ends, or at least falls silent, while a thread hangs in the kernel (Linux, a suspended dm device).
2. **Hand the leadership over and stay up.** Gentler, but the waiting requests stay stuck, the stop of new proposals needs the state machine's lock today, and the voter with the hung volume serves nothing anyway.
3. **Leave it to the operator.** A liveness probe that needs no lock could restart the process. There is none before M3, and M1 would close with a known fault that stalls the group for good.

**Decision:** option 1, with the maintainer's criterion. Separately, M1-39 bounds the wait of requests during a stall that ends.

**Evidence limits.** The 93 s and the 60 s were measured with test hooks; the Linux runs suspend a device-mapper device, which is not every way in which a network volume can hang.
