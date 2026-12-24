# Common snapshots over several groups: the acquisition experiment (M2-02)

**Date:** December 24, 2026. **Status:** measured; the protocol is not selected. The maintainer decides.

## Question

A scan over several groups needs one snapshot of all of them. How often does an attempt to take it fail while the groups are written, for each candidate protocol, and what does the protocol cost the other requests? The [specification](../specifications/routing-and-scans.md#cross-group-acquisition-candidates) asked for this before a protocol is chosen.

## Protocols

All of them commit one marker in every group, which pins a view, and after **all** answers a second marker in every group. The second round must find the same view, serving generation and leadership term.

| Name | The attempt also fails if | Other requests |
| --- | --- | --- |
| GROUP: validated double collect | any mutation of a group was applied between its two markers | not touched |
| RANGE: the same, but only for the keys of the scan | a mutation of a key inside the scan was applied between them | not touched |
| HOLD: withheld replies | a hold ended before the second marker | from the first marker until the second one, at most 500 ms, the group applies requests but keeps their replies back |
| NONE | never | not touched. It is no candidate: it shows that the check finds broken snapshots |

**Why HOLD gives one snapshot.** Nothing that is applied after a pin gets a reply before every group is pinned. Take an operation X that completed before an operation Y started. If the snapshot does not contain X, X was applied after the pin of its group, so its reply left after all pins. Y then started after all pins, and the snapshot does not contain Y either. The snapshot is therefore a state between the first and the last pin that respects the real-time order. Reads count as operations, so Get and the pages of other scans must be held too; a held Put alone is not enough, because another client could read the new value and act on it. The replies to the coordinator's own markers are not held, so two scans cannot wait for each other. If a leader changes, the new one holds nothing, and the second marker fails because the term is another one.

This argument was not reviewed independently or model-checked yet. That belongs to the implementation of the protocol, if it is chosen.

## Method

[`CrossGroupSnapshotProbeIT`](../../scripts/research/CrossGroupSnapshotProbeIT.java) runs the real server code: 4 groups with 3 voters each on 3 hosts in one process, real Raft logs and stores. It reads the place of each marker and of each mutation from the ordered apply. The holds are made in the test, at the point where a reply would leave. A scan has 2 attempts and a deadline of 5 s. Every cell runs for 5 s; the scans follow each other without a pause, which is a heavy scan load.

To run it, copy the file to `server/src/test/java/io/github/hisardb/point/` and run

```bash
mvn -pl server -am clean verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=CrossGroupSnapshotProbeIT -Dhisardb.probe.seconds=5
```

Three Linux runs, the first two with two machines each (GitHub-hosted, x86-64, JDK 25): [51447586077](https://github.com/hisardb/hisardb/actions/runs/51447586077) and, with distance and concurrent scans, [51449897522](https://github.com/hisardb/hisardb/actions/runs/51449897522); the third repeats the failures only. They ran on the code of M1-46 at `a7d4ae3`.

## Results

### How often a scan fails

Share of scans that failed after both attempts, the four machines of the first two runs together. "Closed" means 16 writers per written group that send the next write when the last one is answered, 3,000 to 9,200 writes per second in all.

| Writes | GROUP | RANGE | HOLD |
| --- | --- | --- | --- |
| none, or only in a group outside the scan (closed) | 0 | 0 | 0 |
| all groups, 1/s each | 0 | 0 | 0 |
| all groups, 10/s each | 0.6% | 0.9% | 0 |
| one of the groups, 100/s | 3.6% | 3.6% | 0 |
| all groups, 100/s each | 34% | 33% | 0 |
| one of the groups, closed | 99.8% | 99.9% | 0 |
| all groups, closed | 100% | 98.8% | 0 |
| all groups, 100/s each, but outside the keys of the scan | 34% | 0 | 0 |
| all groups, closed, but outside the keys of the scan | 99.7% | 0 | 0 |

With a coordinator 2 ms away (round trip) and with eight scans at a time (two machines):

| Writes in all groups | RANGE, near, 1 scan | RANGE, near, 8 scans | RANGE, 2 ms, 1 scan | RANGE, 2 ms, 8 scans | HOLD, all four |
| --- | --- | --- | --- | --- | --- |
| 10/s each | 0.4% | 2.2% | 1.3% | 2.5% | 0 |
| 100/s each | 31% | 54% | 56% | 77% | 0 |
| closed | 100% | 99% | 98% | 99% | 0 |

In the load cells no HOLD scan failed, out of 87,619. RANGE failed 10,500 of 68,231 and GROUP 3,858 of 38,267; these totals depend on the mix of cells.

The double collect behaves as expected for random writes. With `λ` relevant writes per second and a time `W` between the two markers of a group, an attempt fails with a probability of about `1 − exp(−λW)`. For 412 writes per second and 2.3 ms this gives 61%, and 55 to 60% were measured. Two consequences:

- More attempts do not help under heavy writes. At 99% per attempt, ten attempts still fail in 90% of the scans.
- Distance makes it worse, since `W` is at least one round trip. In a real network the failures start at lower write rates than here.

### What HOLD costs the others

Medians and 99th percentiles in ms, ranges over the machines, with one scan after the other without a pause.

| Writes in all groups | Protocol | Put p50 | Put p99 | Get p50 | Get p99 |
| --- | --- | --- | --- | --- | --- |
| 100/s each | no scans | 0.5–0.8 | 2.7–5.4 | 0.4–0.6 | 2.2–3.2 |
| | RANGE | 1.6–1.9 | 2.4–151 | 1.4–1.7 | 2.4–6.6 |
| | HOLD | 2.1–2.4 | 4.2–12 | 1.5–2.7 | 4.2–6.0 |
| closed | no scans | 7.1–13 | 15–94 | 7.2–26 | 17–130 |
| | RANGE | 6.1–12 | 14–49 | 6.3–27 | 20–47 |
| | HOLD | 6.7–13 | 27–63 | 5.5–26 | 40–411 |

- A held reply waited 1.4 ms at the median and 4 to 6 ms at p99 with 100 writes per second in each group, and 3.4 to 4.6 ms and 22 to 56 ms under the closed load. The longest wait was 424 ms. No hold reached its limit of 500 ms in these cells.
- With eight scans at a time, holds overlap. At 100 writes per second in each group the median Put took 6.9 to 13 ms instead of 2.6 to 5.3 ms with RANGE, and the median Get 6.7 to 27 ms instead of 2.4 to 26 ms.
- Under the closed load of one group, writes per second were 3,000 to 4,300 with HOLD and 3,300 to 6,000 with RANGE. HOLD completed all its scans meanwhile and RANGE almost none, so this is not the price of the hold alone.
- Taking the snapshot took 4.2 ms at the median in the idle and lightly loaded cells for every protocol, and 14 to 26 ms for HOLD under the closed load.

### Correctness and failures

- **Histories.** Clients write chains of keys across the groups, each write only after the one before was answered or read by another client. A snapshot must hold a prefix of every chain. The first request reached each group after a random time of up to 20 ms, in order to pull the pins apart. NONE returned a broken snapshot in 339 of 875 and 331 of 866 scans, so the check works. GROUP (564 snapshots), RANGE (533) and HOLD (1,550) returned none. In the first run, without the random time, NONE had no broken snapshot either, so that run says nothing about correctness.
- **A write between the two rounds of every attempt** (20 scans). GROUP and RANGE failed all of them after two attempts, as they must. HOLD completed all in the first attempt.
- **A leader cut off between the rounds** (4 scans per protocol and machine, 28 each). The first attempt failed with "restart required", and the second one usually succeeded after 1 to 2 s, once the group had a new leader. One scan of each protocol ran out of its deadline. In the third run ([51469036969](https://github.com/hisardb/hisardb/actions/runs/51469036969), three machines) one writer in each of the other three groups went on writing outside the keys of the scan. GROUP then failed all 12 scans because of these writes. With HOLD each writer waited for the full 500 ms once per cut (12 of 12 on each machine, longest 503 ms), and its other writes were as fast as with RANGE. With RANGE 2 writes of about 31,000 took longer than 100 ms.
- **Leaks.** No pinned view, no snapshot and no stopped process were left after any test.

## Limits of the experiment

- One process, one disk per machine, no real network. The 2 ms are added to the coordinator's requests only, not between the voters.
- 4 groups. With more groups `W` and the hold grow with the slowest one. Not measured.
- One group that is slow without being cut off makes the other groups of the scan hold their replies for as long, up to the limit. Only the cut was measured.
- Storage that a view keeps was not measured again. It does not depend on the protocol, and M1-03e measured it for one group ([pinned views](2026-12-09-pinned-view-storage.md)).
- MVCC was not built, so there are no numbers for it.

## MVCC with a common read point

Spanner takes snapshots without blocking writes, because it keeps several versions of each value and orders them by timestamps from TrueTime. The price is a clock with a known uncertainty and a commit wait of typically a few milliseconds for each write ([Google's description](https://docs.cloud.google.com/spanner/docs/true-time-external-consistency)). CockroachDB announces "closed" timestamps below which nothing more is written; its follower reads are for reads sufficiently in the past ([design](https://github.com/cockroachdb/cockroach/blob/master/docs/RFCS/20180603_follower_reads.md)).

For HisarDB this means a version in every stored key, retention and removal of old versions, a source of timestamps that respects the real-time order between groups, and a new state format with its recovery. HisarDB has no clock with a known uncertainty, so either writes wait or a reader has to ask every group anyway. This is a change of the storage format and of the write path (inference; nothing of it was tried).

Holding acknowledgements to get one point in time over several volumes is known from storage systems. Search results on it include patents (for example US 9,952,767 and US 9,740,566). Only their search summaries were read, and nobody assessed them legally. The maintainer should have that checked before a release if HOLD is chosen.

## Comparison

| | RANGE | HOLD | MVCC |
| --- | --- | --- | --- |
| Scans under heavy writes to their keys | fail almost always | completed all | expected to complete (not measured) |
| Cost for writes and reads | none beyond the markers | their replies wait for the snapshot, 1 to 8 ms at the median here, at most 500 ms | a timestamp for each write, perhaps a wait; more storage |
| A slow group | the scan fails or waits | also delays the replies of the scan's other groups, up to the limit (measured: 500 ms once per cut) | delays the read point |
| Change of the state format | none | none | yes |
| Can be replaced later | yes | yes, clients see no difference | hard to take back |

## Recommendation

**HOLD, with limits.** It is the only candidate without a new storage format that completes scans under heavy writes, and it changes neither the state format nor the API, so MVCC stays possible. RANGE alone does not meet the need for scans as a first-class capability: with 100 writes per second in each of 4 groups a third of the scans fail, and under heavy writes nearly all.

The price is a coupling: a scan can delay the replies of the groups it reads. These points should be part of the decision:

1. A limit for one hold. 500 ms was never needed in the load cells, but the longest wait was 424 ms, so a much lower limit would have failed some scans.
2. A limit for how much of the time a group may hold replies, so that many scans cannot slow down all writers. A scan over the limit waits or gets a typed error.
3. A scan inside one group never holds. It stays as it is.

GROUP has no advantage over RANGE. A mix is possible: a first attempt with RANGE and a second one with HOLD. It would spare the writers in quiet times, but needs both checks, and under load it pays for a first attempt that nearly always fails. It was not measured.

Before HOLD counts as done, it needs an independent review of the argument above and a history check on the real implementation with failovers.
