# Common snapshots over several groups: the acquisition experiment (M2-02)

**Date:** December 24, 2026. **Status:** measured; the protocol is not selected. The maintainer decides.

## Question

A scan over several groups needs one snapshot of all of them. How often does taking it fail while the groups are written, for each candidate protocol, and what does the protocol cost the other requests? The [specification](../specifications/routing-and-scans.md#cross-group-acquisition-candidates) asked for this before a protocol is chosen.

## Answer in short

- **Double collect** (fail and retry when a key of the scan was written meanwhile) works up to about 100 writes per second in each of four groups. At 300 with eight scans at a time, 20 to 75% of the scans fail within 5 s. Under heavy writes **every scan failed**, whatever the number of attempts.
- **Withheld replies** (the groups keep their replies back for the few milliseconds until all of them are pinned) completed all scans with one coordinator until the machine itself was overloaded. The price is paid by the other requests.
- The first version of withheld replies was **wrong** for two scans at a time. An independent review found the fault, the experiment confirmed it, and a rule that repairs it was tested.

## Protocols

All of them commit one marker in every group, which pins a view, and after **all** answers a second marker in every group. The second round must find the same view, serving generation and leadership term.

| Name | The attempt also fails if | Other requests |
| --- | --- | --- |
| GROUP: validated double collect | any mutation of a group was applied between its two markers | not touched |
| RANGE: the same, but only for the keys of the scan | a mutation of a key inside the scan was applied between them | not touched |
| HOLD: withheld replies | a hold ended before the second marker, or a group holds for another scan ("busy") | from the first marker until the second one, at most 500 ms, the group applies requests but keeps their replies back |
| SHARED: HOLD with one acquisition at a time in each coordinator | as HOLD | as HOLD. Scans that arrive while a snapshot is taken wait and share the next one |
| MIX: up to three RANGE attempts, then HOLD | as RANGE, then as HOLD | not touched by the RANGE attempts |
| FREE: HOLD without the busy rule | a hold ended before the second marker | as HOLD. **Not correct**, see below |
| NONE | never | not touched. It is no candidate: it shows that the check finds broken snapshots |

### Why one scan at a time in each group

HOLD without the busy rule lets two scans return snapshots that contradict each other. Scans S1 and S2 read groups A and B, and X and Y are independent writes:

| Group | Order of the applies |
| --- | --- |
| A | pin of S2, X, pin of S1 |
| B | pin of S1, Y, pin of S2 |

S1 contains X and not Y; S2 contains Y and not X. No order of the two writes explains both. Each scan alone is fine, so a test with one scan at a time does not see it.

With the rule, a group that holds for one scan refuses the first marker of another one. The argument is then:

1. Let `L(S)` be the time of the last pin of a completed scan S. The second markers are sent only after all pins, so every second marker of S is applied after `L(S)`.
2. Take an operation that a group applied between its pin of S and `L(S)`. Its reply left after the second marker of that group, so after `L(S)`. It can be ordered just after `L(S)`, still before its reply. All other operations are ordered at their apply.
3. Holds in one group do not overlap. The next pin in the group comes after the second marker of S and so after `L(S)`. An operation is therefore moved by one scan at most, and the order inside each group stays as it was applied.
4. S, placed at `L(S)`, contains exactly the operations ordered before it. All operations and scans then have one order that respects real time.

A scan that shares an acquisition started before its first marker, so `L(S)` lies inside that scan too.

The argument needs all of the following from an implementation:

- Everything that reveals applied state is held: replies to Put, Delete and Get, answers to retries of an earlier request, errors that depend on the state, new pins of single-group scans, and also status and metrics if a client can see them. Pages of a view that was already handed out reveal nothing new.
- **Holding only the replies for keys inside the scan is not enough**, although it looks like an easy gain. Keys outside of it carry the order between groups for scans of a single group.
- The leader decides in one step whether a hold has ended or its second marker counts, and the second marker commits in the term of the first one.
- A limit that ends a hold makes the scan fail. It never lets the scan go on.

Refusing can starve scans that keep meeting each other. Waiting instead of being refused can deadlock, because two coordinators can each hold what the other one needs; it would need a fixed order of the groups or a rule for who gives way.

## Method

[`CrossGroupSnapshotProbeIT`](../../scripts/research/CrossGroupSnapshotProbeIT.java) runs the real server code: 4 groups with 3 voters each on 3 hosts in one process, real Raft logs and stores. It reads the place of each marker and of each mutation from the ordered apply. The holds and the range check are made in the test. A scan ends with its snapshot: no rows are read.

To run it, copy the file to `server/src/test/java/io/github/hisardb/point/` and run

```bash
mvn -pl server -am clean verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=CrossGroupSnapshotProbeIT -Dhisardb.probe.seconds=5
```

Linux runs (GitHub-hosted, x86-64, JDK 25), on the code of M1-46 before its final review:

| Run | Machines | Used for |
| --- | --- | --- |
| [51447586077](https://github.com/hisardb/hisardb/actions/runs/51447586077), [51449897522](https://github.com/hisardb/hisardb/actions/runs/51449897522) | 2 + 2 | failure with two attempts; first version of the probe |
| [51469036969](https://github.com/hisardb/hisardb/actions/runs/51469036969) | 3 | writers of the other groups while a leader is cut off |
| [51472142341](https://github.com/hisardb/hisardb/actions/runs/51472142341) | 2 | histories with four scans at a time |
| [51472638721](https://github.com/hisardb/hisardb/actions/runs/51472638721) | 3 | failures. Its load cells are **not used**: the writers stopped after 5 s, and RANGE scans that then succeeded counted as completed |
| [51474388676](https://github.com/hisardb/hisardb/actions/runs/51474388676) | 3 | all load cells below, with writes until the last scan ended; histories |

## Results

### How often a scan fails

**With two attempts**, as the specification planned (one scan at a time, four machines). "Closed" means 16 writers per written group that send the next write when the last one is answered.

| Writes | GROUP | RANGE |
| --- | --- | --- |
| none, only in a group outside the scan, or 1/s in each group | 0 | 0 |
| 10/s in each group | 0.6% | 0.9% |
| 100/s in one group of the scan | 3.6% | 3.6% |
| 100/s in each group | 34% | 33% |
| closed, one group of the scan | 99.8% | 99.9% |
| closed, all groups | 100% | 98.8% |
| 100/s in each group, outside the keys of the scan | 34% | 0 |
| closed, all groups, outside the keys of the scan | 99.7% | 0 |

**With attempts until a deadline of 5 s** (three machines, writes to keys of the scan). A range is the span over the machines, where they differ.

| Writes in each of the 4 groups | Scans at a time | RANGE | HOLD | MIX | SHARED |
| --- | --- | --- | --- | --- | --- |
| 10/s and 100/s | 1 or 8 | 0 | 0 | 0 | 0 |
| 300/s | 1 | 0 | 0 | 0 | 0 |
| 300/s | 8 | 20% (0–100%) | 0 | 0 | 0 |
| 600/s | 1 | 6% (0–100%) | 0 | 0 | 0 |
| 600/s | 8 | 100% | 0 | 0 | 0 |
| closed, about 900/s | 1 | 100% | 0 | 0 | 0 |
| closed, about 900/s | 8 | 100% | 2.7% (0–36%) | 0 | 0 |
| 1,000/s, more than the machine can write | 1 | 100% | 1.1% (0–100%) | 17% (7–100%) | 33% (17–100%) |

With the coordinator 2 ms away (round trip), RANGE failed 75% at 300/s with eight scans and 100% at 600/s even with one; HOLD, MIX and SHARED failed none in any of these cells. Eight scans with HOLD stand for eight coordinators that know nothing of each other; SHARED has all eight in one coordinator.

Some of these cells hold few scans, since a failing scan takes 5 s: 3 with one scan at a time and 24 with eight. At 1,000/s, writes without any scan already took 4 to 375 ms at the median, so that row says how the protocols behave on an overloaded machine and not at this rate. SHARED completed 6 of 9 scans there.

The double collect behaves as expected for random writes. With `λ` relevant writes per second and a time `W` between the two markers of a group, an attempt fails with a probability of about `1 − exp(−λW)`. For 412 writes per second and 2.3 ms this gives 61%, and 55 to 60% were measured. The load makes `W` longer too, 30 to 40 ms in the closed cells, so more attempts do not help there: a single scan made 120 to 240 attempts in 5 s, and all of them failed. In a real network `W` is at least one round trip, so failures start at lower rates than here.

### How long the snapshot takes

Median / p99 in ms, spans over the machines. Failed scans are not in it.

| Writes in each group | Scans | RANGE | HOLD | MIX | SHARED |
| --- | --- | --- | --- | --- | --- |
| 10/s | 1 | 4–5 / 12–24 | 4–9 / 20–30 | 4–7 / 18–22 | 4–5 / 11–22 |
| 10/s | 8 | 8–23 / 57–75 | 22–54 / 302–678 | 8–58 / 163–338 | 4–6 / 16–27 |
| 100/s | 1 | 6–9 / 22–64 | 4–5 / 6–12 | 6–11 / 14–30 | 4–5 / 5–13 |
| 100/s | 8 | 32–362 / 158–2,021 | 23–68 / 358–581 | 49–108 / 262–508 | 4–6 / 10–20 |
| 300/s | 1 | 23–158 / 129–708 | 4–7 / 10–17 | 13–23 / 17–89 | 4–10 / 7–21 |
| 300/s | 8 | 70–403 / 3,414–4,389 | 35–113 / 519–993 | 69–129 / 345–774 | 5–12 / 12–33 |
| closed | 1 | none completed | 14–35 / 63–161 | 102–139 / 217–670 | 16–35 / 53–105 |
| closed | 8 | none completed | 86–195 / 697–1,800 | 181–398 / 969–2,012 | 32–56 / 72–155 |

The refusals make HOLD slow with many coordinators: 81 to 94% of its attempts met another scan. Sharing removes that inside one coordinator. In the histories below two coordinators shared the load, and SHARED was refused about two times per snapshot.

### What it costs the others

Median / p99 of a Put in ms, spans over the machines. The scans follow each other without a pause, which is far more than a normal scan load.

| Writes in each group | Scans | no scans | RANGE | HOLD | MIX | SHARED |
| --- | --- | --- | --- | --- | --- | --- |
| 100/s | 1 | 0.5–0.8 / 2–6 | 1.7–2.2 / 4–42 | 2.2–2.9 / 6–12 | 1.8–2.4 / 8–20 | 2.2–2.8 / 8–48 |
| 100/s | 8 | | 4.7–7.8 / 25–150 | 3.8–6.3 / 19–37 | 4.3–8.1 / 22–77 | 2.2–2.9 / 4–14 |
| 300/s | 1 | 1.2–1.9 / 19–177 | 1.8–3.1 / 5–13 | 2.5–3.9 / 12–47 | 1.9–3.3 / 7–51 | 2.4–5.3 / 8–20 |
| 300/s | 8 | | 6.3–11 / 33–46 | 5.8–11 / 42–349 | 6.5–10 / 46–144 | 2.4–5.4 / 14–29 |
| closed | 1 | 8–17 / 35–50 | 8–17 / 40–50 | 8–18 / 41–75 | 8–18 / 45–50 | 8–18 / 45–53 |
| closed | 8 | | 11–20 / 52–61 | 10–18 / 63–1,624 | 10–34 / 52–96 | 8–26 / 47–57 |

- **Held replies.** With SHARED, a near coordinator and up to 300 writes per second in each group, a held reply waited 1.2 to 3.2 ms at the median and at most 99 ms. In the closed cells the median was 4 to 15 ms and the longest 237 ms, and with the coordinator 2 ms away single holds reached the limit of 500 ms.
- **The longest delay.** With HOLD one machine had a stall in the closed cell with eight scans: replies were held for 1.6 s, beyond the limit of 500 ms, writes fell to 702 per second, and 36% of the scans failed. The probe ends holds with a timer in the same overloaded process. The cause was not examined.
- **Throughput.** In the closed cells the groups wrote 3,587 to 4,398 per second in all without scans, 3,252 to 4,677 with one SHARED scan at a time and 2,339 to 4,716 with eight.

### Correctness and failures

- **Histories.** Clients write chains of keys across the groups, each write only after the one before was answered or read by another client. A snapshot must hold a prefix of every chain, two snapshots must not contradict each other, and none may be older than one that ended before it began. The first request reached each group after a random time of up to 20 ms, which pulls the pins apart. Four scans at a time, five machines in two runs:

| Protocol | Snapshots | Broken | Contradictions |
| --- | --- | --- | --- |
| NONE | 21,376 | 7,402 | not counted in the first run |
| FREE | 19,502 | 0 | **1,872** |
| RANGE | 2,293 | 0 | 0 |
| HOLD | 1,322 | 0 | 0 |
| MIX | 2,240 | 0 | 0 |
| SHARED, two coordinators (3 machines) | 2,177 | 0 | 0 |

  No snapshot was older than an earlier one. The check finds both kinds of fault, but it is a test and no proof.
- **A write between the two rounds of every attempt** (three machines, 3 scans each). RANGE completed none of 9 within the deadline, after about 760 attempts per scan. HOLD completed all in the first attempt, MIX all in the fourth.
- **A leader cut off between the rounds** (4 scans on each of 3 machines). Every protocol lost one attempt per scan and completed all with the second one, once the group had a new leader.
- **The other groups during the cut.** One writer in each of the other three groups wrote outside the keys of the scan. With HOLD each of them waited for the full limit of 500 ms once per cut (12 of 12 on each machine, longest 504 ms). With RANGE and MIX no write took longer than 100 ms; with MIX the cut fell into its RANGE attempts, so a cut during its hold was not measured.
- **Leaks.** No pinned view, no snapshot and no stopped process were left after any test.

## Limits of the experiment

- One process, one disk per machine, no real network. The 2 ms are added to the coordinator's requests only, not between the voters. The three machines differ by up to a factor of two.
- 4 groups. With more groups `W` and the hold grow with the slowest one. Not measured.
- One group that is slow without being cut off makes the other groups of the scan hold their replies for as long, up to the limit. Only the cut was measured.
- SHARED was measured with one coordinator under load and with two in the histories. Several busy coordinators behave between SHARED and HOLD.
- Single-group scans were not in the histories, and no leader changed during them.
- The cost of the range check in a server was not measured, because the test made the check.
- Storage that a view keeps was not measured again. M1-03e measured it for one group ([pinned views](2026-12-09-pinned-view-storage.md)). With SHARED a view lives until the last scan that uses it has ended.
- MVCC was not built, so there are no numbers for it.

## MVCC with a common read point

Spanner takes snapshots without blocking writes, because it keeps several versions of each value and orders them by timestamps from TrueTime. The price is a clock with a known uncertainty and a commit wait of typically a few milliseconds for each write ([Google's description](https://docs.cloud.google.com/spanner/docs/true-time-external-consistency)). CockroachDB announces "closed" timestamps below which nothing more is written; its follower reads are for reads sufficiently in the past ([design](https://github.com/cockroachdb/cockroach/blob/master/docs/RFCS/20180603_follower_reads.md)).

For HisarDB this means a version in every stored key, retention and removal of old versions, a source of timestamps that respects the real-time order between groups, and a new state format with its recovery. HisarDB has no clock with a known uncertainty, so either writes wait or a reader has to ask every group anyway. This is a change of the storage format and of the write path (inference; nothing of it was tried).

Holding acknowledgements to get one point in time over several volumes is known from storage systems. Search results on it include patents (for example US 9,952,767 and US 9,740,566). Only their search summaries were read, and nobody assessed them legally. The maintainer should have that checked before a release if withheld replies are chosen.

## Comparison

| | RANGE until the deadline | HOLD with SHARED | MVCC |
| --- | --- | --- | --- |
| Scans under heavy writes to their keys | all failed | completed all, except on an overloaded machine | expected to complete (not measured) |
| Cost for writes and reads | none beyond the markers | their replies wait for the snapshot, 1 to 3 ms at the median up to 300 writes per second in each group, at most the limit | a timestamp for each write, perhaps a wait; more storage |
| A slow group | the scan fails or waits | also delays the replies of the scan's other groups, up to the limit (measured: 500 ms once per cut) | delays the read point |
| If it is implemented wrongly | a missed change gives a broken snapshot | a reply that escapes the hold gives a broken snapshot; there are more places to get right | many places |
| Change of the state format | none | none | yes |
| Can be replaced later | yes | yes, clients see no difference | hard to take back |

## Recommendation

**HOLD with the busy rule and shared acquisition (SHARED), with limits.** It is the only candidate without a new storage format that completed the scans under heavy writes, and it stayed fast with many scans in one coordinator. It changes neither the state format nor the API, so MVCC stays possible.

The price is a coupling: a scan can delay the replies of every group it reads. These points belong to the decision:

1. A limit for one hold. With 500 ms, one group that loses its leader costs the writers of the scan's other groups up to 500 ms once. A lower limit costs less and fails more scans on slow machines.
2. A limit for how much of the time a group may hold replies, so that scans cannot slow down all writers. A scan over the limit waits or gets a typed error.
3. A scan inside one group never holds. Its pin counts as a request and is held like one.
4. A rule for coordinators that meet each other: a pause of random length before the next attempt at first, a fixed order if that is not enough.

**The alternative is RANGE until the deadline.** It leaves the other requests alone and is simpler. It fits if scans over several groups may fail under heavy writes to their keys. With the project's goal of scans as a first-class capability, this looks like the wrong trade.

**MIX** spares the writers in quiet times and, in this test, during the cut. It needs both mechanisms and takes four to seven times as long as HOLD under the closed load with one scan at a time. It can be added later without a change for clients, so it is not needed at the start. GROUP has no advantage over RANGE.

Before the protocol counts as done, it needs a review of the argument on the real implementation, a check of every path on which a reply can leave, and histories with failovers and single-group scans.
