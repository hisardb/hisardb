# Common snapshots over several groups: the acquisition experiment (M2-02)

**Date:** December 24, 2026. **Status:** measured. The maintainer selected withheld replies with shared snapshots on December 24, 2026; the design is [ADR 0013](../adr/0013-cross-group-snapshot.md).

## Question

A scan over several groups needs one snapshot of all of them. How often does taking it fail while the groups are written, for each candidate protocol, and what does the protocol cost the other requests? The [specification](../specifications/routing-and-scans.md#cross-group-acquisition-candidates) asked for this before a protocol is chosen.

## Answer in short

- **Double collect** (fail and retry when a key of the scan was written meanwhile) completed all scans at 10 and 100 writes per second to the scanned keys of each of four groups, and all but 2 of 2,941 at 300, if the scans of a coordinator share their snapshots. At 600 per second between none and all of the scans failed within 5 s, depending on the machine and the distance, and under heavy writes **every scan failed**, whatever the number of attempts.
- **Withheld replies** (the groups keep their replies back for the few milliseconds until all of them are pinned), shared in the same way, failed none of 144,464 scans in the same cells. On an overloaded machine it fails scans too. The price is paid by the other requests.
- The first version of withheld replies was **wrong** for two scans at a time. An independent review found the fault, the experiment confirmed it, and a rule that repairs it was tested.

## Protocols

All of them commit one marker in every group, which pins a view, and after **all** answers a second marker in every group. The second round must find the same view, serving generation and leadership term.

| Name | The attempt also fails if | Other requests |
| --- | --- | --- |
| GROUP: validated double collect | any mutation of a group was applied between its two markers | not touched |
| RANGE: the same, but only for the keys of the scan | a mutation of a key inside the scan was applied between them | not touched |
| HOLD: withheld replies | a hold ended before the second marker, or a group holds for another scan ("busy") | from the first marker until the second one, at most 500 ms, the group applies requests but keeps their replies back |
| Shared HOLD, shared RANGE (`SHARED` and `RSHARED` in the output) | as HOLD or RANGE | as HOLD or RANGE. A coordinator takes one snapshot at a time; scans that arrive meanwhile wait and share the next one |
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

- The hold begins in the same apply step as the pin, before a later operation can be answered. One refusal fails the whole attempt.
- Every replica that can answer is covered, not only the leader. If a range of keys ever moves to another group, the second marker must fail before the new owner answers; ranges are fixed today.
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
| [51474388676](https://github.com/hisardb/hisardb/actions/runs/51474388676) | 3 | load without sharing, with writes until the last scan ended; histories |
| [51477662681](https://github.com/hisardb/hisardb/actions/runs/51477662681) | 3 | load with shared snapshots; histories |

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

**With attempts until a deadline of 5 s, and shared snapshots** (three machines, eight scans at a time in one coordinator or spread over two, writes to keys of the scan). Where the machines differ, the cell gives each of them.

| Writes in each of the 4 groups | Coordinator | Shared RANGE, 1 coordinator | Shared RANGE, 2 coordinators | Shared HOLD, both |
| --- | --- | --- | --- | --- |
| 10/s and 100/s | near or 2 ms away | 0 | 0 | 0 |
| 300/s | near | 0 | 0 | 0 |
| 300/s | 2 ms away | 0 | 0, 0, 6.5% | 0 |
| 600/s | near | 0, 89%, 89% | 11%, 100%, 100% | 0 |
| 600/s | 2 ms away | 100% | 100% | 0 |
| closed, about 900 to 2,300/s | near or 2 ms away | 100% | 100% | 0 |

Shared HOLD failed none of 144,464 scans in these cells. Shared RANGE completed 45,251 scans at 10 writes per second, 22,662 at 100 and 2,939 of 2,941 at 300 (225 of them with 2 ms). Scans that share a snapshot fail together, so they are not independent samples: the 6.5% are 2 scans of 31, and the 89% are 8 scans of 9 and come from one or two snapshots.

**Without sharing** (three machines, near coordinator). Eight scans stand for eight coordinators that know nothing of each other.

| Writes in each group | Scans | RANGE | HOLD | MIX |
| --- | --- | --- | --- | --- |
| 10/s and 100/s | 1 or 8 | 0 | 0 | 0 |
| 300/s | 1 | 0 | 0 | 0 |
| 300/s | 8 | 0, 50%, 100% | 0 | 0 |
| 600/s | 1 | 0, 0, 100% | 0 | 0 |
| 600/s | 8 | 100% | 0 | 0 |
| closed | 1 | 100% | 0 | 0 |
| closed | 8 | 100% | 0, 0, 36% | 0 |

With the coordinator 2 ms away, RANGE failed 62 to 100% at 300 writes per second with eight scans, and all at 600 with one or eight; HOLD and MIX failed none.

Cells in which scans fail hold few scans, since each takes 5 s: often 1 per machine with one scan at a time and 8 with eight.

**The 36%** come from one cell in which a group lost its leader: 8 attempts ended because of that, the writers got 157,298 errors, and replies were held for 1.6 s although the limit is 500 ms. The late limit suggests that the whole process stood still for more than a second. Whether HOLD had a part in it is not known. It is the only cell of these two runs with failed requests.

**1,000 writes per second in each group** were tried without sharing only, one scan at a time. One of three machines could not write that much even without scans (375 ms for a median Put), and with RANGE, MIX and shared HOLD the medians reached 370 ms and more on every machine. On an overloaded machine all protocols fail scans: RANGE all, HOLD 0, 2% and 100% on the three machines, and shared HOLD, which is the same protocol with one scan at a time, 17%, 50% and 100%. The difference between the last two is noise. These cells do not tell at which rate a protocol fails.

The double collect behaves as expected for random writes. With `λ` relevant writes per second and a time `W` between the two markers of a group, an attempt fails with a probability of about `1 − exp(−λW)`. For 412 writes per second and 2.3 ms this gives 61%, and 55 to 60% were measured. The load makes `W` longer too, 30 to 40 ms in the closed cells, so more attempts do not help there: a single scan made 120 to 240 attempts in 5 s, and all of them failed. In a real network `W` is at least one round trip, so failures start at lower rates than here.

### How long the snapshot takes

Median / p99 in ms, spans over the machines, near coordinator. Failed scans are not in it.

| Writes in each group | Shared RANGE, 8 scans, 1 coordinator | Shared HOLD, 8 scans, 1 coordinator | Shared RANGE, 2 coordinators | Shared HOLD, 2 coordinators |
| --- | --- | --- | --- | --- |
| 10/s | 4–5 / 13–63 | 6–10 / 22–61 | 6–14 / 25–164 | 8–10 / 105–131 |
| 100/s | 9–10 / 36–201 | 4–6 / 9–133 | 9–16 / 47–104 | 8–10 / 94–180 |
| 300/s | 28–68 / 166–919 | 5–7 / 10–32 | 45–135 / 401–1,476 | 9–10 / 93–162 |
| 600/s | 608–2,620 / 925–2,620 | 6–10 / 16–92 | 1,129 / 2,654 (one machine) | 10–17 / 136–530 |
| closed | none completed | 16–31 / 38–122 | none completed | 25–45 / 272–592 |

With the coordinator 2 ms away and 300 writes per second, shared RANGE took 508 to 1,416 ms at the median and shared HOLD 9 to 10 ms.

**Many coordinators make HOLD slow**, because they refuse each other. With two, 19 to 34% of the attempts near the groups met another scan. With eight that do not know of each other it was 81 to 94%, and a snapshot took 22 to 54 ms at the median and 302 to 678 ms at p99 even with 10 writes per second; RANGE took 8 to 23 ms and 57 to 75 ms there. The good numbers of shared HOLD depend on few coordinators.

### What it costs the others

Median / p99 in ms, spans over the machines, eight scans at a time in one coordinator. The scans follow each other without a pause, which is far more than a normal scan load.

| Writes in each group | Coordinator | Request | no scans | Shared RANGE | Shared HOLD |
| --- | --- | --- | --- | --- | --- |
| 100/s | near | Put | 0.5–0.7 / 2–31 | 1.8–2.2 / 4–158 | 2.1–3.3 / 4–137 |
| | near | Get | 0.4–0.6 / 2–22 | 1.5–1.8 / 4–149 | 1.5–2.8 / 4–138 |
| | 2 ms away | Put | | 1.4–2.0 / 3–163 | 2.7–3.8 / 7–105 |
| | 2 ms away | Get | | 1.2–1.4 / 2–154 | 2.1–3.6 / 7–35 |
| 300/s | near | Put | 1.2–1.5 / 4–15 | 1.8–2.4 / 4–278 | 2.2–3.2 / 11–23 |
| | near | Get | 0.7–1.3 / 2–13 | 1.6–2.1 / 3–66 | 1.8–3.1 / 5–23 |
| | 2 ms away | Put | | 1.7–2.3 / 7–240 | 3.0–4.3 / 9–33 |
| | 2 ms away | Get | | 1.5–1.9 / 3–96 | 4.7–6.2 / 7–32 |
| 600/s | near | Put | 1.8–2.5 / 5–389 | 2.0–3.9 / 9–160 | 2.8–5.2 / 23–545 |
| | near | Get | 1.6–2.0 / 3–200 | 1.9–3.1 / 5–108 | 3.1–4.5 / 7–104 |
| closed | near | Put | 8–13 / 20–52 | 7–12 / 18–86 | 8–12 / 18–53 |
| | near | Get | 8–14 / 32–125 | 8–16 / 23–325 | 8–12 / 32–56 |

- **HOLD adds about 1 ms** to a median Put or Get near the groups, compared with shared RANGE, and 1 to 4 ms with the coordinator 2 ms away. At 10 writes per second it was 1 to 3 ms near the groups. The cost grows with the distance, because a hold lasts at least one round trip. The p99 values scatter too much between the machines for a statement. With two coordinators the median Put at 100 writes per second and 2 ms was 3.0 to 5.6 ms with shared HOLD and 1.7 to 2.0 ms with shared RANGE, and the highest p99 370 and 23 ms.
- **Held replies** waited 1.2 to 3 ms at the median near the groups and 2.5 to 5 ms with 2 ms, up to 600 writes per second in each group; 4 to 9 ms in the closed cells. The longest wait with one coordinator was 318 ms. In the run without sharing single holds reached the limit of 500 ms in the closed cells.
- **Throughput.** In the closed cells the groups wrote 4,197 to 7,283 per second in all without scans, 4,361 to 7,533 with shared HOLD and 3,734 to 7,743 with shared RANGE. That shows no clear difference. On the fastest machine, however, HOLD wrote 17% less than RANGE with two near coordinators and 24% less with one that was 2 ms away; these are single cells.

### Correctness and failures

- **Histories.** Clients write chains of keys across the groups, each write only after the one before was answered or read by another client. A snapshot must hold a prefix of every chain, two snapshots must not contradict each other, and none may be older than one that ended before it began. The first request reached each group after a random time of up to 20 ms, which pulls the pins apart. Four scans at a time, eight machines in three runs:

| Protocol | Snapshots | Broken | Contradictions |
| --- | --- | --- | --- |
| NONE | 33,514 | 11,823 | 430 |
| FREE | 30,568 | 0 | **2,856** |
| RANGE | 3,530 | 0 | 0 |
| HOLD | 2,024 | 0 | 0 |
| MIX | 3,495 | 0 | 0 |
| Shared HOLD, two coordinators (6 machines) | 4,218 | 0 | 0 |
| Shared RANGE, two coordinators (3 machines) | 628 | 0 | 0 |

  No snapshot was older than an earlier one. The check finds both kinds of fault, but it is a test and no proof.
- **A write between the two rounds of every attempt** (three machines, 3 scans each). RANGE completed none of 9 within the deadline, after about 760 attempts per scan. HOLD completed all in the first attempt, MIX all in the fourth.
- **A leader cut off between the rounds** (4 scans on each of 3 machines). RANGE, HOLD and MIX lost one attempt per scan and completed all with the second one, once the group had a new leader. The shared forms were not tested here.
- **The other groups during the cut.** One writer in each of the other three groups wrote outside the keys of the scan. With HOLD each of them waited for the full limit of 500 ms once per cut (12 of 12 on each machine, longest 504 ms). With RANGE and MIX no write took longer than 100 ms; with MIX the cut fell into its RANGE attempts, so a cut during its hold was not measured.
- **Leaks.** No pinned view, no snapshot and no stopped process were left after any test.

## Limits of the experiment

- One process, one disk per machine, no real network. The 2 ms are added to the coordinator's requests only, not between the voters. The three machines differ by up to a factor of two.
- 4 groups. With more groups `W` and the hold grow with the slowest one. Not measured.
- One group that is slow without being cut off makes the other groups of the scan hold their replies for as long, up to the limit. Only the cut was measured.
- All scans that share a snapshot read the same groups. Scans of different groups in one coordinator would wait for each other or need larger snapshots, and they would share failures. Not measured.
- Shared RANGE is measured a little too pessimistically: a waiting scan sits out the whole acquisition, although it could join at the next round of markers. That may reduce failures at 300 to 600 writes per second near the groups. It cannot help where every attempt failed.
- In the run without sharing, load and protocol order can influence each other; the order was rotated, not random.
- Single-group scans were not in the histories, and no leader changed during them.
- The cost of the range check in a server was not measured, because the test made the check.
- Storage that a view keeps was not measured again. M1-03e measured it for one group ([pinned views](2026-12-09-pinned-view-storage.md)). With sharing a view lives until the last scan that uses it has ended.
- MVCC was not built, so there are no numbers for it.

## MVCC with a common read point

Spanner takes snapshots without blocking writes, because it keeps several versions of each value and orders them by timestamps from TrueTime. The price is a clock with a known uncertainty and a commit wait of typically a few milliseconds for each write ([Google's description](https://docs.cloud.google.com/spanner/docs/true-time-external-consistency)). CockroachDB announces "closed" timestamps below which nothing more is written; its follower reads are for reads sufficiently in the past ([design](https://github.com/cockroachdb/cockroach/blob/master/docs/RFCS/20180603_follower_reads.md)).

For HisarDB this means a version in every stored key, retention and removal of old versions, a source of timestamps that respects the real-time order between groups, and a new state format with its recovery. HisarDB has no clock with a known uncertainty, so either writes wait or a reader has to ask every group anyway. This is a change of the storage format and of the write path (inference; nothing of it was tried).

Holding acknowledgements to get one point in time over several volumes is known from storage systems. Search results on it include patents (for example US 9,952,767 and US 9,740,566). Only their search summaries were read, and nobody assessed them legally. The maintainer should have that checked before a release if withheld replies are chosen.

## Comparison

| | Shared RANGE until the deadline | Shared HOLD | MVCC |
| --- | --- | --- | --- |
| Scans while their keys are written | completed nearly all up to 300 writes/s in each group, failed in part at 600/s and always under a closed load | completed all, also under the closed load; on an overloaded machine it fails scans too | expected to complete (not measured) |
| Time to a snapshot | grows with the writes: 5 ms to seconds | 4 to 31 ms at the median near the groups with one coordinator | not measured |
| Cost for writes and reads | none beyond the markers | about 1 ms at the median near the groups, more with distance, and up to the limit when something stands still | a timestamp for each write, perhaps a wait; more storage |
| A slow group | the scan fails or waits | also delays the replies of the scan's other groups, up to the limit (measured: 500 ms once per cut) | delays the read point |
| Many coordinators | slower | they refuse each other, much slower | not affected |
| If it is implemented wrongly | a missed change gives a broken snapshot | a reply that escapes the hold gives a broken snapshot; there are more places to get right | many places |
| Change of the state format | none | none | yes |
| Can be replaced later | yes | yes, clients see no difference | hard to take back |

## Recommendation

**Shared HOLD, with the busy rule and limits.** What decides is the number of writes to the scanned keys during one round of markers. A scan over a wide range meets all writes of its groups, so with double collect the scans of a busy database stop working just when it is busy, and a longer network path makes that happen earlier. HOLD is the only candidate without a new storage format that completed the scans there. It changes neither the state format nor the API, so MVCC stays possible.

The price is a coupling: a scan can delay the replies of every group it reads. These points belong to the decision:

1. A limit for one hold. With 500 ms, one group that loses its leader costs the writers of the scan's other groups up to 500 ms once. The limit is a timer: a process that stands still holds longer. A lower limit costs less and fails more scans on slow machines.
2. A limit for how much of the time a group may hold replies, so that scans cannot slow down all writers. A scan over the limit waits or gets a typed error.
3. A scan inside one group never holds. Its pin counts as a request and is held like one.
4. A rule for coordinators that meet each other: a pause of random length before the next attempt at first, a fixed order if that is not enough. The speed depends on few coordinators.

**The alternative is shared RANGE until the deadline.** It leaves the other requests alone, has fewer places where a mistake breaks a snapshot, and sufficed here up to 300 writes per second to the scanned keys of each group. It is the better choice if scans over several groups may fail while their keys are written heavily, or if delays of writes by scans are not acceptable. With the project's goal of scans as a first-class capability, the first looks like the wrong trade.

**MIX** spares the writers in quiet times and, in this test, during the cut. It needs both mechanisms and took four to seven times as long as HOLD under the closed load with one scan at a time. It can be added later without a change for clients. GROUP has no advantage over RANGE.

Before the protocol counts as done, it needs a review of the argument on the real implementation, a check of every path on which a reply can leave, and histories with failovers and single-group scans.
