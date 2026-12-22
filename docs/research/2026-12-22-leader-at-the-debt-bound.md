# M1-15: a leader that stays at its replay debt bound

**Question.** A leader whose checkpoints keep failing, or hang, for a reason other than an I/O error rejects Puts at `D_max` and every other proposal at `D_max + G` ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md) decision C). It keeps its role, so the group accepts no write although another voter could. How can the group go on, and when?

**Answer.** Hand the leadership to a voter whose own debt is low, instead of failing the leader stop. Ratis 3.2.1 has the call. It keeps three voters, and it does nothing when no voter is better off, which also answers how to tell a leader's own trouble from the group's. The leader must first hold every proposal for a moment: otherwise a late entry can cost the target the election. Whether HisarDB adopts this is a maintainer decision ([proposal](../adr/0009-checkpoint-off-the-apply-path.md#amendment-hand-over-the-leadership-at-the-bound-m1-15-december-22-2026)).

## What ends the hold today

| Cause of the failing checkpoints | Today |
|---|---|
| I/O error, damaged table, uncertain publication, `Error` | Fail stop at once (ADR 0007, 0008, 0009); another voter leads |
| Out of space | Retried with a spacing of up to 5 minutes; the space levels hold Puts as well (ADR 0006) |
| Any other failure, such as a failed check of content or an invariant | Retried with a spacing of up to 5 minutes, without an end |
| A publication that never returns | Nothing: it stays pending, and no failure is recorded |

The last two hold a group for good. No acknowledged write is at risk.

## Options

| | Fail stop after a timeout | Hand over |
|---|---|---|
| Voters left | Two of three; one more failure stops the group | Three |
| Cause is common to all voters | Each leader in turn stops itself, unless it asks the others first | No target qualifies, so nothing happens |
| After it | A restart replays a log at the bound, and the voter can win an election again with the same cause | The voter follows, votes and holds the data; it can be handed away from again |
| Wrong decision | Loses a voter | An election, below two seconds in every measured case with the hold |
| Needs | Nothing new | A question to the other voters |

A leader could also stop admitting and wait for an election. Ratis starts none while heartbeats succeed.

**Telling the causes apart.** The leader does not need to know the cause. A voter is a better leader if its own debt is well below the bound, since then its checkpoints do work. If the disk is slow for all voters, or all are short of space, none is below it.

## Ratis 3.2.1

Read in `RaftServerImpl.transferLeadershipAsync` and `startLeaderElection`, and in the bytecode of `TransferLeadership`:

- The target must be in the configuration and have the highest priority. HisarDB sets no priorities, so all are equal.
- The leader waits until the target holds its last entry, then asks it to start an election. The target refuses if its log is behind the entry named in the request.
- The target skips the pre-vote and asks for votes in the next term. Votes follow the usual log comparison, so a transfer cannot elect a voter that lacks a committed entry.
- If it does not end in time, the call fails. By then the leader may have stepped down already.

## Measurements

[LeaderHandoverProbeIT](../../scripts/research/LeaderHandoverProbeIT.java) with [its patch](../../scripts/research/LeaderHandoverProbe.patch): three voters in one JVM, `D_max` 3 MiB, `G` 1 MiB, 16 KiB values, on macOS ARM64 (8 cores) on December 22, 2026, partly beside the full test suite. The leader's publications fail or hang from the start. Puts run until the leader has rejected them for three seconds, then the leader is asked to hand over to the voter with the lowest debt. "Success" is Ratis's reply for the named target within 5 s.

| Case | Success | First Put accepted by the new leader |
|---|---|---|
| No request under way | 20 of 21 | 88 ms to 3.7 s |
| Gets under way, nothing held | 20 of 25 | 134 ms to 748 ms when it succeeded |
| Gets under way, proposals held first | 12 of 12 | 155 ms to 1.4 s |

- **The failures with Gets.** The log of two shows the cause. The leader asked the target at entry 393, then appended one more read marker, 394. The other two voters had it and refused their votes. An ordinary election followed. In one case the leadership went to nobody for five seconds, in another the group elected the old leader again. In two cases the third voter won.
- **The failure without a request** timed out after 5 s with no leader; the target did win afterwards. It ran beside the full test suite and was not logged. [Below](#the-handover-that-timed-out) is what stood behind it.
- In every transfer that moved the leadership, the old leader followed and stayed healthy.

**Limits.** One JVM, small limits and an idle network. Fail stop was compared by reasoning, not by measurement.

## The handover that timed out

**Explanation:** the votes took longer than an election. A candidate counts votes for a random 150 to 300 ms (`ELECTION_TIMEOUT_MIN` and `_MAX`). A voter syncs the new term and its vote before it answers, and a leader that steps down does so twice. If the answers of both other voters come later, the candidate starts over in the next term, for which everybody syncs again. The votes that arrive meanwhile are for the old term and count for nothing. This goes on for as long as the syncs stay that slow.

- **Seen in the log of a slow transfer** (1,097 ms, same setup): six syncs of term and vote took 169 to 290 ms. Two rounds ended with no answer; both answers arrived 20 ms to 105 ms after the round, and granted the vote. The third round had one answer after 71 ms and won.
- **Reproduced on demand.** The probe delays every answer to a vote request:

| Delay of each vote | Transfer |
|---|---|
| 100 ms | Succeeds, 558 ms |
| 200 ms | 2 of 2 succeed, 280 and 2,459 ms |
| 250 ms | 2 of 2 succeed, 2,327 and 3,117 ms |
| 280 ms | 1 of 2 succeeds, 2,068 ms; the other timed out after 5 s |
| 350 ms for 1.5 s | Succeeds, 1,555 ms: right after the delay ends |
| 350 ms without an end | `TIMED_OUT(5s)`, "the current leader is null"; the target won once the delay ended |

The last line is the reply of the unexplained case, word for word. That case itself was not logged, so the match shows a sufficient cause, not that no other one exists. It ran beside the full test suite, whose syncs the slow transfer above shows in this range.

**On Linux** the same transfer succeeded in 288 of 288 cases in one JVM ([run 51057953982](https://github.com/hisardb/hisardb/actions/runs/51057953982)): 96 with an idle runner, 96 beside four writers that sync 1 MiB blocks and 96 beside eight busy loops. The longest took 362 ms.

**With every voter in a process of its own** the finished handover succeeded in 240 of 240 cases on Linux ([run 51067217549](https://github.com/hisardb/hisardb/actions/runs/51067217549)), and so did the version before the fixes of its independent review ([run 51063385404](https://github.com/hisardb/hisardb/actions/runs/51063385404)): the same three loads, 60 cases each without a kill, with a kill of the old leader before and after the transfer, and with a kill of the new one. From the first rejected Put, of which 2 s are the configured hold, to the next accepted one took a median of 2.8 to 3.2 s and at most 6.5 s in both. After a kill of the new leader the old one led again in 24 of 60 cases. Every case kept the last acknowledged value of each key and ended with three equal voters. Once, on macOS and before those fixes, a kill of the new leader was followed by 23.7 s without an accepted Put. It did not come back in 28 local and 120 Linux cases, and its cause is not known.

**Consequence.** An election under such syncs fails with or without a handover, but a handover starts one where a leader still serves Gets. The leader therefore asks each voter to measure three durable writes. It stays unless the target and enough voters for a majority, itself included, take less than the longest election timeout, above which no candidate can win. The first version used the shortest one, 150 ms; the independent review objected that slower votes still win, only in more rounds, and the table confirms it. Close to the limit a handover can still time out. This narrows the approved rule 2 and widens nothing.

## What it does not solve

- A voter that cannot publish keeps its log as a follower, and nothing bounds it ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md) decision C5). The space levels end that. An operator has to fix the cause, so the voter must report it.
- A leader that is Low on space while the others are not also rejects Puts. The same step would help, but voters hold the same data, so this means volumes of different sizes. Left out.
