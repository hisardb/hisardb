# M1-15: a leader that stays at its replay debt bound

**Question.** A leader whose checkpoints keep failing, or hang, for a reason other than an I/O error rejects Puts at `D_max` and every other proposal at `D_max + G` ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md) decision C). It keeps its role, so the group accepts no write although another voter could. How can the group go on, and when?

**Answer.** Hand the leadership to a voter whose own debt is low, instead of failing the leader stop. Ratis 3.2.1 has the call. It keeps three voters, and it does nothing when no voter is better off, which also answers how to tell a leader's own trouble from the group's. The leader must first hold every proposal for a moment: otherwise a late entry can cost the target the election. Whether HisarDB adopts this is a maintainer decision ([proposal](../adr/0009-checkpoint-off-the-apply-path.md#proposed-amendment-hand-over-the-leadership-at-the-bound-m1-15-december-22-2026)).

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
- **The failure without a request** timed out after 5 s with no leader; the target did win afterwards. It ran beside the full test suite and was not logged. The cause is unknown; slow syncs of the vote are likely.
- In every transfer that moved the leadership, the old leader followed and stayed healthy.

**Limits.** One JVM, small limits and an idle network. No transfer was measured on Linux or across processes. Fail stop was compared by reasoning, not by measurement.

## What it does not solve

- A voter that cannot publish keeps its log as a follower, and nothing bounds it ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md) decision C5). The space levels end that. An operator has to fix the cause, so the voter must report it.
- A leader that is Low on space while the others are not also rejects Puts. The same step would help, but voters hold the same data, so this means volumes of different sizes. Left out.
