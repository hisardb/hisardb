# An answer during an install that names an entry the leader has not (M1-41)

**Question.** One of the ten closing disk fault runs on `572ecb7` ended with a voter that never caught up ([run 51168688336](https://github.com/hisardb/hisardb/actions/runs/51168688336), copy 10, `PointInstallStormDiskFaultIT`, seed 556253249, round 6). Why, and what prevents it? **Status:** cause shown by a deterministic test; the fix is an amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md), approved by the maintainer on December 23, 2026.

## What was seen

An old leader with a long uncommitted tail was cut off, then installed the next leader's base and restarted during the install. Afterwards:

| Voter | State |
| --- | --- |
| Leader | log 3566 to 3603, `nextIndex` 3610 and `matchIndex` -1 for the restarted voter |
| Restarted voter | at its base, 3588, with an empty log, hearing heartbeats |
| Third voter | caught up at 3603 |

The leader was to send entry 3610 next, seven past the end of its own log.

## The cause (Ratis 3.2.1)

1. The leader has purged the voter's next entry, so `GrpcLogAppender.shouldNotifyToInstallSnapshot` tells it to install a base. The leader repeats that while `nextIndex` lies below its first entry.
2. While the install runs, the voter refuses every append. `RaftServerImpl.checkInconsistentAppendEntries` then answers with the end of the voter's **own** log as the next index. For an old leader that is the end of its uncommitted tail.
3. The leader stores that index as it is (`LogAppenderBase.getNextIndexForInconsistency`). It is no longer below the leader's first entry, so the notifications stop. If it is also past the leader's last entry, there is nothing to send either.
4. The voter stops, here because its tail contradicts the base, and starts again at the base. It waits for entries after the base. The leader sends heartbeats without a previous entry, because it has none at that index, and the voter accepts them. Nothing corrects the index.

The voter stays behind until the leader's log grows past the wrong index. The other two voters serve meanwhile, but the group no longer survives the loss of one of them. No acknowledged write is lost, and no second leader appears.

Ratis hides the fault in one case. If the leader steps back exactly to its first entry, its appender fails with an exception and starts again with the voter as a new peer, and a new peer is notified until it answers. The first version of the test took that path and passed.

The fault does not come from M1-40: the code is the unmodified part of the 3.2.1 class. The same line stands in 3.3.1 and on the main branch (`AppendEntriesHandler`, commit 8eeec5007c, read on December 23, 2026). A search of the issue tracker on that day found no report of it; RATIS-2523 describes another way into a similar state.

## The reproduction

* `PointInstallTailIT` runs three processes. The old leader is cut off with 400 uncommitted entries and paused, so that the leader's position for it falls behind the purged log. It is then killed while it installs. Without the fix the leader ends with `nextIndex` 447, its log at 182 and the voter at 170, and the test fails after 30 s. With the fix the voter catches up without a further write.
* `RatisAppendAcknowledgementTest.aFollowerThatInstallsABaseNeverNamesAnEntryTheLeaderHasNot` asks one follower directly. Without the fix it answers 10 to a leader whose log is 4 to 6; with it, 3.

## The options

| Option | Result |
| --- | --- |
| **A. The voter answers with an index below the leader's first entry while it installs** (chosen) | The leader keeps notifying until the install ends, also after a restart of the voter. One statement in a class that is already patched |
| B. The leader limits the index to the end of its own log | Also corrects the state after a restart, but the notifications still stop during the install. A seventh patched class |
| C. HisarDB changes the answer on its way, in the gRPC layer | No patch of a class, but a rule of the Raft protocol outside Ratis, and it needs the install state of the division |
| D. HisarDB detects a voter that stays behind and changes the leader | Treats the effect, and costs a leader change for a fault of one answer |

With A the answer is `max(0, min(end of the own log, first entry of the leader - 1))`, where the first entry is the one that the running install was started for. A leader that still holds that entry sends appends from there, and the voter refuses them until the install ends, as before. The voter's own reminder (M1-32) then ends the install. If such a leader starts only one or two entries lower, its appender can fail and start again, and Ratis refuses its notification with an exception, because the running install names a later first entry. That repeats, with the pause between retries, until the reminder ends the install or the attempt ends with the change of term. The old answer allowed the same at another index.

**Cost.** The leader notifies about 130 times a second while a voter installs (measured on macOS, one voter held for 3 s), and logs each one. That is the rate Ratis already has for a voter whose log ends below the leader's first entry, the usual case of an install. RATIS-2657 asks for a pause between them.

## Review

An independent review (December 23, 2026) went through the leader's and the follower's source for a new stall, a failed assertion or an early acknowledgement and found none. The entry before the leader's first one is committed, so every later leader has it, and no other answer puts `nextIndex` past the end of the leader's log. A voter that runs the unpatched class can still send the old answer.

## Evidence limits

The storm's failure and the test end in the same state. That the storm took the same path is inferred from that state; its voters' logs were not read.
