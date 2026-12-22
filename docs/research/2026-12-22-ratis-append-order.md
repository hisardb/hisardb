# Order of a follower's log writes in Ratis 3.2.1 (M1-25)

**Question.** Can a follower's append chain stay failed after one reordered append, as CI [run 50847478956](https://github.com/hisardb/hisardb/actions/runs/50847478956) suggested, and is the order of a follower's log writes safe otherwise? December 22, 2026.

**Answer.** Yes, it can stay failed, and the order is not safe. Three windows were reproduced on the Ratis 3.2.1 class as HisarDB patches it today (M1-05), each with a test that holds one step. The second and third break Raft's safety argument: an acknowledged entry can disappear from the follower, or be acknowledged to an old leader after the follower voted for the next one. They were shown on one follower driven directly. No lost write was observed in a cluster.

## Mechanism

`RaftServerImpl.appendEntriesAsync` checks a request (its term, its previous entry) under the server's monitor and releases the monitor. `appendLog` then registers the request's indexes in `appendLogTermIndices`, and in another step queues the write on `appendLogFuture`, behind the flush of every earlier write. Nothing ties the order of the writes to the order of the checks, and nothing repeats the checks when a write finally runs.

| Window | Interleaving | Result before the fix |
|---|---|---|
| 1. Overtaking | Request A registers its entries. B passes the check of its previous entry on that registration and queues its write before A. | B's write meets a gap and fails. Every later write is chained to the failed future and fails at once, so the follower never appends again until it restarts, and does not fail stop. |
| 2. Old leader's late write | A request of term 1 passed the check. The leader of term 2 has its entry at the same index written and acknowledged. The first request then queues its write. | The late write truncates the acknowledged entry of term 2. After a restart the log holds the entries of term 1. |
| 3. Vote while a write is queued | A write of term 1 waits behind a slow flush. The follower votes in term 2 for a candidate whose log ends where the follower's does. | The write runs after the vote and is acknowledged to the leader of term 1, which may commit an entry that the leader of term 2 lacks. |

Window 1 needs two requests on two threads, which the CI failure had. Window 2 needs a request that stalls between two statements. Window 3 needs a flush that outlasts the minimum election timeout while the old leader's requests stop arriving; slow storage makes it likelier.

## Upstream

* `master` at `756a166e26` (December 19, 2026) has windows 1 and 2, from the source of `AppendEntriesHandler` and `ServerImplUtils.NavigableIndices`: the monitor is released before the registration, the registration and the queuing are separate steps, and a failed future is never replaced. Not run.
* [RATIS-2644](https://issues.apache.org/jira/browse/RATIS-2644) ([commit 5cce7c0](https://github.com/apache/ratis/commit/5cce7c083a), October 21, 2026) closes window 3: after the write the follower compares the term again and answers `NOT_LEADER`. The commit lists of 3.2.2, 3.3.0 and 3.3.1 do not contain it.
* [RATIS-2387](https://issues.apache.org/jira/browse/RATIS-2387) added a setting that turns the chain off. 3.2.1 does not have it, and turning it off acknowledges a resent range before its flush ([M1-05](2026-12-08-ratis-skipped-append.md)).
* A search of the RATIS project on December 22, 2026 for `NavigableIndices` and for reordered or stale appends found no report of windows 1 and 2. They are still in `master` at `040eeeed5a` (December 22, 2026, source only). The [issue draft](2026-12-22-ratis-append-order-jira-draft.md) describes both; it is not filed.

## Alternatives

| Option | Closes | Cost |
|---|---|---|
| Fail stop on a failed chain | Only the stuck follower of window 1 | A restart for a race that corrupts nothing |
| Upgrade Ratis | Nothing: no release has a fix | A baseline change |
| Backport RATIS-2644 alone | Window 3 | Windows 1 and 2 stay |
| **Order the writes under the monitor, check again when they run, and backport RATIS-2644 (accepted)** | All three | A larger patch to a class HisarDB already patches |

The decision is the M1-25 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md).

## How to run

```bash
mvn -pl server -am test -Dtest=RatisAppendAcknowledgementTest -Dsurefire.failIfNoSpecifiedTests=false
```

Each window has one case: `anAppendNeverOvertakesTheOneItReliesOn`, `aStaleLeadersAppendNeverReplacesAnAcknowledgedEntry` and `anAppendQueuedBeforeAVoteIsNotAcknowledgedAfterIt`. Two more cases inject a failed append (`aFailedAppendDoesNotFailTheLaterOnes`, `aResendThatWritesNothingDoesNotEndThePendingTruncation`). `HeldAppendRegistration` holds a request before or after its registration by replacing the follower's index registry through reflection.

## Limits

One follower process on macOS, with requests built by the test instead of a leader. No cluster run interleaves these steps, and how often they happen in service is unknown. A server that becomes leader while an old leader's write is still queued is covered by the same check in the source, and by no test.
