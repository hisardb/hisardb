# Apache Ratis issue draft: a queued append can truncate entries that were committed after its check

Status: **not filed**, on purpose. The maintainer decides once [RATIS-2901](https://issues.apache.org/jira/browse/RATIS-2901) has an answer (December 24, 2026). Evidence: the M1-36 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-a-queued-write-below-the-committed-prefix-m1-36-approved-by-the-maintainer-on-december-22-2026). A search of the RATIS project on December 23, 2026 found no report of it. It is close to the [append order draft](2026-12-22-ratis-append-order-jira-draft.md): file that one first and link the two.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major (a follower's log can contradict its own snapshot; needs a rare order of events)

**Summary:** AppendEntriesHandler checks a request against the committed prefix only on arrival, so an append that waits in the queue can truncate entries a snapshot covered meanwhile

**Affects versions:** 3.2.1 (reproduced on one follower, see below); master at commit 7eba84eb8d (December 23, 2026), by source inspection only, not run. Other releases were not examined.

### Description

`AppendEntriesHandler.checkInconsistentAppendEntries` refuses a request whose first entry lies at or below the commit index or the snapshot (master `AppendEntriesHandler.java:236-249`). It runs once, inside `synchronized (server)`, when the request arrives. The write itself can wait behind an earlier one in `appendLogTermIndices` (`:165-167`). The commit index and the snapshot can move past its entries in that time, and nothing checks them again. `SegmentedRaftLogCache.computeTruncateIndices` compares only the terms, so an entry of another term makes it truncate the log from there, committed entries included.

**The order of events.**

1. A follower holds entry *i* of an earlier term. The leader of term *T* does not have that entry and sends its own entry *i*.
2. The follower accepts the request. Its write waits behind a slow flush.
3. A later leader, which has the earlier entry *i*, commits it without this follower. The follower, still in term *T*, installs a snapshot that covers *i*.
4. The flush ends. The queued write finds another term at *i* and truncates the log from there.

The snapshot and the state machine keep the right history. The follower's log now contradicts them below the snapshot's index, and a restart can refuse to start or replay the wrong entry. With three servers it also takes a leader that loses its own unflushed entry in a crash. A commit without a snapshot does not lead to it, because a follower's commit index moves only over entries that match the current leader's.

### How it was found and reproduced

It was found by reading the source. A unit test on 3.2.1 drives one follower directly: a conflicting entry waits in the queue while the commit index moves past it. The test's leader contradicts itself, in place of the snapshot in step 3. The follower then truncates the committed entries. The test is `aQueuedAppendNeverReplacesEntriesCommittedSinceItsCheck` in [RatisAppendAcknowledgementTest](https://github.com/hisardb/hisardb/blob/main/server/src/test/java/io/github/hisardb/point/RatisAppendAcknowledgementTest.java). **No cluster run has shown the whole order of events above.**

### Suggested fix

When the queued write runs, repeat the check in the same hold of the server's lock in which the entries enter the log: every entry at or below `max(snapshotIndex, lastCommittedIndex)` must be in the log or the snapshot with its term. Otherwise fail this request; the leader sends again. A repeated entry with the same term passes.

This belongs at the place where the append order issue checks the term and the previous entry again. HisarDB carries it for 3.2.1 in [RaftServerImpl.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/RaftServerImpl.patch) (the part marked M1-36).
