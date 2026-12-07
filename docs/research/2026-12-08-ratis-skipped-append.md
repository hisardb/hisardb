# Ratis 3.2.1 acknowledges an append it skipped

**Task.** M1-05 in the [backlog](../BACKLOG.md). **Question.** Does a Ratis 3.2.1 follower reply SUCCESS with a `matchIndex` that covers entries it never wrote, as the [parallel execution analysis](2026-12-07-integration-execution.md#a-follower-that-acknowledges-an-entry-it-never-wrote) inferred from the source and one failed run?

**Answer.** Yes. It happens deterministically when a second append request starts at the same index as a request still in flight and carries more entries. The follower waits for the first request, writes nothing of the second, and replies SUCCESS with the last index of the second. Its next heartbeat reply then reports the gap as INCONSISTENCY.

## Method

[RatisSkippedAppendProbe](../../scripts/research/RatisSkippedAppendProbe.java) starts one real Ratis server as a follower in a three-peer group whose other two peers do not run, with 60-second election timeouts so that it stays a follower. The probe plays the leader of term 1 and calls the follower's `appendEntriesAsync` directly, bypassing the gRPC transport. The follower's state machine holds the first log flush (`StateMachine.DataApi.flush`), which keeps request A's append future, and so its registration in the follower's in-flight set, open.

1. Request A carries entries 0 to 2. The probe waits until the flush of A is held.
2. Request B carries entries 0 to 3: the same start index, one entry more.
3. After 200 ms the probe releases the flush and reads both replies and the follower's log.
4. It sends the heartbeat a leader sends next: no entries, previous entry (1, B's `matchIndex`).

A control case sends B only after A has completed.

```
mvn -B -o -q -pl server -am dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
java -cp "$(cat /tmp/cp.txt)" scripts/research/RatisSkippedAppendProbe.java "$(mktemp -d)"
```

The probe exits 0 only if the overlapping case reproduces and the control case is consistent.

## Result

Ratis 3.2.1, Java 25.0.2, macOS ARM64; six of six runs printed the same values:

| Case | Reply to A | Reply to B | Follower log | Next heartbeat |
| --- | --- | --- | --- | --- |
| B while A is in flight | SUCCESS, match 2 | SUCCESS, match 3 | ends at 2, flushed to 2 | INCONSISTENCY, next index 3 |
| B after A completed | SUCCESS, match 2 | SUCCESS, match 3 | ends at 3, flushed to 3 | SUCCESS |

B's reply did not complete while A was held, so the follower made B wait for A's append and then answered for entries it never wrote.

## Mechanism

From the 3.2.1 source (`RaftServerImpl.appendEntriesAsync` and `appendLog`) and bytecode (`ServerImplUtils.NavigableIndices.append`):

* `appendLog` registers each run of same-term entries of a request by its start index. If any run's start index is already registered by a request in flight, `append` restores the earlier registration and returns false, and `appendLog` returns the future of the latest append instead of appending the request's entries.
* The SUCCESS reply sets `matchIndex` to the index of the request's last entry, whatever was appended.

On the leader side (`GrpcLogAppender`, 3.2.1 source), a SUCCESS reply updates the follower's `matchIndex` and next index and calls `LeaderStateImpl.onFollowerSuccessAppendEntries`, which recomputes the commit index as the majority minimum of the followers' match indexes and the leader's own flush index (`LeaderStateImpl.updateCommit`). On an INCONSISTENCY reply to a heartbeat, `LogAppenderBase.getNextIndexForInconsistency` replaces the follower's hint with `matchIndex + 1` when that is larger, so the leader keeps sending heartbeats after the acknowledged index and never resends the missing entry until a new entry is written. This is the loop of the open [RATIS-2523](https://issues.apache.org/jira/browse/RATIS-2523), and the stuck follower of the failed integration run.

## Consequence

A leader counts the acknowledged index toward its commit majority. In a three-voter group with one voter down, an entry held only by the leader can be reported committed if the remaining follower acknowledged it this way, and is lost if the leader then fails before the follower receives it. Clients may have received success for it. This breaks the Raft guarantee that HisarDB's point and recovery contracts rely on. The leader-side counting is read from the source; the probe does not run a leader.

The probe forces the overlap with a held flush. In the cluster, overlaps follow INCONSISTENCY replies that reset the leader's next index while earlier requests to the same follower are still in flight, as in the failed integration run, where the range from 467 was streamed twice 7 ms apart. How often a leader produces such overlaps, and whether a commit can rest on a skipped entry in a full cluster, is not measured.

## Limits

* One follower, driven directly; no leader, no gRPC transport, and no HisarDB state machine.
* macOS ARM64 only. The mechanism is platform independent, but no Linux run is recorded.
* Versions other than 3.2.1 were not run. Earlier source reading found the same deduplication and `matchIndex` in 3.2.2 ([analysis](2026-12-07-integration-execution.md#a-follower-that-acknowledges-an-entry-it-never-wrote)). The newest releases, 3.3.0 and 3.3.1, keep the same rule in `NavigableIndices.alreadyExists` and the same `matchIndex`, behind `raft.server.log.append-entries.compose.enabled`, which defaults to true; with it false, each request goes directly to `RaftLog.append` ([3.3.1 source](https://github.com/apache/ratis/blob/ratis-3.3.1/ratis-server/src/main/java/org/apache/ratis/server/impl/ServerImplUtils.java)). Upgrading alone therefore does not remove the defect.

## Next steps

* Reproduce the loss of a committed entry through the HisarDB node, or show that the reference profile cannot reach it.
* Report the defect upstream with this probe. Posting to the Apache issue tracker is a public action and waits for the maintainer.
* Choose a mitigation. Changing Ratis, its version or replication settings needs maintainer approval. Candidates to evaluate: 3.3.1 with `append-entries.compose.enabled` set to false, after checking that `RaftLog.append` handles overlapping requests correctly without it; a patched 3.2.1 whose reply reports only appended entries; a leader setting that keeps one append in flight per follower, at a throughput cost and without proof that it removes every overlap.
