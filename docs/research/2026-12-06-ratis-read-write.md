# Ratis 3.2.1 | Read fences and write acknowledgement

December 6, 2026. M0-03a and M0-03b ask when a read may query the local store and when a normal single-key write may report success. Evidence below is static inspection of the released Java classes. No server, network partition or power-loss test ran. The release is a research specimen. [Apache release](https://release-catalog.apache.org/ratis/3.2.1/index.html) · [Artifact identity and environment](2026-12-06-m0-design.md)

## Can Get use the ordinary read path?

| Release path | Observation | Consequence for HisarDB |
| --- | --- | --- |
| `LeaderStateImpl.getReadIndex` → `ReadIndexHeartbeats.addAppendEntriesListener` | In the ready, multi-peer path with leases disabled, an index at or below `ackedCommitIndex` needs no new listener. The caller returns an already-completed future on that branch. | The no-lease flag alone does not establish that a majority confirmed leadership during this request. The trace does not establish that a client received a stale value. |
| `RaftServerImpl.readAsync` → `ReadRequests.waitToAdvance` | The fast path checks the state machine's last applied index. The slow path enqueues a waiter and rechecks progress to cover a racing notification. The queue can wake waiters through the notified index. The subsequent state-machine query receives the request message without the read fence index. | Reporting a correct application watermark on the fast path alone is insufficient. The queued path also needs a contiguous visible prefix. |
| `StateMachineUpdater.applyLog` → `RaftServerImpl.applyLogToStateMachine` | The updater dispatches committed entries in order and advances its own index at dispatch. It attaches a wakeup to each individual future's success. Config/metadata entries notify term/index and can return without an apply future, giving an immediate wakeup. An exceptional data future skips its own success notification. The updater separately logs the exception and absorbs it on its combined-future path. | A later notification can pass an unfinished or failed entry if the adapter allows that gap. Keep data and non-data entries in the same ordered apply path. On a local persistence failure, fence the group before further apply, reads, successful replies or snapshot publication. |

For the initial reference design, submit a fresh read marker through normal consensus for each new logical Get. Capture the value while applying that marker in prefix order. Only return its result after successful application. This uses log space and quorum replication per read. Reconsider the cheaper read-only path when the selected release can establish both current leadership and local visibility for the whole prefix. Exact local scan capture has the same ordering requirement. Process-local cursor handles must stay out of replicated state.

## When can a write report success?

| Release path | Observation | Consequence for HisarDB |
| --- | --- | --- |
| `LeaderStateImpl.updateCommit` → `RaftLogBase.updateCommitIndex` | The majority calculation uses voter match indexes and the leader's flush index. The leader-side commit update is bounded by its local flush progress and checks the term of the candidate entry. | Selecting persistent log storage and a flush policy is part of the durability contract. An append observed in memory provides insufficient evidence. |
| `RaftServerImpl.appendEntriesAsync`, `SegmentedRaftLogWorker.flushIfNecessary`, `BufferedWriteChannel.flush` | The follower success path for appended data follows the append future. In the synchronous segmented-log path, flush reaches `FileChannel.force(false)` before flush progress advances. Unsafe flush has different ordering. | Use persistent segmented logs with memory, unsafe flush and async flush disabled for the initial verification profile. A process kill exercises different assumptions from loss of device power. |
| `StateMachineUpdater.applyLog` → `RaftServerImpl.replyPendingRequest` | For a committed data entry, Ratis invokes serial preparation and then apply. The reply callback builds success on normal completion of the application future and a state-machine error on exceptional completion. | Complete the application's success future only after the ordered, synchronous RocksDB batch has persisted data, dedup outcome and progress. A post-commit storage failure or lost reply leaves the client uncertain. A later commit can never repair a gap simply by advancing the marker. |

## M1 checks

1. With three voters, warm the ordinary read path, isolate the old leader, acknowledge a new value on the majority, then issue an independent Get directly through the old endpoint with redirect and rerouting disabled for that attempt. Success must reflect the acknowledged value or a later write. Test the selected marker path under the same history.
2. Delay data apply at index i, then queue a fenced read and dispatch a data or metadata entry at i+1. Repeat with an exceptional apply at i. Check that the reader cannot observe a partial prefix, the durable marker cannot skip i and snapshots cannot cover the gap. Recover and compare the replayed state with the committed history.
3. Make one follower unavailable, hold the remaining follower's log flush, arm the leader apply latch and submit a write. Check for no success while quorum persistence is outstanding. Release the flush while keeping leader application blocked. Check for no success until releasing the latch and completing the RocksDB batch. After acknowledgement, fail the leader and verify both data and the original retry outcome.

## Reproduce the inspection

Use a JDK with `javap` and the released `ratis-server` and `ratis-server-api` 3.2.1 JARs. The example uses the default Maven cache. Search the disassembly for the methods named above. Use `-v` as well to resolve the callback targets in the bootstrap-method table.

```sh
ratis_repo="$HOME/.m2/repository/org/apache/ratis"
server_jar="$ratis_repo/ratis-server/3.2.1/ratis-server-3.2.1.jar"
api_jar="$ratis_repo/ratis-server-api/3.2.1/ratis-server-api-3.2.1.jar"
for component in LeaderStateImpl ReadIndexHeartbeats ReadRequests 'ReadRequests$ReadIndexQueue' StateMachineUpdater RaftServerImpl
do
  javap -p -c -classpath "$server_jar" "org.apache.ratis.server.impl.$component"
done
javap -p -c -classpath "$server_jar" org.apache.ratis.server.raftlog.RaftLogBase
javap -p -c -classpath "$server_jar" org.apache.ratis.server.raftlog.segmented.SegmentedRaftLogWorker
javap -p -c -classpath "$server_jar" org.apache.ratis.server.raftlog.segmented.BufferedWriteChannel
javap -p -constants -classpath "$api_jar" 'org.apache.ratis.server.RaftServerConfigKeys$Log'
```
