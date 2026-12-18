# Ratis 3.2.1 started with a snapshot term above the persisted term

**Question (M1-09, December 18, 2026).** A voter rebuilt from a peer's base may start with a snapshot at `(S_t, S_i)` while its persisted Raft term is `T < S_t`. Does Ratis 3.2.1 start, stay Raft-safe and stay live? Two cases: (1) the base lies beyond the log's end, and (2) the base lies inside the log, whose entry at `S_i` has a lower term.

**Method.** A source read of Apache Ratis at tag `ratis-3.2.1` (`ServerState`, `RaftServerImpl`, `VoteContext`, `LeaderElection`, `RaftLogBase`, `SegmentedRaftLog`, `SegmentedRaftLogCache`, `LogSegment`, `StateMachineUpdater`, `RaftStorageMetadataFile`). The HisarDB patch of `RaftServerImpl` ([ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md)) shifts lines but changes none of these paths. Nothing was run. Line numbers are the upstream ones.

## Read in the source

- **Start.** Nothing compares the snapshot term with the current term. `ServerState.initialize` initializes the state machine (140), then loads the term and vote from the metadata file (144-146). The log, `RaftLogBase` and the updater read only the snapshot index (`ServerState` 127, 153-161, 200; `RaftLogBase` 89-92; `StateMachineUpdater` 108-109). If the log ends below the snapshot, the load purges the closed segments (`SegmentedRaftLog` 264-268), not the open one (364-396). No check covers a gap between the snapshot and the first segment (`SegmentedRaftLogCache` 485-494).
- **Elections.** The last entry is the log's last entry, or the snapshot's only when the log is empty (`ServerState` 315-326). Votes compare the candidate's term with the current term (`VoteContext` 75-77) and the last entries (144-150).
- **Appends.** A leader of a term at least `T` is recognized, and the follower persists the new term and clears its vote before it appends (`RaftServerImpl` 1584, 614, 629-630; `ServerState` 216-224). The previous-entry check uses the snapshot's term at `S_i` (`ServerState` 498-508). Truncation happens only above `S_i` (`SegmentedRaftLogCache` 660-693). With an empty log, the next index is `S_i + 1`, which the log accepts (`RaftLogBase` 302-306).
- **Liveness failures.** If the remaining log starts above `S_i + 1`, appends fail on every retry: the entry iterator throws with closed segments left (`SegmentedRaftLogCache` 707-715), and with only an open segment left an assertion fails (`RaftLogBase` 298; `LogSegment` 326 for an open segment kept below the snapshot).
- **No API raises the term** before or right after the start, apart from writing the metadata file that `StateMachine.initialize` can reach through `RaftStorage`.

## Inference

The argument rests on two premises: the snapshot is a committed prefix whose entry at `S_i` has term `S_t`, and the persisted term and vote are genuine, so the voter never acknowledged or voted in a term above `T`.
- **Raft safety holds in both cases.** The quorum that committed `S_i` has terms and last entries of at least `S_t`, and it overlaps every electorate, so the voter cannot win an election it should not. In case 1 the snapshot it reports as its last entry is stricter than its real log. In case 2 it votes as an unmodified server would.
- **Liveness needs an empty log after the snapshot.** Case 1 works only if every segment, the open one included, is removed. Case 2 works only if the remaining log starts exactly at `S_i + 1`. Otherwise the voter can never append.
- **Requiring `S_t <= T` is not needed for safety.**

## Result for ADR 0011

A rebuilt base beyond the log may have a term above the persisted term, if the start retires every log segment, the open one included. A base inside the log whose term disagrees with the local entry is refused: removing the divergent tail is Raft-safe, but it is a change to the log that M1-09 excludes, and it is left to the maintainer. Writing the metadata file is not needed and is not adopted. Not verified here: the leader's next-index stepping (`GrpcLogAppender`, `FollowerInfoImpl`); the implementation's test 8 must observe the catch-up.
