# Apache Ratis issue draft: a stale election can make the server leader of a term it did not win

Status: **filed** by the maintainer on December 21, 2026 as [RATIS-2891](https://issues.apache.org/jira/browse/RATIS-2891); the filed issue is authoritative. Evidence: the M1-23 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-the-election-lock-m1-23-accepted-maintainer-approval-december-21-2026). Found by source inspection during the HisarDB backport of RATIS-2761; not reproduced in a running cluster.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major (two leaders in one term are possible, but only after an election thread stalls for an election timeout between two statements)

**Summary:** LeaderElection calls changeToLeader after releasing the server lock, so a stale election can make the server leader of a newer term

**Affects versions (by source inspection only, not run):** master at commit 756a166e26 (December 19, 2026), which includes RATIS-2761, and 3.2.1. Other releases were not examined.

### Description

`LeaderElection.askForVotes` checks the outcome of an election under the server lock (`synchronized (server.getLock())` on master since RATIS-2761): `shouldRun(electionTerm)` confirms that the election is still running, the server is still a candidate and the current term is still the election's term. On `PASSED` or `SINGLE_MODE_PASSED` it returns `true` (master `LeaderElection.java:481-483`) and releases the lock. `runImpl` then calls `server.changeToLeader()` (`:397-399`), which takes the lock again and asserts only `isCandidate()` (`RaftServerImpl.java:698-699`); it checks neither the term nor which election calls it.

Between the two, with the lock free:

1. Election E1 of server S has won term T and released the lock.
2. A vote request of term T' > T arrives. `requestVote` makes S a follower of T' (`changeToFollower`, which shuts down E1 without waiting for it) and may grant the vote to the requesting candidate C.
3. S's follower timeout fires before a leader of T' reaches it, and `changeToCandidate` starts election E2. E2 increments the term only in its own `askForVotes`, so S is a candidate of term T' for a moment.
4. E1 resumes and calls `changeToLeader`. S is a candidate, so the assertion passes; `changeToLeader` shuts down E2 and makes S leader of T'.

S is now leader of T' without having won it, while C may have won T' with S's vote: two leaders in one term. E1 must stall between the two statements for at least the minimum election timeout (a GC pause, a descheduled thread), so the window is narrow.

### Suggested fix

Become leader inside the outcome check, in the same hold of the lock that checked the term:

```java
case PASSED:
case SINGLE_MODE_PASSED:
  if (phase == Phase.ELECTION) {
    server.changeToLeader();
  }
  return true;
```

and drop the call from `runImpl`. `changeToLeader` is `synchronized` on the same lock and was already called by the election thread, so the thread takes no new lock. An alternative is to pass the election and its term to `changeToLeader` and check both there.

HisarDB carries this change in its patched 3.2.1 `LeaderElection` ([LeaderElection.patch](../../ratis-patch/LeaderElection.patch)). A unit test drives the election adapter over a mocked `RaftServerImpl` and checks, from the call stack, that `changeToLeader` runs inside the outcome check; it cannot interleave the steps above deterministically.
