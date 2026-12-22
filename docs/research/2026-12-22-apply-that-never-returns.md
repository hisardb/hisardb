# A leader whose apply never returns

**Question.** What does the group do when one apply of its leader does not return, for instance because the leader's volume stops answering without an I/O error ([M1-40](../BACKLOG.md))? **Status:** the fault is shown; the remedy is a proposal of December 22, 2026 for the maintainer. Found by the independent review of M1-39.

## What happens

[HungApplyProbeIT](../../scripts/research/HungApplyProbeIT.java) holds one Put inside the leader's apply. Copy it to `server/src/test/java/io/github/hisardb/point/` and run `mvn verify -pl server -am -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=HungApplyProbeIT -Dfailsafe.failIfNoSpecifiedTests=false`. On macOS, three voters in one JVM:

- For 93 s, until the probe let the apply go, the same voter led in the same term. Both other voters were healthy and followed it.
- No Put or Get was answered. Each ended at the client's deadline of 8 s, except the held Put itself, which got `DEADLINE_EXCEEDED` from the server after 5 s.
- After the apply returned, the next Put succeeded at once. No acknowledged write is at risk.

By source, nothing ends this: Ratis's leader steps down when it loses contact with a majority, not when it applies nothing; an I/O error would fail stop the voter ([ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md)), but a volume that hangs returns none; and the handover of M1-15 does not start, because requests wait for the apply's lock before they reach the debt bound. `health()` takes the same lock and hangs too. On a follower the same fault stalls that voter only.

## Options

1. **Fail stop a leader whose apply runs longer than a limit (proposed).** A thread that needs none of the state machine's locks looks at the start time of the running apply. If this voter leads and one apply has run for 30 s, the voter fails stop, its heartbeats end and the others elect a leader. The committed entry is in the log of a majority, so a restart applies it again. The apply that hangs cannot be interrupted and the waiting requests cannot be answered, so nothing gentler frees them.
   - **Cost:** a leader that is only very slow is restarted. If all volumes are that slow, the leadership moves around, at most once per limit. 30 s is an assumption, to be set against the longest apply measured under load.
   - **To verify:** that the process ends, or at least falls silent, while a thread hangs in the kernel (Linux, a suspended dm device).
2. **Hand the leadership over and stay up.** Gentler, but the waiting requests stay stuck, the stop of new proposals needs the state machine's lock today, and the voter with the hung volume serves nothing anyway.
3. **Leave it to the operator.** A liveness probe that needs no lock could restart the process. There is none before M3, and M1 would close with a known fault that stalls the group for good.

**Recommendation:** option 1. It extends ADR 0007 from errors to missing answers, so it needs the maintainer's approval. Separately, M1-39 bounds the wait of requests during a stall that ends.

**Evidence limits.** The apply was held by a test hook, not by a real volume. A volume that hangs also holds the Raft log's syncs; that combination was not tried.
