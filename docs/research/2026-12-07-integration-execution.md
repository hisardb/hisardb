# Integration test execution (M1-TEST)

**Question.** Is test execution time worth optimizing before M1-03c, and which changes reduce it without removing a test, an assertion, a crash point or a platform?

**Answer.** Two narrow changes are worth making now and both are in place: a test fixture no longer waits out a 120-second timeout, and a push that changes only documentation starts no CI run. Splitting CI across runners, running integration classes concurrently and reducing child JVM startup are deferred, with the conditions for revisiting them listed under [Deferred](#deferred).

## Workload and baseline

The comparison runs the Java 25 reactor from a clean build with a populated Maven dependency cache. The server exercises real three-voter Raft groups, synchronous RocksDB writes, network partitions, checkpoint installation, child-process kills and recovery. Test duration includes waiting for these events. The metric is Maven's elapsed time for the entire reactor. Individual class durations identify bottlenecks.

| Serial reference | Clean verify | Install crash (17 cases) | Checkpoint crash (9) | Install restart (3) |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, Homebrew JDK 25.0.2, Maven 3.9.12, M1-03b | 22:13 | 382.3 s | 180.4 s | 164.5 s |
| Same local suite after the common-pool test fix | 22:10 | 384.5 s | 184.8 s | 164.2 s |
| Ubuntu 24.04 x86-64, Temurin 25, commit 75dd271 | 18:50 | 421.6 s | 162.1 s | 135.6 s |
| Same Linux suite, docs-only commit 376a326 | 21:43 | 488.8 s | 214.9 s | 146.9 s |

The reports contain 9 protocol unit tests, 133 server unit tests and 76 integration cases in 18 classes. Every baseline passed. Linux runs use hosted machines, and timing varies with elections, I/O and runner load: the same code took 1,106 s and 1,269 s in Failsafe on two runs ([run 47883165755](https://github.com/hisardb/hisardb/actions/runs/47883165755), [run 47887114661](https://github.com/hisardb/hisardb/actions/runs/47887114661)).

## Where the time goes

* **Integration tests are the whole cost.** In run 47887114661, compilation and both unit suites finished 37 s after the build started, and Failsafe ran for 21 minutes 9 seconds. The two crash classes, which kill child voter JVMs at every publication cut and install step, took 704 s of the 1,267 s of integration time; no other class took more than 147 s.
* **One case waited out a timeout.** `PointInstallRestartIT.aFollowerStoppedAfterTheAnswerAndBeforeTheReloadRestartsFromTheInstalledBase` took 125.9 s on Linux and about 124 s locally. Its install hook parked the updater thread at the `RELOADING` step with `release.await(120, SECONDS)`, and the test then closed the node. Ratis joins its updater without interrupting it, so the close waited until the 120-second await expired; the reload then ran and the close finished. About 120 s of the case, and about 10% of the integration phase, was this wait.
* **Fixed sleeps are small and deliberate.** The remaining fixed sleeps check that something does not happen (for example that a fenced node accepts no write) and total about 20 s.
* **The suite grows by fault matrix.** A clean CI run took 2 minutes on December 6 at 16:08 UTC and 16 to 22 minutes from December 7 on. The jumps follow the commits that added the crash-cut and install-kill matrices, not slower code. M1-03d and M1-04 will add failure histories of the same kind.
* **Most CI runs re-verified unchanged code.** Between December 6, 16:08 and December 7, 18:08 UTC, the workflow ran 55 times for about 551 minutes from creation to completion. 33 of those runs (about 361 minutes) were for commits that changed only Markdown files or files under `docs/`, mostly the documentation commit that records the previous commit's CI run. A further 9 commits ran twice, once on their short-lived branch and once after the fast-forward to `main`. The repository is private and branch protection reports that it needs GitHub Pro, so the account is on GitHub Free, which [includes $12 of compute a month](https://docs.github.com/en/billing/concepts/product-billing/github-actions), about 2,000 minutes on the standard Linux runner at $0.006 a minute. Without a payment method, usage is blocked once the allowance is spent. The account's actual usage could not be read: the billing API needs a token scope this session does not have.

## Changes made

### Release the install-restart hook when the node starts closing

The fixture now installs the step hook after the leader has purged past the isolated follower, waits on the release latch without a timeout, and starts the follower's close on its own virtual thread. At `RELOADING` the test waits until the state machine reports that orderly close has begun (a new read-only accessor under the state-machine monitor), then releases the updater so Ratis can join it. At `PUBLISHED` the orderly close interrupts the install worker before it answers Ratis, as before. The close must finish within 90 s, and a `finally` releases the latch on every exit, so a regression fails the test instead of hanging it.

What the case covers is unchanged. In the old version the reload also ran during the orderly close, after the 120-second await expired, and the restart then found the installed base. The test name says the follower stops before the reload, but an orderly close cannot stop an updater that Ratis will not interrupt; the history it actually checks is an orderly close that overlaps the reload. A follower killed before the reload is covered by the SIGKILL kill point at `RELOADING` in `PointInstallCrashIT`, whose kill points include every `FollowerInstall.Step`. The restart, log position, later writes and column-family comparisons are the same. The accessor is test support: it reads the flag that `beginOrderlyClose` sets and changes no behavior. The `RELOADING` hook runs outside the state-machine monitor, so the accessor cannot block on the thread it waits for.

### Skip CI for documentation-only pushes

The workflow's `push` and `pull_request` triggers ignore `docs/**` and `**.md`. GitHub skips a run only when every changed file matches an ignore pattern ([workflow syntax](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onpushpull_requestpull_request_targetpathspaths-ignore)), so any change to code, build files, scripts or the workflow itself still runs the full build. No build step reads a Markdown file: no `pom.xml` refers to `docs/` or to a Markdown file, and the only non-Markdown files under `docs/` are empty `.gitkeep` placeholders. A skipped workflow leaves a required check pending, which would block merging, but the repository has no required checks on its plan. The cheat sheet documents `**.js` as matching every `.js` file at any depth; that `**.md` also matches a root file such as `AGENTS.md` is inferred from it and is checked by the first documentation-only push after this change.

A documentation-only commit therefore has no run of its own. The run for the latest commit that changed other files verifies the same code and build, which [java-build.md](../development/java-build.md#continuous-integration) and the CI rule in `AGENTS.md` now state.

## Deferred

* **CI shards on two runners.** A matrix that runs the two crash classes on one runner and every other integration class on a second would shorten the CI critical path from about 22 to about 13 minutes, estimated from the class durations above, for about one extra minute of build and unit tests per run plus an aggregate job. Failsafe 3.5.5 exposes `failsafe.includes` and `failsafe.excludes` as user properties, so the selection works as designed in the first candidate, which was never run in CI. It is deferred because CI is not the gate today: every change is verified locally first, so CI latency delays only the recording of Linux evidence, while the binding constraint is the monthly compute allowance, which a split increases slightly. Revisit when the integration phase exceeds the 30-minute job timeout's comfortable margin (about 25 minutes), or when the maintainer chooses a paid plan or a public repository.
* **Concurrent integration classes in one host.** A local experiment with Failsafe 3.5.5, two reusable forks and alphabetical class order failed during the third repetition of the checkpoint purge crash: a Put returned UNAVAILABLE during the initial 800 writes, before the requested kill. The cause is unresolved. The fault tests depend on election and lease timing, and two co-located crash classes run up to six child voters, so overlap changes what the tests exercise. JUnit parallel execution in one JVM would also require an isolation audit of process-wide Ratis instrumentation and native state ([JUnit parallel execution](https://docs.junit.org/6.0.3/writing-tests/parallel-execution.html)). Not adopted; the experiment added no retry.
* **Concurrent integration classes in one host, re-examined.** See [Parallel execution failures](#parallel-execution-failures): the original failure is explained by a harness assumption that contention exposes, and a second failure found while reproducing it is a replication defect in Ratis 3.2.1. Local parallel execution waits for both.
* **Child JVM startup.** The crash classes start a new voter JVM for every kill and restart. Class-data sharing could shorten each start, but the saving is unmeasured and adds build machinery. Measure first if the crash matrices grow.
* **Duplicate branch and `main` runs.** Before the path filter, a fast-forward to `main` reran the commit that its branch had already verified. With the filter, the one observed fast-forward started no run (see [Verification](#verification)); the mechanism is unconfirmed. If it holds, these runs are gone. If it changes, skipping a `main` run for a commit already verified on a branch is a separate decision about how verified work reaches `main`, left to the maintainer.
* **Fewer or shorter fault cases.** Not considered: the crash cases are the evidence for the M1-02 recovery and installation tasks, and removing a cut or a step removes a crash window from verification.

## Verification

Local: `mvn -B -ntp -o clean verify` on the macOS ARM64 host above with the fixture change passed in 20:13, against 22:10 and 22:13 for the serial baselines. The install-restart class took 46.1 s instead of 164.2 s; the install crash class (383.2 s) and the checkpoint crash class (185.6 s) are unchanged within noise. All 9 protocol, 133 server unit and 76 integration cases passed with no failure, error or skip.

Inventory: the comparison script checks class, method and parameterized invocation with multiplicity and rejects failures, errors, skips and reported flakes. Each argument names a Surefire or Failsafe report directory; the baseline is the report artifact of run 47887114661. Against it, the local reports matched 76 integration cases in 18 classes, 133 server unit cases in 15 classes and 9 protocol cases.

```sh
python3 scripts/research/compare_test_reports.py "$baseline" "$candidate"
```

Linux: [run 47898768692](https://github.com/hisardb/hisardb/actions/runs/47898768692) for commit 4afaac0 passed in 19:50 on Ubuntu 24.04 x86-64, against 18:50 and 21:43 for the baselines. The install-restart class took 17.8 s instead of 146.9 s; the crash classes took 499.6 s and 207.8 s, within the runner's variation. Its reports matched the baseline's 76 integration, 133 server unit and 9 protocol cases with the script above. After that run, `main` was fast-forwarded to 4afaac0 and pushed, and then 4c74b28, which changes only `docs/`, was pushed on its own. Neither push started a CI run within six minutes; the repository's dependency-submission workflow ran for both, so both pushes reached GitHub. The skip of 4c74b28 is the intended documentation-only skip. The skip of 4afaac0 was not predicted: GitHub's documentation describes a two-dot diff between the pushed head and the previous head for an existing branch, which here includes server code. The likely cause is that every pushed commit was already in the repository from the branch push, so the filter saw no new changed file, but this is unverified. Before the filter, a fast-forward reran the same commit on `main` (9 of 55 runs). Consequences: the branch run is the Linux evidence for a fast-forwarded commit, found with `gh run list --workflow CI --json headSha,databaseId` by its full SHA, and a commit must not reach `main` unless its run on the branch succeeded. That `**.md` matches a root Markdown file is still inferred, not observed.

## Parallel execution failures

**Question.** Is the UNAVAILABLE failure of the two-fork experiment a product defect, a harness assumption or a natural result of resource contention, and is local parallel execution viable?

**Method.** [parallel_it_probe.sh](../../scripts/research/parallel_it_probe.sh) runs chosen integration classes in Failsafe forks and keeps every JUnit temporary directory, including voter data and child consoles. The build has no SLF4J binding, so Ratis normally logs nothing; the script adds a research-only provider ([StderrProvider](../../scripts/research/stderr-slf4j/src/research/log/StderrProvider.java)) to the test classpath, which prints Ratis's role changes and its JVM pause monitor (threshold 300 ms). [raft_events.py](../../scripts/research/raft_events.py) summarizes role changes and pauses, and [load.py](../../scripts/research/load.py) adds controlled CPU or fsync load. All runs used the macOS ARM64 host above (8 cores, 16 GB); the first runs were on battery, the later ones on AC power.

| Configuration | Runs | Result | Pauses of 300 ms or more |
| --- | ---: | --- | --- |
| The first experiment above, every integration class in two forks (battery) | 1 | UNAVAILABLE in the purge crash setup | not logged |
| Checkpoint crash and the four classes that overlapped it, two forks | 8 | all passed | none |
| Checkpoint and install crash classes, two forks | 4 | all passed | none |
| Purge crash case alone under 16 CPU spinners | 1 | passed | none |
| Purge crash case alone under 4 fsync loops (slowest fsync 1.47 s) | 1 | passed, with three mid-test leader changes | 0.30 to 0.91 s on every voter |
| Every integration class in two forks (AC) | 3 | 2 passed in 11:09 and 11:14; 1 failed in the install crash class | none |

A further CPU-load run is excluded: the laptop entered low-power sleep at 1% battery during it, which every voter reported as an 18-second pause.

### The original UNAVAILABLE

The failure happened 13 s into the third purge case, while it wrote its first 800 values, just after the install crash class started three voter JVMs in the other fork. The only path to that status is `RatisPointNode.classify`, which maps Ratis's NotLeader, LeaderNotReady, LeaderSteppingDown, ServerNotReady, AlreadyClosed, ResourceUnavailable, NotReplicated and TimeoutIO exceptions to `UnavailableException`. `awaitLeader` returns only after a committed read succeeds, so the leader was serving before the writes began; the writes are sequential, so pending-request limits do not apply. What remains is a leadership change or a commit timeout during the writes. The point API specifies UNAVAILABLE for "role change or transient quorum failure" and tells the client to retarget ([point API](../specifications/point-api.md)).

The fsync-load run shows the mechanism with logs. All three voters reported the same 0.59 to 0.72 s pause "in JVM or host machine" with 5 to 6 ms of GC, followers passed their 150 to 300 ms election timeout, and leaders stepped down with LOST_MAJORITY_HEARTBEATS and answered pending requests with NotLeader. The case passed only because the leader changes came before `awaitLeader` finished; the same change during the writes produces the observed failure. CPU oversubscription alone (16 spinners on 8 cores) produced no pause and no failure, and twelve two-fork runs of the crash classes produced neither. The first experiment left no logs, so its exact cause is inferred, not observed.

Classification:

* **Harness assumption (direct cause).** `PointCheckpointCrashIT.write` sends every setup write to one voter with no retarget, so any leader change during setup fails a test that is not about leadership. The product's answer is the specified one.
* **Contention (trigger).** I/O contention on one disk stalls every voter for longer than Ratis's default election timeout. CPU contention at the tested level does not.
* **Product configuration (open question, not a defect).** The voters run Ratis's default timing (election timeout 150 to 300 ms, request timeout 3 s; no override in the code), so a sub-second host stall becomes a leader change. Raft safety does not depend on these values, but availability under disk stalls does, and no decision records them.

### A follower that acknowledges an entry it never wrote

The failed full-suite run is a different and more serious failure. In `PointInstallCrashIT.aLeaderThatDiesDuringTheTransferEndsTheAttemptAndTheNextLeaderInstalls`, the old leader `point-1` was killed, `point-0` led term 2, and `point-1` restarted. For the next 90 s the new leader sent `point-1` only empty heartbeats whose previous entry was (t:2, i:496), and `point-1` answered each with INCONSISTENCY and next index 496. The test failed with "A voter applied 495 and never reached 496". No pause was detected.

Decoding the Raft log segments on disk: `point-0` and `point-2` hold entries 467 to 496 of term 2; `point-1` holds 467 to 495. Entry 496 is a metadata entry, 495 a state machine entry.

Ratis 3.2.1 explains both halves of this:

1. After the restart, two of the leader's in-flight requests got INCONSISTENCY replies, and each reset the follower's next index to 467, so the leader streamed the range from 467 twice; `point-1` logged the configuration entry at 467 twice, 7 ms apart.
2. The follower deduplicates in-flight appends. `RaftServerImpl.appendLog` registers each request's runs of same-term entries in `appendLogTermIndices`, keyed by start index; if a run with the same start index is already in flight, the request is not appended and the follower waits for the earlier append instead (`ServerImplUtils.NavigableIndices.append`, read from the 3.2.1 bytecode). A second batch 467 to 496 that arrives while a first batch 467 to 495 is in flight is therefore never written.
3. The success reply still reports `matchIndex` as the last index of the request (`entries.get(entries.size() - 1).getIndex()`), so the leader records that `point-1` holds 496.
4. On an INCONSISTENCY reply to a heartbeat, the leader's `LogAppenderBase.getNextIndexForInconsistency` replaces the follower's hint with `matchIndex + 1` when that is larger, so it keeps sending heartbeats after 496 and never resends 496. A later write would break the loop, because a non-empty request takes the other branch; the test waits on an idle cluster.

The loop in step 4 matches the open [RATIS-2523](https://issues.apache.org/jira/browse/RATIS-2523) (affects 3.2.0 to 3.2.2, unresolved), which reports it for a follower that restarts with an empty log. Steps 2 and 3, the acknowledgement of an unwritten entry, are not in that report. The 3.2.2 and current master sources keep the same deduplication and the same `matchIndex`; master runs this path only when `appendEntriesComposeEnabled` is set, while 3.2.1 always runs it.

Consequence: the leader counts follower `matchIndex` values toward commit. A follower that acknowledges an entry it does not hold can complete a majority, so with the third voter down a leader could report an entry committed while only the leader holds it, and lose it if the leader then fails. That is a durability violation in the replication layer, independent of test scheduling. In this run the third voter held 496, so nothing committed was lost. Steps 2 and 3 were first read from the source and one logged occurrence; a [deterministic probe](2026-12-08-ratis-skipped-append.md) against Ratis alone has since reproduced the acknowledgement.

### A serial Linux failure of the same case

[CI run 47926735934](https://github.com/hisardb/hisardb/actions/runs/47926735934), which ran serially for the commit that added this section and changed no Java code, failed the same test case at a different step and for a different reason. Right after it kills the leader with SIGKILL, the test calls `awaitLeader(cluster, victim)` (`PointInstallCrashIT` line 220), which excludes the victim but still probes the killed leader, and the probe failed with `UNKNOWN: channel closed` (a Netty `ClosedChannelException`). `kill()` waits for the process to exit, but the test's gRPC channel to that voter is still open from earlier calls, and a call that starts before the channel sees the connection close fails with UNKNOWN rather than UNAVAILABLE. `awaitLeader` tolerates only UNAVAILABLE and DEADLINE_EXCEEDED, so it rethrew. This is a harness assumption, that a dead voter answers only UNAVAILABLE, not a product failure: the status comes from the test's own client, not from a voter. Lines 133 and 268 of the same class probe a killed voter the same way. It does not reproduce the follower acknowledgement above. The three classes now share one probe, `PointVoterProcess.answersCommittedRead`, which skips a voter whose process has ended and treats a failure from a voter that exits within 200 ms as no answer; any other failure of a running voter still fails the test. The race cannot be forced, so the passing classes show only that the probe still finds leaders.

### A leader change in the setup of the next-leader case

[CI run 50924116734](https://github.com/hisardb/hisardb/actions/runs/50924116734) (December 21, 2026, `cb41f8b`) failed `PointInstallCrashIT.anAnswerConsumedByTheNextLeaderReloadsWithoutAFailStop` at "the next leader keeps leading": the restarted old leader led. That run kept no voter logs. Repeated 24 times on the reference host next to a full suite run, the same commit failed 4 times. The three logs kept of a next leader that lost its lead show the same cause: with the old leader dead, the next leader needs the replies of the one follower left, and it steps down when it has none for 300 ms (331 to 431 ms had passed). The old leader may then win, since the only entry it lacks was never committed. The behavior is correct; the test took its setup for granted. The test now kills the old leader again when it leads after its restart, at most five times. Under load, 24 of 24 repeats passed, with 8 such kills.

### Viability of local parallel execution

Two-fork runs take about 11 minutes for the integration phase against about 20 minutes serially. They are not adopted yet:

* The replication defect above must be reproduced, reported and resolved or mitigated first. Serial runs can hit it too; parallel scheduling made it visible once in three full runs.
* Setup writes in the child-process tests must follow the specified client behavior (retarget on UNAVAILABLE with the same mutation ID within a bounded budget) wherever leadership is not the subject of the test, so that a leader change fails only the tests about leadership.
* The Raft timing (election and request timeouts, leader step-down) needs a recorded decision before production; until then the tests exercise Ratis's defaults.
* After those changes, accept parallel execution only after repeated full two-fork runs pass on the reference host with no failure, while CI keeps the serial run.
