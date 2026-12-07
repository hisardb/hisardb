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

The reports contain 9 protocol unit tests, 133 server unit tests and 76 integration cases in 18 classes. Every baseline passed. Linux runs use hosted machines, and timing varies with elections, I/O and runner load: the same code took 1,106 s and 1,269 s in Failsafe on two runs ([run 47883165755](https://github.com/sefamertkaya/hisardb/actions/runs/47883165755), [run 47887114661](https://github.com/sefamertkaya/hisardb/actions/runs/47887114661)).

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
* **Child JVM startup.** The crash classes start a new voter JVM for every kill and restart. Class-data sharing could shorten each start, but the saving is unmeasured and adds build machinery. Measure first if the crash matrices grow.
* **Duplicate branch and `main` runs.** A fast-forward to `main` reruns the commit that its branch already verified. Pushing a branch only when its CI run is wanted before the merge, or skipping a `main` run for a commit already verified on a branch, would remove these runs. This changes how verified work reaches `main` and is left to the maintainer.
* **Fewer or shorter fault cases.** Not considered: the crash cases are the evidence for the M1-02 recovery and installation tasks, and removing a cut or a step removes a crash window from verification.

## Verification

Local: `mvn -B -ntp -o clean verify` on the macOS ARM64 host above with the fixture change passed in 20:13, against 22:10 and 22:13 for the serial baselines. The install-restart class took 46.1 s instead of 164.2 s; the install crash class (383.2 s) and the checkpoint crash class (185.6 s) are unchanged within noise. All 9 protocol, 133 server unit and 76 integration cases passed with no failure, error or skip.

Inventory: the comparison script checks class, method and parameterized invocation with multiplicity and rejects failures, errors, skips and reported flakes. Each argument names a Surefire or Failsafe report directory; the baseline is the report artifact of run 47887114661. Against it, the local reports matched 76 integration cases in 18 classes, 133 server unit cases in 15 classes and 9 protocol cases.

```sh
python3 scripts/research/compare_test_reports.py "$baseline" "$candidate"
```

Linux: [run 47898768692](https://github.com/sefamertkaya/hisardb/actions/runs/47898768692) for commit 4afaac0 passed in 19:50 on Ubuntu 24.04 x86-64, against 18:50 and 21:43 for the baselines. The install-restart class took 17.8 s instead of 146.9 s; the crash classes took 499.6 s and 207.8 s, within the runner's variation. Its reports matched the baseline's 76 integration, 133 server unit and 9 protocol cases with the script above. Whether a documentation-only push starts no run is checked by the commit that records this result.
