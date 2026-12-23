# Raft timing profile (M1-07)

**Question.** Which election and request timeouts should the reference profile run? Two things must be weighed: how often the leader changes under storage stalls, and how long a failover takes. The [integration execution note](2026-12-07-integration-execution.md#the-original-unavailable) saw three leader changes during one run with four fsync loads on the disk. Each change followed a 0.59 to 0.91 s pause that every voter reported at the same time.

**Decision since December 23, 2026: 500 to 1000 ms** (maintainer), after the [measurement with several groups on Linux](#loss-of-a-node-with-several-groups-m1-28-december-23-2026). The answer below was right for one group and stays as the record of M1-07.

**Answer.** Keep the Ratis 3.2.1 defaults: election timeout 150 to 300 ms and request timeout 3 s. They are now pinned in `RatisPointNode.properties`, so that a Ratis upgrade cannot change them unnoticed. Under the fsync loads used here, no profile changed its leader. The defaults gave the shortest failover: about 0.25 to 0.45 s to a new leader and 0.35 to 0.6 s to the first committed write. The longer timeouts tested added 0.5 to 2 s to every failover, and they cannot absorb a pause of 0.6 to 0.9 s, which needs a timeout of about 1 s or more.

## Method

- [RaftTimingProbe](../../server/src/test/java/io/github/hisardb/point/RaftTimingProbe.java) starts three child voters, each a separate JVM. Their data is on one disk, in the probe directory. They run the reference profile, with only the election and request timeouts under test changed.
- For 60 s the probe writes sequential 512-byte Puts. At the same time, [load.py](../../scripts/research/load.py) runs 0, 4, 8 or 16 fsync loops in the same directory.
- It counts elections as increases of the highest term that any voter reports, sampled every 20 ms. A Put that meets a leader change is retried on the new leader ([SetupWrites](../../server/src/test/java/io/github/hisardb/point/SetupWrites.java)), so its latency includes the unavailability.
- After the write phase, with no load, the probe kills the leader with SIGKILL. It measures two times: until another voter reports leadership, and until a Put commits there.
- [raft_timing_matrix.sh](../../scripts/research/raft_timing_matrix.sh) ran three profiles × four loads × two repeats:

  ```sh
  scripts/research/raft_timing_matrix.sh OUT 2 60 "150:300:3000 500:1000:3000 1000:2000:5000" "0 4 8 16"
  ```

- Host: macOS ARM64 (Darwin 27.2.0), 8 cores, 16 GB, internal SSD, on AC power with a full battery. Java 25.0.2. Commit a6f4f74 of branch `m1-07-timing`, December 9 and 10, 2026.

## Results

Elections counts the leader changes during the 60 s write phase. The two failover columns are the times after SIGKILL of the leader. Each cell shows repeat 1 / repeat 2.

| Election timeout, request timeout | fsync loops | Elections | Puts | p99 (ms) | Slowest fsync (s) | New leader (s) | First write (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 150–300 ms, 3 s (Ratis default) | 0 | 0 / 0 | 2493 / 2474 | 33 / 32 | – | 0.44 / 0.23 | 0.60 / 0.35 |
| | 4 | 0 / 0 | 1832 / 1841 | 63 / 66 | 0.44 / 0.52 | 0.33 / 0.39 | 0.50 / 0.53 |
| | 8 | 0 / 0 | 1712 / 1703 | 52 / 52 | 0.24 / 0.64 | 0.34 / 0.37 | 0.48 / 0.50 |
| | 16 | 0 / 0 | 1069 / 1216 | 144 / 107 | 0.56 / 1.27 | 0.26 / 0.33 | 0.54 / 0.60 |
| 500–1000 ms, 3 s | 0 | 0 / 0 | 2471 / 2433 | 33 / 33 | – | 0.96 / 0.98 | 1.09 / 1.09 |
| | 4 | 0 / 0 | 1731 / 1728 | 66 / 67 | 0.23 / 0.34 | 0.91 / 0.74 | 1.02 / 0.84 |
| | 8 | 0 / 0 | 1714 / 1607 | 75 / 58 | 0.26 / 0.57 | 0.63 / 1.11 | 0.73 / 1.26 |
| | 16 | 0 / 0 | 1244 / 944 | 103 / 151 | 1.06 / 0.83 | 0.89 / 1.48 | 1.00 / 1.65 |
| 1000–2000 ms, 5 s | 0 | 0 / 0 | 2477 / 2395 | 32 / 39 | – | 2.04 / 2.10 | 2.16 / 2.20 |
| | 4 | 0 / 0 | 2122 / 1711 | 37 / 67 | 0.35 / 0.66 | 1.47 / 2.55 | 1.59 / 2.68 |
| | 8 | 0 / 0 | 1752 / 1400 | 70 / 76 | 0.32 / 0.89 | 1.81 / 1.18 | 1.90 / 1.29 |
| | 16 | 0 / 0 | 1287 / 995 | 103 / 132 | 0.97 / 0.53 | 1.93 / 1.37 | 2.05 / 1.50 |

In all 24 runs no write phase had an interval without a leader. The probe sampled 0 ms without one.

## Analysis

- **fsync stalls do not reach the heartbeats.** Some single fsync calls took up to 1.27 s, far beyond the 300 ms timeout, yet no follower started an election. So in these runs heartbeats and election timers did not wait for the log flush that the load delayed. This is inferred from the runs, not traced in the Ratis source. The load slowed the writes instead: p99 rose from about 33 ms to 100–150 ms, and throughput fell by half at 16 loops.
- **The earlier leader changes had another cause.** In the integration note all three voters stopped together for 0.59 to 0.91 s. Ratis's JVM pause monitor recorded this ("in JVM or host machine", with 5 to 6 ms of GC), and the laptop was on battery. That is a stall of the whole host, not of one fsync. This probe did not reproduce it. Its children have no SLF4J binding, so pauses were not logged, and any pause long enough to matter would have shown up as an election.
- **Failover time grows with the timeout.** In these runs a new leader took 1.2 to 3 times the minimum election timeout. The first write followed 0.1 to 0.3 s later. A profile that absorbs a host pause of about 0.9 s needs a minimum timeout above it, so a failover of about 1.2 to 2.7 s, as the 1000 to 2000 ms profile measured. That is about three to five times the default. In return, a leader change would be avoided only during the rare host pause.
- **A leader change costs little.** The point API answers UNAVAILABLE for a role change and tells the client to retry on the new leader ([point API](../specifications/point-api.md)). Raft safety does not depend on the timeouts. M1-06 made the test setup writes retry, so a leader change no longer fails a test that is not about leadership.

## Linux findings from M1-24 (December 22, 2026)

The note's own condition to revisit the choice, "a Linux run shows leader changes under storage load", is met. The numbers come from the [M1-24 runs](2026-12-21-space-test-failures.md): three voters on one GitHub runner (x86-64), 1 MiB values, 10 copies per build, the leader's whole directory on a small loop device and the followers on the runner's disk. The profile is unchanged (150 to 300 ms).

**One leader change was traced to log flushes.** The leader stepped down with `LOST_MAJORITY_HEARTBEATS`. It had sent nothing to either follower for 317 to 319 ms, against a timeout of 300 ms. In the 1.2 s before, single flushes of the Raft log took 277 to 395 ms on the leader and 198 to 326 ms on the followers. So on this disk a flush can hold back the append traffic for longer than the timeout. That contradicts the first point of the analysis above for 1 MiB entries; that point was inferred from 512-byte Puts on macOS.

**Flushes of 50 ms or more are common** (leader's voter, 10 copies each):

| Build | Flushes of 50 ms or more | Median | p99 | Maximum |
| --- | ---: | ---: | ---: | ---: |
| with M1-22's syncs | 3885 | 125 ms | 894 ms | 2.2 s |
| without them | 6471 | 121 ms | 836 ms | 3.3 s |

These are Ratis's own per-entry flushes, which M1-22 did not add.

**M1-22's syncs make closing a segment slower.** A roll closes the full segment, forces the truncated file, renames it and syncs the directory, and later entries wait behind it on the log worker:

| Step on the leader's voter | With M1-22's syncs | Without |
| --- | ---: | ---: |
| whole roll, median | 5 ms | below 1 ms |
| whole roll, p99 | 672 ms | 233 ms |
| whole roll, maximum | 2744 ms | 970 ms |
| of which waiting in the log worker's queue, p99 / maximum | 112 / 647 ms | 229 / 970 ms |
| sync after the truncation, p99 / maximum | 558 / 1789 ms | 1 / 7 ms |
| directory sync, p99 / maximum | 147 / 1445 ms | 0 / 5 ms |

A third run with the syncs measured 647 ms at p99 and 2207 ms at most. Without the syncs a slow roll only waited in the queue behind earlier flushes; its own steps took a few milliseconds, apart from one rename of 116 ms. With them the roll's own syncs exceed the 150 to 300 ms timeout at p99, so a roll could by itself cost the leadership. That was not observed: the one traced change had no slow M1-22 step in its window.

**What this does not show.** Ten copies per build cannot compare how often leaders change: one in 10 with the syncs, none in 10 without. A loop device on a shared runner is not a production volume. No other timeout was tried under this load.

**Consequence.** The pinned values stay for now. M1-28 repeats the measurement on Linux with 1 MiB entries and decides between a longer timeout, whose cost in failover time is measured above, and keeping the flush from delaying heartbeats. A changed availability behavior needs the maintainer's approval.

## Loss of a node with several groups (M1-28, December 23, 2026)

**Question.** What do the present 150 to 300 ms cost and save on Linux, with 1 MiB values and with many groups on a node, against longer election timeouts?

**Answer.** Up to 12 groups with small values, the present timeout finds a new leader about 0.55 to 0.85 s sooner (median) than 500 to 1000 ms. With 48 groups, or with values that keep the disk busy, it loses that lead on the faster disk model and has the longer tail: 10.4 s against 3.0 s at worst with 48 groups, with 32 leader changes that no fault caused. **Recommendation: 500 to 1000 ms.** 1000 to 2000 ms is slower everywhere and prevents nothing more. This changes the availability behavior; the maintainer approved it on December 23, 2026.

**Method.** [NodeLossProbe](../../server/src/test/java/io/github/hisardb/point/NodeLossProbe.java), run by the [probe workflow](../../.github/workflows/research-probe.yml) (`NodeLossDisks`) on one runner: three hosts in one process, each on its own `null_blk` device with a modeled flush time and queue depth. In each round one host is cut off from all groups, and every group that it led is timed until another voter leads and until the first write there succeeds. "Without a fault" counts new terms in the 5 s before each cut. The writers wait for their answers, and with 1 MiB values they keep the modeled 40 MB/s busy. The request timeout stays at 3 s.

**128-byte values, 240 writers, 6 rounds** (median / 90th percentile / maximum in ms; 4 and 12 groups: [run 51389863123](https://github.com/hisardb/hisardb/actions/runs/51389863123), without the M1-48 patch; 48 groups: [run 51404828506](https://github.com/hisardb/hisardb/actions/runs/51404828506), with it):

| Disk model | Groups | Election timeout | Without a leader | Without a write | Changes without a fault |
| --- | ---: | --- | ---: | ---: | ---: |
| 500 µs, depth 32 | 4 | 150–300 | 513 / 673 / 673 | 631 / 867 / 867 | 0 |
| | | 500–1000 | 1324 / 1905 / 1905 | 1366 / 1939 / 1939 | 0 |
| | | 1000–2000 | 2323 / 2767 / 2767 | 2385 / 2889 / 2889 | 0 |
| | 12 | 150–300 | 555 / 736 / 861 | 751 / 1041 / 1196 | 0 |
| | | 500–1000 | 1109 / 1592 / 1764 | 1219 / 1729 / 2061 | 0 |
| | | 1000–2000 | 2448 / 2897 / 3332 | 2891 / 4124 / 4133 | 0 |
| | 48 | 150–300 | 1999 / 5604 / 10390 | 2906 / 13017 / 16958 | 32 |
| | | 500–1000 | 1763 / 2410 / 2992 | 2284 / 2835 / 3438 | 0 |
| | | 1000–2000 | 2392 / 3301 / 3596 | 3402 / 4498 / 4934 | 0 |
| 700 µs, depth 2 | 4 | 150–300 | 802 / 931 / 931 | 1095 / 1171 / 1171 | 0 |
| | | 500–1000 | 1655 / 2114 / 2114 | 1831 / 2248 / 2248 | 0 |
| | | 1000–2000 | 3318 / 3863 / 3863 | 3539 / 4048 / 4048 | 0 |
| | 12 | 150–300 | 893 / 1014 / 1084 | 1338 / 1517 / 1612 | 0 |
| | | 500–1000 | 1650 / 1905 / 2131 | 2072 / 2382 / 2646 | 0 |
| | | 1000–2000 | 2687 / 3640 / 3989 | 3078 / 4060 / 4445 | 0 |
| | 48 | 150–300 | 1298 / 1629 / 3305 | 3310 / 3855 / 15978 | 0 |
| | | 500–1000 | 2002 / 2477 / 2696 | 4105 / 4564 / 4969 | 0 |
| | | 1000–2000 | 2937 / 3601 / 4147 | 4616 / 5383 / 6083 | 0 |

**1 MiB values, 12 groups, 24 writers, 40 MB/s, 4 rounds,** with the M1-48 patch, three runs one after the other ([run 51403777649](https://github.com/hisardb/hisardb/actions/runs/51403777649), [run 51408801966](https://github.com/hisardb/hisardb/actions/runs/51408801966), [run 51408817512](https://github.com/hisardb/hisardb/actions/runs/51408817512)):

| Disk model | Election timeout | Without a leader, median | Maximum | Without a write, median | Maximum |
| --- | --- | ---: | ---: | ---: | ---: |
| 500 µs, depth 32 | 150–300 | 1487, 3884, 2145 | 4675 (one group of 16 had none in 20 s), 7609, 7308 | 3817, 5627, 4508 | 7477, 9333, 10002 |
| | 500–1000 | 2372, 3045, 2422 | 3809, 3893, 3303 | 4633, 5513, 4853 | 5801, 6335, 5586 |
| | 1000–2000 | 3370, 3732, 3488 | 5483, 5127, 4996 | 5453, 5933, 5995 | 7765, 7470, 7075 |
| 700 µs, depth 2 | 150–300 | 1019, 1625, 1720 | 2824, 2442, 2339 | 2996, 3328, 3595 | 4753, 4269, 4188 |
| | 500–1000 | 2772, 2841, 2725 | 3275, 3502, 3662 | 4472, 4764, 4540 | 5334, 5322, 5625 |
| | 1000–2000 | 3627, 3641, 4042 | 4216, 4478, 4904 | 5566, 5459, 6100 | 6754, 6357, 6851 |

One of these 18 profiles had a single leader change without a fault, at 150 to 300 ms.

**What the runs found besides:**

- **A group could stand still for good** after a broken connection. That is a fault of Ratis, fixed by [M1-48](../adr/0005-ratis-append-acknowledgement-patch.md). Runs with large values before the patch show it and are not used here.
- **A checkpoint can hold back the first write of a new leader.** With 4 groups and 1 MiB values the first write took up to 18 s in single rounds. In 4 of the 5 cases whose threads were recorded, the thread that applies entries was taking a checkpoint image: it syncs the store's log and writes the memtable out, on a disk that is already full with writes ([run 51408703545](https://github.com/hisardb/hisardb/actions/runs/51408703545)). In the fifth it waited for the next entry to commit. Puts without a fault took at most 4.4 s in the same setup. M1-49 follows this up.

**Limits.** One runner with modeled disks, no real network, and few samples: 8 losses of a leader for 4 groups, 16 to 24 for 12, up to 96 for 48. The group that had no leader for 20 s did not come up again after the probe learned to print the elections, so its cause is not known; a vote is synced before it is answered, and a sync that takes longer than the election timeout would explain it. Runs of 6 rounds with 1 MiB values and 12 groups on the faster model were cut off, probably because the devices keep their data in memory; their finished parts agree with the table and are left out. The comparison with and without the syncs of M1-22 was not repeated: they are needed for durability whatever they cost.

## Decision and what stays open

- The reference profile uses 500 to 1000 ms (M1-28; 150 to 300 ms before) and 3 s, set explicitly by `RatisPointNode.properties`. A tuning may still override them, which the probe and the tests rely on. `RatisPointNodePropertiesTest` checks the values and the limits that follow from them.
- Of the values that follow from the election timeout, the limit for a sync at a handover, the time to measure one, the reminders of a waiting follower and the threshold for logging a slow storage step changed with it. The transfer itself keeps its 5 s: Ratis tells the target to stand at once, so no election timeout passes, and with votes that take less than 500 ms the first round succeeds within about a second. Votes between 500 ms and 1 s may need several rounds, and 5 s may not suffice for them. A leader at its debt bound takes that risk; the move to the preferred leader requires less than 500 ms. The 30 ms below which the preferred leader counts as healthy stay: they compare its disk with the leader's, not with an election.
- Leader step-down and the other Ratis timing keys stay at their defaults and were not measured.
- **Not covered:**
  - Linux. The original incident and this probe both ran on macOS. CI runners have other disks and other neighbors.
  - A real host-wide pause, such as CPU throttling or a power-saving state.
  - Voters on separate hosts, where network latency adds to the timeout budget. That belongs to M3-04 and the deployment (M3-01).
  - Leader changes under a host pause, counted with the pause monitor on.
- **Revisit when** the deployment (M3) measures pauses or network latency close to the 500 ms minimum, or a Linux run shows leader changes under storage load.
