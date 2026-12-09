# Raft timing profile (M1-07)

**Question.** Which election and request timeouts should the reference profile run? Two things must be weighed: how often the leader changes under storage stalls, and how long a failover takes. The [integration execution note](2026-12-07-integration-execution.md#the-original-unavailable) saw three leader changes during one run with four fsync loads on the disk. Each change followed a 0.59 to 0.91 s pause that every voter reported at the same time.

**Answer.** Keep the Ratis 3.2.1 defaults: election timeout 150 to 300 ms and request timeout 3 s. They are now pinned in `RatisPointNode.properties`, so that a Ratis upgrade cannot change them unnoticed. Under the fsync loads used here, no profile changed its leader. The defaults gave the shortest failover: about 0.25 to 0.45 s to a new leader and 0.35 to 0.6 s to the first committed write. The longer timeouts tested added 0.5 to 2 s to every failover, and they cannot absorb a pause of 0.6 to 0.9 s, which needs a timeout of about 1 s or more.

## Method

- [RaftTimingProbe](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/RaftTimingProbe.java) starts three child voters, each a separate JVM. Their data is on one disk, in the probe directory. They run the reference profile, with only the election and request timeouts under test changed.
- For 60 s the probe writes sequential 512-byte Puts. At the same time, [load.py](../../scripts/research/load.py) runs 0, 4, 8 or 16 fsync loops in the same directory.
- It counts elections as increases of the highest term that any voter reports, sampled every 20 ms. A Put that meets a leader change is retried on the new leader ([SetupWrites](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/SetupWrites.java)), so its latency includes the unavailability.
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

## Decision and what stays open

- The reference profile keeps 150 to 300 ms and 3 s, set explicitly by `RatisPointNode.properties`. A tuning may still override them, which the probe and the tests rely on. `RatisPointNodePropertiesTest.theRaftTimingIsPinnedToTheMeasuredDefaults` checks the values. The documented availability behavior does not change.
- Leader step-down and the other Ratis timing keys stay at their defaults and were not measured.
- **Not covered:**
  - Linux. The original incident and this probe both ran on macOS. CI runners have other disks and other neighbors.
  - A real host-wide pause, such as CPU throttling or a power-saving state.
  - Voters on separate hosts, where network latency adds to the timeout budget. That belongs to M3-04 and the deployment (M3-01).
  - Leader changes under a host pause, counted with the pause monitor on.
- **Revisit when** the deployment (M3) measures pauses or network latency close to the 150 ms minimum, or a Linux run shows leader changes under storage load.
