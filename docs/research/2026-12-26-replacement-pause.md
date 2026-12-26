# What the replacement of a voter costs (M2B-06)

**Question.** How long does a range take no write while a voter is replaced, and how long does it have two voters, with a large state and under load ([ADR 0014](../adr/0014-membership-change.md), how we check it, point 5)?

**How.** `ReplacementPauseProbe` on branch `m2b-06` at f78ec1a, started with `gh workflow run research-probe.yml --ref m2b-06 -f probe=ReplacementPause -f sizes=512,2048 -f puts=300 -f samples=2`, run [51883182415](https://github.com/hisardb/hisardb/actions/runs/51883182415). Four node processes with default settings share one GitHub runner and its disk. One range holds the state in values of 64 KiB, and 300 writes a second of 4 KiB overwrite other keys of it. Two machines for each size, two rounds of three replacements on each.

| State | Copy before the pause | Pause: longest time without an acknowledged write | From the begin of the pause until the new voter serves |
| --- | --- | --- | --- |
| 512 MiB | 4.0 to 8.5 s | 5.7 to 8.6 s | 10.7 to 19.8 s |
| 2 GiB | 11.5 to 14.8 s | 10.0 to 14.5 s | 23.4 to 39.6 s |

The last column leaves out the lost disks, whose range has two voters since the loss. A leader, a follower and a lost disk differ little. In the end all voters had applied the same.

**Result.** The pause grows with the state. ADR 0014 expects one about as long as the loss of a leader does, 2 s at least. That does not hold for these sizes. With 64 MiB on a disk in memory of a Mac it was 1.9 to 2.4 s.

**Not known.** Which step takes the time. Reading or verifying a whole image at the end of the group would fit, but no step was timed. One shared disk makes four nodes slower than four disks would. One of the machines with 512 MiB had a p99 of 397 ms before any replacement, so its numbers say less. With 2 GiB the 30 s that the probe gave a command were not enough: each was repeated once, and that was enough.

**Next.** Time each step of the pause, then decide whether it can be made independent of the size.
