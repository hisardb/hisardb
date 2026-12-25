# Apache Ratis issue draft: a truncation that stops halfway leaves a closed segment under its old name

Status: **filed** by the maintainer on December 25, 2026 as [RATIS-2909](https://issues.apache.org/jira/browse/RATIS-2909); the filed issue is authoritative. Evidence: [RatisHalfTruncationProbe](../../scripts/research/RatisHalfTruncationProbe.java), which needs only the unpatched Ratis jars, and the M1-43 amendment of [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md). A search of the RATIS project for `truncate`, `TruncateLog` and corrupted segments on December 24, 2026 found no open report of it. RATIS-1887 is the closest one.

**Project:** RATIS · **Type:** Bug · **Component:** server · **Priority (suggested):** Major (the server fails again after every restart, without a repair by hand)

**Summary:** A server killed between the truncate and the rename of a closed log segment starts normally, but later fails to read or truncate that segment

**Affects versions:** 3.2.1 and 3.3.1 (both reproduced); master at commit 93e88e85e1 (December 24, 2026) by source inspection only, not run: `TruncateLog` is the same, and `LogSegment.loadSegment` handles a short segment in the same way.

**Related:** RATIS-1887 (a gap between segments; a comment there suspects a kill between truncate and move), RATIS-448 (the same message, from a race).

### Description

When a new leader overwrites entries inside a closed segment, `SegmentedRaftLogWorker.TruncateLog` first shortens the file and then renames it, for example `log_5-9` to `log_5-6`. If the process ends in between, `log_5-9` stays, but holds only the entries 5 and 6.

RATIS-1887 changed the order so that later segments are deleted before the truncate. The next start therefore finds no gap any more. The state itself is still possible, and is now harder to notice:

1. **The start succeeds.** `LogSegment.loadSegment` logs "Segment file is corrupted: expected to have 5 entries but only 2 entries read successfully" as a warning and goes on. The segment gets the end index 6 in memory. The file keeps its name.
2. **Every later access builds the name from the end index** and looks for `log_5-6`, which does not exist:
   - Reading an entry that is not in the cache fails with `RaftLogIOException: Failed to loadCache for log entry`, caused by `NoSuchFileException: .../log_5-6`. This happens after a restart if the segment is older than the cached ones (`segment.cache.num.max`, 6 by default), when the entries are applied again or sent to a follower.
   - Truncating or deleting the segment fails, because the worker asserts that the file exists. The worker then closes the server. The files do not change, so the next start succeeds and fails in the same place.

### How to reproduce

The probe uses only `SegmentedRaftLog` and `RaftStorage`, without a cluster. It writes the closed segments 0-4 and 5-9, lets an entry of a new term replace index 7, and stops the worker between the truncate and the rename by putting a file under the new name. It removes that file, which leaves what a killed process leaves, and opens the log again. Output, shortened, the same on 3.2.1 and 3.3.1:

```
files after the stop: [log_0-4:50086, log_5-9:20040, log_inprogress_7:8]
the log opens, last entry (t:2, i:6), [log_0-4:50086, log_5-9:20040]

read index 5 after more segments and a restart:
  RaftLogIOException: Failed to loadCache for log entry ... <- NoSuchFileException: .../current/log_5-6
replace index 6, or index 5:
  the log worker closes the server; the write never completes; the same again after a restart
```

As a control, the probe renames the file to `log_5-6` by hand before the restart. Then all of these steps succeed.

A real kill reaches the state too, but rarely: a process that truncates without a pause was killed with SIGKILL at a random moment, and 1 of 150 kills on 3.2.1 left such a segment (0 of 90 on 3.3.1).

### Suggested fix

- Make every state between the steps valid. For example, rename the closed segment to `log_inprogress_<start>` first, since an open segment may end anywhere, and then replace it by a synced copy of the entries that stay. HisarDB does this for 3.2.1 in [SegmentedRaftLogWorker.patch](https://github.com/hisardb/hisardb/blob/main/ratis-patch/SegmentedRaftLogWorker.patch) (the parts marked M1-43).
- Do not repair it silently at the start: a closed segment with fewer entries than its name says can also be one that lost data. Refusing to start would at least show the problem before the server acknowledges more entries.
