# A power loss of all nodes while a voter is replaced

**Task.** M2B-08 in the [backlog](../BACKLOG.md). **Question.** Does a range go on, with every acknowledged write, if its three nodes and the one of the new voter lose power at the same moment during a replacement?

**Answer.** Yes, at each moment that was tried. The test is described in the [feature reference](../features/point-reference.md#all-nodes-at-once).

## Results

`ReplaceAllPowerLossDiskFaultIT` at 76e9855, four copies on GitHub-hosted `ubuntu-24.04` runners, ext4, run [52650342527](https://github.com/hisardb/hisardb/actions/runs/52650342527). All 40 tests passed.

| Copy | Steps with a power loss | Replacements with one at a random moment | Of these, before the command had answered | Seed |
| --- | --- | --- | --- | --- |
| 1 | 30 | 13 | 7 | 3166801027218920509 |
| 2 | 30 | 13 | 10 | -8144576574188265623 |
| 3 | 30 | 13 | 10 | -5094758364170242022 |
| 4 | 30 | 14 | 12 | -7665540150187991089 |

Each copy also cut the power at four steps of a node that had no voter before and at four steps of the replacement of a damaged image.

What became of the entry that ends the group fits the number of nodes that had synced it when the power went:

| Power lost before this sync of the entry | The entry afterwards, in the four copies |
| --- | --- |
| The first | Lost in all four, and the repeated command ended the group |
| The second | Lost in two and kept in two |
| The third | Kept in all four |

## Does the test notice a fault?

Branch `m2b-08-probe` leaves syncs out on purpose, run [52652306596](https://github.com/hisardb/hisardb/actions/runs/52652306596):

| Left out | What the test reported |
| --- | --- |
| The syncs of directories and of checkpoint files | A voter found a truncated manifest in its image and took another one from a peer |
| The sync of the Raft log | A voter did not start, because its log lacked entries that were synced by its mark |

An independent review of the first version found that it passed with the first of these faults as long as a peer could repair the image, and that 8 of its 12 random moments came after the answer. The version above has both corrected.

## Limits

- The devices keep what the kernel has written to them, also without a flush. A drive that loses or reorders such writes was not modeled.
- Clients sync the Raft logs all the time, and each sync commits the ext4 journal of its node. That can hide a missing sync of a directory. The suites that cut one disk at a step cover those.
- The state is smaller than 1 MiB, so the copies are short, and few random moments fall into one.
- The four nodes are in one process. They close after the devices have dropped the writes, and are not killed.
- The replaced voter has no step of its own at which it could be held.
