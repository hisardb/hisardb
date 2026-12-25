# Who has to give the state to a voter that joins a later group

**Date:** December 26, 2026 · **Task:** M2B-03d · **Decision it concerns:** [ADR 0014](../adr/0014-membership-change.md) decision 5

## Question

Decision 5 lets every voter that applied `Succeed` give the state at S, also the one that the next group does not name. It gives a reason: "If only the new voters could give it, one more failure at the wrong moment would leave the range without a source, although a healthy node still has everything." Is that so, and is it enough?

It matters because the two sources differ. A voter of the next group publishes a base with the identity of that group, which the transfer of today can send as it is. A voter that is not named has only an image of the old group. To give it to a voter that was never in that group, the transfer would have to accept other requesters, and the receiver would have to turn the image into a base of the next group itself.

## Method

[`successor_sources.py`](../../scripts/research/successor_sources.py) enumerates one step from the voters a, b, c to a, b, d, and two steps in a row, where the second one keeps two of a, b, d and adds e. A state says who has the last entry of each group in its log, who knows that it is committed, in which group each voter has begun and who is alive. Every order of these events is taken, with up to two permanent failures at any moment, with c alive or dead from the beginning, and with or without a check that the two voters that the second step keeps have begun.

```
python3 scripts/research/successor_sources.py
```

| Rule | Where a voter that has not begun in the newest group gets a state |
| --- | --- |
| wide | From anyone who applied the last entry before the newest group, or who has begun in it. This is decision 5 as it was accepted |
| narrow | Only from a voter that has begun in the newest group |
| path | As narrow, but of every later group that names the voter. A voter that the next group does not name still gives the state of its own group |
| code | As path. A voter that the newest group does not name also joins an earlier one that names it, if the voter that gives the state does not know that this group has ended |

A state is stuck if nothing more can happen and fewer than two living voters of the newest committed group have begun in it. Only states in which two of its voters live are counted, because no rule helps otherwise.

## Result

Stuck states. Without a failure there is none with any rule.

| Steps | c at the beginning | Failures | wide | narrow | path | code |
| --- | --- | --- | --- | --- | --- | --- |
| One | alive | 1 | 0 | 0 | 0 | 0 |
| One | dead | 1 | 6 | 6 | 6 | 6 |
| Two, the second keeps d | alive | 1 | 80 | 104 | 0 | 0 |
| Two, the second keeps d | dead | 1 | 32 | 44 | 12 | 6 |
| Two, the second replaces d | alive | 1 | 96 | 78 | 78 | 0 |
| Two, the second replaces d | dead | 1 | 34 | 40 | 24 | 6 |

- **For one step the source does not matter.** A voter that stays and applied S needs nobody else to begin, so it is itself a source of the next group. If no such voter is alive, the next group has no majority whatever d has. In none of the stuck states of narrow could the wide rule go on, also not with two failures.
- **For two steps narrow is not enough.** The second step may come before d has the state. Then a dies, and only b has it, which the third group does not name. The independent review found this order and ran it.
- **For two steps wide is not enough either.** It gives the state at the end of the second group only once somebody has applied that end. If b has the entry and does not know that it is committed, b needs d in the second group to find out.
- **The rule of the code covers both.** The six states that remain have c dead from the beginning and another voter of the first group dead: that group has lost two of its three voters.
- With two failures no state is stuck with path or code in which the wide rule could go on.

The first version of this note looked at one step only and concluded that narrow is enough. That was wrong.

## Recommendation

Approved by the maintainer on December 26, 2026.

Take the rule of the code. It needs no second kind of transfer and no second way to build a base: a voter gives the state only to voters of its own group, and that is enough because the new one joins that group on its way. The price is a copy that is of use only for a moment when a voter goes through an earlier group.

The check of [decision 6](../adr/0014-membership-change.md) that both voters that stay are caught up makes the first order impossible in practice, but not the second one.

## Limits

- The model knows failures of whole nodes, not damaged files or slow copies. A damaged base is a second failure, and a test covers one such case.
- It knows which entries are committed. A real voter hears of a step only from a node that knows it. If no living node does, the voter is offered the earlier group, which is what it needs then.
- At most two steps. The rule treats each later group alike, but three steps were not enumerated.
