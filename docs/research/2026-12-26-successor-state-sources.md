# Who has to give the state to a voter that joins the next group

**Date:** December 26, 2026 · **Task:** M2B-03d · **Decision it concerns:** [ADR 0014](../adr/0014-membership-change.md) decision 5

## Question

Decision 5 lets every voter that applied `Succeed` give the state at S, also the one that the next group does not name. It gives a reason: "If only the new voters could give it, one more failure at the wrong moment would leave the range without a source, although a healthy node still has everything." Is that so?

It matters because the two sources differ. A voter of the next group publishes a base with the identity of that group, which the transfer of today can send as it is. A voter that is not named has only an image of the old group. To give it to a voter that was never in that group, the transfer would have to accept other requesters, and the receiver would have to turn the image into a base of the next group itself.

## Method

[`successor_sources.py`](../../scripts/research/successor_sources.py) enumerates one step from the voters a, b, c to a, b, d. A state says who has S in its log, who knows that S is committed, who has begun in the next group and who is alive. Every order of these events is taken, with up to two permanent failures at any moment, with c alive or dead from the beginning. A state is stuck if S is committed, nothing more can happen and fewer than two living voters of the next group have begun.

```
python3 scripts/research/successor_sources.py
```

- **wide:** a voter that has not begun takes the state from anyone who applied S or has begun in the next group.
- **narrow:** only from a voter that has begun in the next group.

## Result

| c at the beginning | Failures | Stuck states, wide | Stuck states, narrow |
| --- | --- | --- | --- |
| alive | 0 | 0 | 0 |
| alive | 1 | 0 | 0 |
| alive | 2 | 268 | 196 |
| dead | 0 | 0 | 0 |
| dead | 1 | 6 | 6, the same ones |
| dead | 2 | 65 | 52 |

The numbers of stuck states cannot be compared across the rules, because the wide rule reaches more states. What matters is where a rule is stuck and the other one is not. For one failure there is no such state. For two failures with c alive, the states that only the narrow rule reaches all have a and b dead. The next group then has one living voter of three with either rule, so it has no majority in both.

The reason that the ADR gives does not hold: a voter that stays and applied S needs nobody else to begin, so it is itself a source of the next group. If no such voter is alive, the next group has no majority whatever d has.

**What the wide rule would add:** with a and b lost for good, d would have a second copy of the state at S next to the one on c. c keeps its copy in any case until an operator deletes it.

## Recommendation

Take the narrow rule. It needs no second kind of transfer and no second way to build a base. The voter that is not named keeps its state, tells that the range went on, and still gives its base to the voters of the old group that ask for one.

## Limits

The model knows failures of whole nodes, not damaged files or slow copies. It takes a step as one entry that is committed or not, and the third voter of the old group as either dead from the beginning or alive.
