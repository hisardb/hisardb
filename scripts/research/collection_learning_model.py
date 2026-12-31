#!/usr/bin/env python3
"""ADR 0016 (proposed): groups that take the definition of a collection into their own log when they need it.

python3 scripts/research/collection_learning_model.py

The first group decides which collections exist. A creation is confirmed as soon as that group has committed it. Another
group commits the definition in its own log before the first write, and may take it from any copy, however old. Deletion,
which would come later, is brought to every group in order.

Tried is every order of the steps for small cases. Whatever was once read from a copy can arrive at any later moment and
more than once. A write can be admitted on the word of any copy and applied much later, so admission is not trusted here,
and a write names the identity of its collection. The cases "number in the log" are what is proposed: a leader admits a
write only when its own group has applied the definition with that identity, and the write then names only the number.
With "fall back", the first group once returns to any older state, as after a wrong restore.

Each rule is then left out alone, which must give a contradiction, or this model does not show that the rule is needed.
It has no leaders, terms, disks or successor groups: that a group keeps what it has committed is taken from Raft. Only the
Python standard library is needed.
"""
from collections import deque
from concurrent.futures import ProcessPoolExecutor

RULES = {
    "check at apply": "a write has an effect only if its group has the definition at that place of its log",
    "identity": "requests and definitions carry an identity that no other collection ever has, not only the number",
    "only applied": "a definition is taken only from a copy that has applied it, not from a proposal",
    "after the deletions": "a definition is taken only if its copy had applied every deletion that the group has",
    "deletions in order": "a group takes only the deletion that follows its last one",
    "same past": "deletions are compared by the digest of all of them so far, not only by how many there were",
    "all groups": "a deletion is confirmed only when every group has it",
}
# What the first release needs, which has no deletion.
WITHOUT_DELETION = ("check at apply", "identity", "only applied")

# A collection is (number, identity). A change is ("create", collection) or ("delete", collection).


def live(changes):
    known = set()
    for kind, collection in changes:
        (known.add if kind == "create" else known.discard)(collection)
    return frozenset(known)


def deletions(changes):
    return tuple(collection for kind, collection in changes if kind == "delete")


def run(without=None, falls=False, deletes=True, most=3, loses=True, others=2, numbers=False):
    """(states, those from which not every group can learn everything any more, the first contradiction or None)"""
    # For each group but the first: definitions, the deletions taken, writes on the way, and data as (definition, writer).
    empty = (frozenset(), (), frozenset(), frozenset())
    # changes, every collection that was ever created, confirmed deletions, groups, what was read from copies,
    # deletions that were sent, writes and data of the first group, how often it fell back, whether a proposal was lost
    first = ((), frozenset(), 0, (empty,) * others, frozenset(), frozenset(), frozenset(), frozenset(), 0, False)
    seen, queue, before = {first}, deque([first]), {}
    while queue:
        state = queue.popleft()
        wrong = contradiction(state)
        if wrong:
            return len(seen), 0, wrong
        for following in steps(state, without, falls, deletes, most, loses, numbers):
            # The groups besides the first are alike: which of them is in which state makes no difference.
            following = following[:3] + (tuple(sorted(following[3], key=order)),) + following[4:]
            before.setdefault(following, []).append(state)
            if following not in seen:
                seen.add(following)
                queue.append(following)
    ends = [state for state in seen if complete(state)]
    can = set(ends)
    while ends:
        for state in before.get(ends.pop(), ()):
            if state not in can:
                can.add(state)
                ends.append(state)
    return len(seen), len(seen) - len(can), None


def order(group):
    return tuple(sorted(map(str, part)) if isinstance(part, frozenset) else [str(part)] for part in group)


def complete(state):
    changes, _, confirmed, groups, *_ = state
    return confirmed == len(deletions(changes)) and all(defs == live(changes) for defs, *_ in groups)


def contradiction(state):
    changes, ever, confirmed, groups, read, _, _, data0, fell, _ = state
    gone = set(deletions(changes)[:confirmed])
    for n, (defs, taken, _, data) in enumerate(((live(changes), deletions(changes), None, data0),) + groups):
        for definition, writer in data:
            if definition != writer:
                return f"group {n} has a write for one collection in another one with the same number"
            if n and definition not in defs:
                return f"group {n} has data that it cannot explain, or that nothing will ever remove"
        if defs - ever:
            return f"group {n} has a definition that was never committed"
        if n and defs & gone:
            return f"group {n} serves a collection whose deletion was confirmed"
        # A read of a collection that the group does not know is answered from a copy of the definition: no such key.
        if not fell and any(collection in gone and starts(had, taken) for collection, had in read):
            return f"group {n} answers reads of a collection whose deletion was confirmed"
    return None


def starts(longer, shorter):
    return longer[:len(shorter)] == shorter


def steps(state, without, falls, deletes, most, loses, numbers):
    changes, ever, confirmed, groups, read, sent, writes0, data0, fell, lost = state
    now, count = live(changes), deletions(changes)
    by_number = numbers or without == "identity"
    number = max((c[0] for _, c in changes), default=0) + 1

    def with_changes(new, created=frozenset()):
        ended = deletions(new)
        return (new, ever | created, confirmed, groups, read | {(c, ended) for c in live(new)},
                sent | ({ended} if ended else set()), writes0,
                frozenset(d for d in data0 if d[0] in live(new)), fell, lost)

    if len(changes) < most:
        collection = (number, f"{number}{'later' if fell else ''}")
        yield with_changes(changes + (("create", collection),), frozenset({collection}))
        if deletes:
            for each in now:
                yield with_changes(changes + (("delete", each),))
        if loses and not lost:
            # The leader proposed a creation, somebody read it there, and it was never committed.
            told = {((number, "lost"), count)} if without == "only applied" else set()
            yield changes, ever, confirmed, groups, read | told, sent, writes0, data0, fell, True
    if confirmed < len(count):
        enough = 1 if without == "all groups" else len(groups)
        having = [len(taken) > confirmed and (without == "same past" or starts(taken, count[:confirmed + 1]))
                  for _, taken, _, _ in groups]
        if sum(having) >= enough:
            yield changes, ever, confirmed + 1, groups, read, sent, writes0, data0, fell, lost
    if falls and not fell:
        for length in range(len(changes)):
            older = changes[:length]
            yield (older, ever, min(confirmed, len(deletions(older))), groups, read, sent, frozenset(),
                   frozenset(d for d in data0 if d[0] in live(older)), 1, lost)

    # The first group has the list itself.
    for collection in {c for c, _ in read}:
        if (not numbers or collection in now) and collection not in writes0 and (collection, collection) not in data0:
            yield changes, ever, confirmed, groups, read, sent, writes0 | {collection}, data0, fell, lost
    for writer in writes0:
        found = find(now, writer, by_number)
        yield (changes, ever, confirmed, groups, read, sent, writes0 - {writer},
               data0 | {(found, writer)} if found else data0, fell, lost)

    for n, (defs, taken, writes, data) in enumerate(groups):
        def changed(*new):
            told = {(c, new[1]) for c in new[0]}
            return (changes, ever, confirmed, groups[:n] + (new,) + groups[n + 1:], read | told, sent, writes0, data0,
                    fell, lost)
        for collection, had in read:
            may = (starts(had, taken) or without == "after the deletions"
                   or without == "same past" and len(had) >= len(taken))
            if may and collection[0] not in {c[0] for c in defs}:
                yield changed(defs | {collection}, taken, writes, data)
            if (not numbers or collection in defs) and collection not in writes and (collection, collection) not in data:
                yield changed(defs, taken, writes | {collection}, data)
        for ended in sent:
            collection = ended[-1]
            follows = {"deletions in order": len(ended) > len(taken),
                       "same past": len(ended) == len(taken) + 1}.get(without, ended[:-1] == taken)
            # Another collection under this number: the group stops taking deletions, and says so.
            if follows and not any(c[0] == collection[0] and c != collection for c in defs):
                yield changed(defs - {collection}, ended, writes, frozenset(d for d in data if d[0] != collection))
        for writer in writes:
            found = writer if without == "check at apply" else find(defs, writer, by_number)
            yield changed(defs, taken, writes - {writer}, data | {(found, writer)} if found else data)


def find(defs, writer, by_number):
    """The definition that a write meets when it is applied."""
    for each in defs:
        if each == writer or by_number and each[0] == writer[0]:
            return each
    return None


CASES = {
    "all rules, creations only, 3 changes": dict(deletes=False),
    "all rules, with deletion, 2 changes": dict(most=2),
    "all rules, with deletion, 3 changes, no lost proposal": dict(loses=False),
    "all rules, with deletion, 2 changes, the first group falls back, one other group":
        dict(falls=True, most=2, loses=False, others=1),
    "all rules, creations only, 2 changes, the first group falls back, one other group":
        dict(deletes=False, falls=True, most=2, loses=False, others=1),
    "number in the log, with deletion, 3 changes, no lost proposal": dict(loses=False, numbers=True),
    "number in the log, with deletion, 3 changes, the first group falls back, one other group":
        dict(falls=True, loses=False, others=1, numbers=True),
    "number in the log, with deletion, without 'check at apply'": dict(without="check at apply", loses=False, numbers=True),
} | {f"without '{rule}'": dict(without=rule, falls=rule in ("identity", "same past"), others=1 if rule == "same past" else 2, deletes=rule not in WITHOUT_DELETION,
                              most={"deletions in order": 4, "same past": 3}.get(rule, 2), loses=rule == "only applied")
     for rule in RULES}


def report(case):
    states, stuck, wrong = run(**CASES[case])
    return f"{case}: " + (wrong if wrong else f"no contradiction in {states:,} states, {stuck:,} can never complete")


if __name__ == "__main__":
    with ProcessPoolExecutor(4) as pool:
        for line in pool.map(report, CASES):
            print(line, flush=True)
