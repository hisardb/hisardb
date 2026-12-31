#!/usr/bin/env python3
"""ADR 0016 (proposed): groups that take the definition of a collection into their own log when they need it.

python3 scripts/research/collection_learning_model.py

The first group decides which collections exist. A creation is confirmed as soon as that group has committed it. Another
group commits the definition in its own log before the first command for the collection, and may take it from any copy,
however old. A command is a read or a write. Deletion, which would come later, is brought to every group in order.

Tried is every order of the steps for small cases. Whatever was once read from a copy can arrive at any later moment and
more than once, and a command can be applied long after it was admitted. With "falls back", the first group once returns
to any older state, as after a wrong restore.

Each rule is then left out alone, which must give a contradiction, or this model does not show that the rule is needed.
It has no leaders, terms, disks or successor groups: that a group keeps what it has committed is taken from Raft. A group
is one unit, so nothing here shows what happens if its voters disagree. Only the Python standard library is needed.
"""
from collections import deque
from concurrent.futures import ProcessPoolExecutor

# The first four are needed from the first release. The others need deletion to matter.
RULES = {
    "own group first": "a command is admitted only when its own group has applied the definition",
    "identity": "requests carry an identity that no other collection ever has, not only the number",
    "one for a number": "a group refuses a definition with another identity under a number that it knows",
    "only applied": "a definition is taken only from a copy that has applied it, not from a proposal",
    "late commands": "a command that is applied after the deletion of its collection has no effect",
    "after the deletions": "a definition is taken only if its copy had applied every deletion that the group has",
    "in order": "a group takes only the deletion that follows its last one",
    "same past": "deletions are compared by the digest of all of them so far, not only by how many there were",
    "all groups": "a deletion is confirmed only when every group has it",
}
FIRST_RELEASE = list(RULES)[:4]

# A collection is (number, identity). A change is ("create", collection) or ("delete", collection).


def live(changes):
    known = set()
    for kind, collection in changes:
        (known.add if kind == "create" else known.discard)(collection)
    return frozenset(known)


def deletions(changes):
    return tuple(collection for kind, collection in changes if kind == "delete")


def starts(longer, shorter):
    return longer[:len(shorter)] == shorter


def run(without=None, falls=False, deletes=True, most=3, loses=False, others=2):
    """(states, those from which not every group can learn everything any more, the first contradiction or None)"""
    # A group: definitions, the deletions it has taken, commands on the way, what they did as (definition, meant).
    empty = (frozenset(), (), frozenset(), frozenset())
    # changes, every collection that was ever created, confirmed deletions, the other groups, what was read from copies,
    # deletions that were sent, commands and data of the first group, whether it fell back, whether a proposal was lost
    first = ((), frozenset(), 0, (empty,) * others, frozenset(), frozenset(), frozenset(), frozenset(), False, False)
    seen, queue, before = {first}, deque([first]), {}
    while queue:
        state = queue.popleft()
        wrong = contradiction(state, without)
        if wrong:
            return len(seen), 0, wrong
        for following in steps(state, without, falls, deletes, most, loses):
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


def contradiction(state, without):
    changes, ever, confirmed, groups, _, _, commands0, data0, _, _ = state
    gone = set(deletions(changes)[:confirmed])
    for n, (defs, taken, commands, data) in enumerate(((live(changes), deletions(changes), commands0, data0),) + groups):
        numbers = {number for number, _ in defs}
        deleted = set() if without == "late commands" else {number for number, _ in taken}
        for number, _ in commands:
            if number not in numbers | deleted:
                return f"group {n} has a command in its log without a definition, and its voters would stop"
        if any(definition != meant for definition, meant in data):
            return f"group {n} has used one collection for another one with the same number"
        if len(numbers) < len(defs):
            return f"group {n} has two collections under one number"
        if defs - ever:
            return f"group {n} has a definition that was never committed"
        if defs & gone:
            return f"group {n} serves a collection whose deletion was confirmed"
    return None


def steps(state, without, falls, deletes, most, loses):
    changes, ever, confirmed, groups, read, sent, commands0, data0, fell, lost = state
    now, ended = live(changes), deletions(changes)
    number = max((c[0] for _, c in changes), default=0) + 1

    def with_changes(new, created=frozenset()):
        gone = deletions(new)
        return (new, ever | created, confirmed, groups, read | {(c, gone) for c in live(new)},
                sent | ({gone} if gone else set()), commands0, frozenset(d for d in data0 if d[0] in live(new)), fell,
                lost)

    if len(changes) < most:
        collection = (number, f"{number}{'later' if fell else ''}")
        yield with_changes(changes + (("create", collection),), frozenset({collection}))
        if deletes:
            for each in now:
                yield with_changes(changes + (("delete", each),))
        if loses and not lost:
            # The leader proposed a creation, somebody read it there, and it was never committed.
            told = {((number, "lost"), ended)} if without == "only applied" else set()
            yield changes, ever, confirmed, groups, read | told, sent, commands0, data0, fell, True
    if confirmed < len(ended):
        having = [len(taken) > confirmed and (without == "same past" or starts(taken, ended[:confirmed + 1]))
                  for _, taken, _, _ in groups]
        if sum(having) >= (1 if without == "all groups" else len(groups)):
            yield changes, ever, confirmed + 1, groups, read, sent, commands0, data0, fell, lost
    if falls and not fell:
        for length in range(len(changes)):
            older = changes[:length]
            yield (older, ever, min(confirmed, len(deletions(older))), groups, read, sent, frozenset(),
                   frozenset(d for d in data0 if d[0] in live(older)), True, lost)

    # Requests come from clients that know a collection from any time.
    asked = {collection for collection, _ in read}

    # The first group has the list itself.
    for collection in asked - commands0:
        if admits(now, collection, without) and (collection, collection) not in data0:
            yield changes, ever, confirmed, groups, read, sent, commands0 | {collection}, data0, fell, lost
    for meant in commands0:
        yield (changes, ever, confirmed, groups, read, sent, commands0 - {meant},
               data0 | {(found, meant) for found in now if found[0] == meant[0]}, fell, lost)

    for n, (defs, taken, commands, data) in enumerate(groups):
        def changed(*new):
            told = {(c, new[1]) for c in new[0]}
            return (changes, ever, confirmed, groups[:n] + (new,) + groups[n + 1:], read | told, sent, commands0, data0,
                    fell, lost)
        for collection, had in read:
            may = (starts(had, taken) or without == "after the deletions"
                   or without == "same past" and len(had) >= len(taken))
            known = collection in defs if without == "one for a number" else collection[0] in {c[0] for c in defs}
            if may and not known:
                yield changed(defs | {collection}, taken, commands, data)
        for collection in asked - commands:
            admitted = without == "own group first" or admits(defs, collection, without)
            if admitted and (collection, collection) not in data:
                yield changed(defs, taken, commands | {collection}, data)
        for gone in sent:
            collection = gone[-1]
            follows = {"in order": len(gone) > len(taken),
                       "same past": len(gone) == len(taken) + 1}.get(without, gone[:-1] == taken)
            # Another collection under this number: the group stops taking deletions, and says so.
            if follows and not any(c[0] == collection[0] and c != collection for c in defs):
                yield changed(defs - {collection}, gone, commands, frozenset(d for d in data if d[0] != collection))
        for meant in commands:
            yield changed(defs, taken, commands - {meant},
                          data | {(found, meant) for found in defs if found[0] == meant[0]})


def admits(defs, collection, without):
    return any(each == collection or without == "identity" and each[0] == collection[0] for each in defs)


CASES = {
    "all rules, creations only, 3 changes": dict(deletes=False, loses=True),
    "all rules, with deletion, 3 changes": dict(),
    "all rules, with deletion, 3 changes, the first group falls back, one other group": dict(falls=True, others=1),
} | {f"without '{rule}'": dict(without=rule, falls=rule in ("identity", "one for a number", "same past"),
                              deletes=rule not in FIRST_RELEASE, loses=rule == "only applied",
                              others=1 if rule == "same past" else 2, most={"in order": 4, "same past": 3}.get(rule, 2))
     for rule in RULES}


def report(case):
    states, stuck, wrong = run(**CASES[case])
    return f"{case}: " + (wrong if wrong else f"no contradiction in {states:,} states, {stuck:,} can never complete")


if __name__ == "__main__":
    with ProcessPoolExecutor(4) as pool:
        for line in pool.map(report, CASES):
            print(line, flush=True)
