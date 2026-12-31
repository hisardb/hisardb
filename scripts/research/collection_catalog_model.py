#!/usr/bin/env python3
"""ADR 0016 (proposed): every order of the steps that create and delete collections, for small cases.

python3 scripts/research/collection_catalog_model.py

One group decides the changes, and each group has a copy of them. A change is committed, brought to every group, and then
confirmed to the client. A message may arrive late and more than once, also after its sender has lost its role: every
change that was ever committed can reach any group at any moment. Writes are admitted by a leader and applied later.

It also counts the states from which a change can never complete any more: none, unless the catalog fell back.

The rules are tried together, and then without one of them each. Every rule left out must give a contradiction, or this
model does not show that the rule is needed. It has no leaders, terms or disks: that a group keeps what it has committed is
taken from Raft. Only the Python standard library is needed.
"""
from collections import deque

GROUPS = 3

RULES = {
    "in order": "a group takes only the change that follows its last one",
    "all groups": "a change is confirmed only when every group has it",
    "same past": "a change names the digest of all changes before it",
    "check at apply": "a write is checked again when it is applied",
    "own list": "a group admits writes only by what it has applied itself, not by what its node knows from another group",
}


def live(changes):
    """A change is its kind, the ID of the collection, and whether it was decided after the catalog fell back."""
    known = set()
    for kind, number, later in changes:
        if kind == "create":
            known.add((number, later))
        else:
            known = {each for each in known if each[0] != number}
    return known


def created(changes):
    return {(number, later) for kind, number, later in changes if kind == "create"}


def run(without, restores, most=3):
    """
    Returns (states, those that can never complete, the first contradiction or None).

    `restores`: the catalog may fall back to an older state once. `most`: how many changes there are.
    """
    # catalog, its confirmed changes, for each group (changes taken, writes on the way, IDs with data), sent, fallen back
    group = ((), frozenset(), frozenset())
    first = ((), 0, (group,) * GROUPS, frozenset(), False)
    seen, queue, before = {first}, deque([first]), {}
    while queue:
        state = queue.popleft()
        wrong = contradiction(state)
        if wrong:
            return len(seen), 0, wrong
        for following in steps(state, without, restores, most):
            before.setdefault(following, []).append(state)
            if following not in seen:
                seen.add(following)
                queue.append(following)
    ends = [state for state in seen if state[1] == len(state[0]) == most]
    can = set(ends)
    while ends:
        for state in before.get(ends.pop(), ()):
            if state not in can:
                can.add(state)
                ends.append(state)
    return len(seen), len(seen) - len(can), None


def contradiction(state):
    catalog, confirmed, groups, _, restored = state
    # A catalog that fell back is not expected to be right about the past, only never to confirm something wrong again.
    of_now = {each for each in created(catalog) if each[1] == restored}
    told, all_known = live(catalog[:confirmed]) & of_now, live(catalog)
    ever = created(catalog[:confirmed]) & of_now
    for n, (changes, writes, data) in enumerate(groups):
        have = live(changes)
        if writes - created(changes):
            return f"group {n} has a write in its log before the creation of its collection"
        for number in told & all_known:
            if number not in have:
                return f"group {n} does not know collection {number[0]}, whose creation was confirmed"
        for number in ever - told - all_known:
            if number in have:
                return f"group {n} serves collection {number[0]}, whose deletion was confirmed"
        if data - have:
            return f"group {n} keeps data of a collection that it does not know"
    return None


def steps(state, without, restores, most):
    catalog, confirmed, groups, sent, restored = state
    # The next change is decided when the one before it is confirmed. An ID is the next one that the catalog has not used.
    if confirmed == len(catalog) < most:
        used = [number for _, number, _ in catalog]
        choices = [("create", max(used, default=0) + 1, restored)]
        choices += [("delete", number, restored) for number, _ in live(catalog)]
        for change in choices:
            longer = catalog + (change,)
            yield longer, confirmed, groups, sent | {longer}, restored
    if confirmed < len(catalog):
        enough = 1 if without == "all groups" else GROUPS
        if sum(1 for changes, _, _ in groups if has(changes, catalog, without)) >= enough:
            yield catalog, confirmed + 1, groups, sent, restored
    if restores and not restored and catalog:
        yield catalog[:-1], min(confirmed, len(catalog) - 1), groups, sent, True
    for n, (changes, writes, data) in enumerate(groups):
        def changed(new):
            return catalog, confirmed, groups[:n] + (new,) + groups[n + 1:], sent, restored
        for history in sent:
            taken = take(changes, history, without)
            if taken is not None and taken != changes:
                yield changed((taken, writes, data & live(taken)))
        known = live(changes)
        if without == "own list":
            known = known.union(*(live(others) for others, _, _ in groups))
        for number in known:
            if number not in writes and number not in data:
                yield changed((changes, writes | {number}, data))
        for number in writes:
            applies = without == "check at apply" or number in live(changes)
            yield changed((changes, writes - {number}, data | {number} if applies else data))


def has(changes, catalog, without):
    """Whether the group answers that it has the last change of the catalog."""
    if without == "in order":
        return catalog[-1] in changes
    if without == "same past":
        return len(changes) >= len(catalog)
    return changes[:len(catalog)] == catalog


def take(changes, history, without):
    if without == "in order":
        # Each message by itself, the latest one wins.
        return changes + (history[-1],) if changes[-1:] != history[-1:] and len(changes) < 5 else None
    if len(history) != len(changes) + 1:
        return None
    if without != "same past" and history[:-1] != changes:
        return None
    return changes + (history[-1],)


if __name__ == "__main__":
    for restores, most in (False, 3), (True, 2):
        states, stuck, wrong = run(None, restores, most)
        print(f"all rules, {most} changes, catalog {'may fall back once' if restores else 'never falls back'}: "
              f"{states:,} states, {wrong or 'no contradiction'}, {stuck:,} can never complete")
        assert wrong is None
    for rule, text in RULES.items():
        _, _, wrong = run(rule, rule == "same past")
        print(f"without '{text}': {wrong or 'NOTHING FOUND'}")
        assert wrong is not None
