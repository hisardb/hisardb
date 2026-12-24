#!/usr/bin/env python3
"""Enumerates every order of the steps of the cross-group snapshot protocol of ADR 0013 (M2-02) on small cases.

Two or three groups, two rounds of markers, and a write in each group. A history is wrong if no single order of all
writes and scans keeps the apply order of each group, agrees with what each completed scan saw, and puts an operation
that had ended before another one began in front of it. The variants leave out one rule each; the model must find the
fault, or it proves nothing about the protocol.

Usage: python3 scripts/research/cross_group_hold_model.py
"""
import multiprocessing
import random
import sys
import time


class Case:
    """scans: list of (round, groups). Scans of one round share its pins. writes: the group of each write."""

    def __init__(self, groups, scans, writes, leader_change=None, expiry=False, after=()):
        self.groups, self.scans, self.writes = groups, scans, writes
        self.leader_change, self.expiry = leader_change, expiry
        self.after = dict(after)  # write -> the write whose answer its client waits for


RULES = dict(
    disjoint=True,        # a group holds for one round at a time; an older round ends the hold of a younger one
    wound_fails=True,     # the round whose hold was ended that way fails for its scans of that group
    wait_all_pins=True,   # a hold ends only when every pin of each scan that uses the group is known
    confirm=True,         # a second marker commits in the term of the pin after the last pin
    join_before_pin=True, # a scan joins only a round that has not sent a marker yet
    late_fails=True,      # a release that comes after the hold ended by its limit fails
)


def explore(case, walks=0, seconds=40, **changed):
    """Every order of the steps, or random ones for some seconds if walks is a seed."""
    rule = {**RULES, **changed}
    G, S, W = case.groups, case.scans, case.writes
    rounds = sorted({r for r, _ in S})
    users = {r: [s for s, (q, _) in enumerate(S) if q == r] for r in rounds}
    wants = {r: sorted({g for s in users[r] for g in S[s][1]}) for r in rounds}
    n = len(W)
    seen = set()
    random_, until = random.Random(walks), time.time() + seconds
    counts = dict(states=0, ends=0, completed=0)

    # State: started scans, scan end state, per (round, group): 0 none, (k, term) pinned after k writes; released;
    # confirmed; failed. Per group: applied writes, term, the round that holds with the position of its pin. Per
    # write: 0 idle, 1 invoked, 2 applied, 3 answered. Edges: real-time order between operations that matter.
    ops = n + len(S)

    def cyclic(state):
        started, ended, pin, _, _, applied, _, _, writes, before = state
        edge = [set() for _ in range(ops)]
        for a, b in before:
            edge[a].add(b)
        for g in range(G):
            for a, b in zip(applied[g], applied[g][1:]):
                edge[a].add(b)
        for s, (r, groups) in enumerate(S):
            if ended[s] != 1:
                continue
            for g in groups:
                k = pin[(r, g)][0] if isinstance(pin, dict) else dict(pin)[(r, g)][0]
                for i, w in enumerate(applied[g]):
                    if i < k:
                        edge[w].add(n + s)
                    else:
                        edge[n + s].add(w)
        color = [0] * ops

        def visit(v):
            color[v] = 1
            for u in edge[v]:
                if color[u] == 1 or color[u] == 0 and visit(u):
                    return True
            color[v] = 2
            return False

        return any(color[v] == 0 and visit(v) for v in range(ops))

    start = (tuple([0] * len(S)), tuple([0] * len(S)), (), frozenset(), frozenset(), tuple(() for _ in range(G)),
             tuple([0] * G), tuple([None] * G), tuple([0] * n), frozenset())
    stack = [start]
    seen.add(start)
    while stack:
        state = stack.pop()
        counts['states'] += 1
        started, ended, pin, released, confirmed, applied, term, hold, writes, before = state
        pins = dict(pin)
        nexts = []

        def push(**new):
            fields = dict(started=started, ended=ended, pin=pin, released=released, confirmed=confirmed,
                          applied=applied, term=term, hold=hold, writes=writes, before=before)
            fields.update(new)
            nexts.append(tuple(fields[k] for k in ('started', 'ended', 'pin', 'released', 'confirmed', 'applied',
                                                   'term', 'hold', 'writes', 'before')))

        done = [w for w in range(n) if writes[w] == 3] + [n + s for s in range(len(S)) if ended[s] == 1]

        def put(t, i, v):
            return t[:i] + (v,) + t[i + 1:]

        # A scan starts. Its round must not have sent a marker, unless the variant allows it.
        for s, (r, groups) in enumerate(S):
            if not started[s] and (not rule['join_before_pin'] or not any(q == r for q, _ in pins)):
                push(started=put(started, s, 1), before=before | {(d, n + s) for d in done})
        for r in rounds:
            live = [s for s in users[r] if started[s]]
            if not live:
                continue
            for g in sorted({g for s in live for g in S[s][1]}):
                holder = hold[g]
                if (r, g) not in pins:
                    # The first marker applies. The lower number is the older round.
                    if holder and rule['disjoint'] and holder[0] < r:
                        push(pin=tuple(sorted({**pins, (r, g): (-1, term[g])}.items())))
                    else:
                        lost = pins
                        if holder and rule['wound_fails'] and rule['disjoint']:
                            lost = {**pins, (holder[0], g): (-1, term[g])}
                        new = {**lost, (r, g): (len(applied[g]), term[g])}
                        push(pin=tuple(sorted(new.items())), hold=put(hold, g, (r, len(applied[g]))))
                    continue
                if (r, g) in released:
                    if rule['confirm'] and (r, g) not in confirmed and pins[(r, g)][1] == term[g]:
                        push(confirmed=confirmed | {(r, g)})
                    continue
                # The release: all pins of every live scan of the round that uses this group are known, or it failed.
                ready = all((r, h) in pins for s in live if g in S[s][1]
                            and not any(pins.get((r, x), (0,))[0] < 0 for x in S[s][1]) for h in S[s][1])
                if ready or not rule['wait_all_pins']:
                    # A leader that was replaced does not know it: it takes the release as if it still led.
                    stale = 0 <= pins[(r, g)][1] < term[g] and pins[(r, g)][0] >= 0
                    holds = holder is not None and holder[0] == r
                    new = pins
                    if not holds and not stale and rule['late_fails'] and pins[(r, g)][0] >= 0 and rule['disjoint']:
                        new = {**pins, (r, g): (-1, term[g])}
                    push(released=released | {(r, g)}, pin=tuple(sorted(new.items())),
                         hold=put(hold, g, None) if holds else hold)
        # A scan ends: all its groups are pinned, released and confirmed.
        for s, (r, groups) in enumerate(S):
            if started[s] and not ended[s] and all((r, g) in released for g in groups):
                if any(pins[(r, g)][0] < 0 for g in groups):
                    push(ended=put(ended, s, 2))
                elif not rule['confirm'] or all((r, g) in confirmed for g in groups):
                    push(ended=put(ended, s, 1))
        for g in range(G):
            if case.expiry and hold[g] and hold[g][0] == rounds[-1]:
                push(hold=put(hold, g, None))
            if case.leader_change == g and term[g] == 0:
                # The new leader holds nothing, and it can answer whatever was applied.
                push(term=put(term, g, 1), hold=put(hold, g, None))
        for w, g in enumerate(W):
            if writes[w] == 0 and (w not in case.after or writes[case.after[w]] == 3):
                push(writes=put(writes, w, 1), before=before | {(d, w) for d in done})
            elif writes[w] == 1:
                push(writes=put(writes, w, 2), applied=put(applied, g, applied[g] + (w,)))
            elif writes[w] == 2 and not (hold[g] and applied[g].index(w) >= hold[g][1]):
                push(writes=put(writes, w, 3))
        if any(e == 1 for e in ended) and cyclic(state):
            return counts, state
        if not nexts:
            counts['ends'] += 1
            counts['completed'] += sum(e == 1 for e in ended)
        if walks:
            if time.time() < until:
                stack.append(random_.choice(nexts) if nexts else start)
            continue
        for new in nexts:
            if new not in seen:
                seen.add(new)
                stack.append(new)
    return counts, None


CASES = {
    'two rounds, two groups': Case(2, [(0, (0, 1)), (1, (0, 1))], [0, 1]),
    'two rounds, a client that writes to both groups': Case(2, [(0, (0, 1)), (1, (0, 1))], [0, 1], after=[(1, 0)]),
    'two rounds, a leader change': Case(2, [(0, (0, 1)), (1, (0, 1))], [0, 1], leader_change=0),
    'two rounds, the limit ends a hold': Case(2, [(0, (0, 1)), (1, (0, 1))], [0, 1], expiry=True, after=[(1, 0)]),
    'one round, a leader change, writes in order': Case(2, [(0, (0, 1))], [0, 1, 0], leader_change=0, after=[(1, 0)]),
    'a round shared by two scans of other groups': Case(3, [(0, (0, 1)), (0, (1, 2))], [0, 1, 2]),
}
WALKS = {
    'three rounds, three groups, a leader change, limits': Case(
        3, [(0, (0, 1)), (0, (1, 2)), (1, (0, 1, 2)), (2, (0, 2))], [0, 1, 2, 0], leader_change=1, expiry=True,
        after=[(3, 1)]),
}
VARIANTS = {
    'several holds at once in a group': (dict(disjoint=False), 'two rounds, two groups'),
    'an ended younger round still counts': (dict(wound_fails=False, late_fails=False), 'two rounds, two groups'),
    'a hold ends before all pins are known': (dict(wait_all_pins=False), 'two rounds, a client that writes to both groups'),
    'no second marker': (dict(confirm=False), 'one round, a leader change, writes in order'),
    'a scan joins a round that has pinned': (dict(join_before_pin=False), 'a round shared by two scans of other groups'),
    'a late release still counts': (dict(late_fails=False), 'two rounds, the limit ends a hold'),
}


def run(job):
    kind, name, case, changed = job
    began = time.time()
    counts, wrong = explore(WALKS[case] if case in WALKS else CASES[case], **changed)
    if kind == 'walk':
        return wrong is not None, (f"{'WRONG' if wrong else 'ok':6} {name}, random orders, seed {changed['walks']}:"
                                   f" {counts['states']} steps, {counts['completed']} completed scans in"
                                   f" {counts['ends']} walks" + (f'\n       {wrong}' if wrong else ''))
    if kind == 'case':
        return wrong is not None, (f"{'WRONG' if wrong else 'ok':6} {name}: {counts['states']} states,"
                                   f" {counts['completed']} completed scans in {counts['ends']} ends,"
                                   f" {time.time() - began:.1f} s" + (f'\n       {wrong}' if wrong else ''))
    return wrong is None, f"{'found' if wrong else 'MISSED':6} without the rule: {name}"


def main():
    jobs = [('case', name, name, {}) for name in CASES]
    jobs += [('walk', name, name, {'walks': seed}) for name in WALKS for seed in (1, 2, 3, 4)]
    jobs += [('variant', name + ' (random orders)', next(iter(WALKS)), {**changed, 'walks': 5})
             for name, (changed, _) in VARIANTS.items()]
    jobs += [('variant', name, case, changed) for name, (changed, case) in VARIANTS.items()]
    bad = 0
    with multiprocessing.Pool(4) as pool:
        for failed, line in pool.imap(run, jobs):
            bad += failed
            print(line, flush=True)
    sys.exit(bad)


if __name__ == '__main__':
    main()
