#!/usr/bin/env python3
"""Who has to give the state to a voter that joins a later group (M2B-03d, ADR 0014 decision 5)?

A range goes from the voters {a, b, c} to {a, b, d}, and then, if the enumeration has two steps, to every group that keeps
two of these and adds a new voter e. Nodes fail for good at any moment. Three rules say where a voter that is named in a
later group and has not begun there gets the state:
  wide:   from any living voter that has applied the last entry before that group, or that has begun in it (ADR 0014)
  narrow: from a living voter that has begun in that group
  path:   as narrow, but for every later group that names the voter, not only for the newest one. A voter that the next
          group does not name stays in its group and gives the state there. One that goes on gives only the state of its
          newest group.
  code:   as path, and also for a voter that the newest group does not name, if the voter that gives the state does not
          know yet that its group has ended. This is what the implementation does.

A state is what is durable or known: for each step who has its last entry S in the log and who knows that it is committed,
in which group each voter has begun last, who is alive. Everything that can happen does so in every order. A state is stuck
if nothing more can happen and fewer than two living voters of the newest committed group have begun in it.

Simplifications: S is the last entry; an election needs two voters that are in the old group now; a leader without a
majority may still tell a follower that S is committed, or may not; a step is proposed once two voters serve, also if the
third one has not begun. With `caught_up` the second step waits until the two voters that it keeps have begun.
"""
from itertools import combinations
from sys import argv

FIRST = frozenset("abc")
SECOND = frozenset("abd")


def sources(rule, target, node, begun, known, alive, groups):
    """Whether somebody gives the state of group number `target` to `node`."""
    for other in alive - {node}:
        if begun.get(other) == target:
            return True
        if rule == "wide" and other in known[target - 1] and begun.get(other) == target - 1:
            return True
    return False


def moves(state, rule, groups, caught_up):
    """(certain, next state) for each event. `proposed` counts the steps whose last entry is in some log."""
    logs, knows, begun_items, alive, left = state
    begun = dict(begun_items)
    steps = len(groups) - 1

    def pack(l=logs, k=knows, b=None, al=alive, le=left):
        return (l, k, tuple(sorted((b or begun).items())), al, le)

    for s in range(steps):
        group, following = groups[s], groups[s + 1]
        members = frozenset(n for n in group & alive if begun.get(n) == s + 1)
        log, known = logs[s], knows[s]
        if not log:
            # The step is proposed: only once this group serves.
            if len(members) >= 2 and (not caught_up or s == 0 or (group & following) <= members):
                for leader in members:
                    yield True, pack(l=logs[:s] + (frozenset(leader),) + logs[s + 1:])
            continue
        if len(members) >= 2 and members & log:
            for node in members - log:
                yield True, pack(l=logs[:s] + (log | {node},) + logs[s + 1:])
            if len(log) >= 2:
                for node in members & log - known:
                    yield True, pack(k=knows[:s] + (known | {node},) + knows[s + 1:])
        if len(log) >= 2 and members & known:
            for node in members & log - known:
                yield False, pack(k=knows[:s] + (known | {node},) + knows[s + 1:])
        for node in members & known & following:
            yield True, pack(b={**begun, node: s + 2})
    committed = 1 + sum(1 for log in logs if len(log) >= 2)
    for node in alive:
        now = begun.get(node, 0)
        if node not in groups[committed - 1] and rule != "code":
            continue
        for target in range(committed, max(now, 1), -1):
            if target != committed and rule not in ("path", "code"):
                break
            # Who may give the state to a voter that the newest group does not name.
            givers = alive if node in groups[committed - 1] or target > steps else alive - knows[target - 1]
            if node in groups[target - 1] and sources(rule, target, node, begun,
                    {i + 1: knows[i] for i in range(steps)}, givers, groups):
                learned = knows
                if target <= steps and any(begun.get(o) == target and o in knows[target - 1] for o in givers - {node}):
                    # The state holds the end of that group, so the voter goes on by itself.
                    learned = knows[:target - 1] + (knows[target - 1] | {node},) + knows[target:]
                yield True, pack(k=learned, b={**begun, node: target})
    if left:
        for node in alive:
            yield False, pack(al=alive - {node}, le=left - 1)


def explore(rule, groups, dead, failures, caught_up):
    steps = len(groups) - 1
    nodes = frozenset().union(*groups)
    empty = (frozenset(),) * steps
    start = (empty, empty, tuple((n, 1) for n in sorted(groups[0])), nodes - dead, failures)
    seen, work, stuck = {start}, [start], set()
    while work:
        state = work.pop()
        following = list(moves(state, rule, groups, caught_up))
        for _, nxt in following:
            if nxt not in seen:
                seen.add(nxt)
                work.append(nxt)
        logs, _, begun, alive, _ = state
        committed = 1 + sum(1 for log in logs if len(log) >= 2)
        serving = [n for n, g in begun if g == committed and n in alive]
        if committed > 1 and not any(certain for certain, _ in following) and len(serving) < 2:
            stuck.add(state)
    return seen, stuck


def text(state):
    logs, knows, begun, alive, _ = state
    name = lambda nodes: "".join(sorted(nodes)) or "-"
    return (f"log={','.join(map(name, logs))} known={','.join(map(name, knows))} "
            f"in={' '.join(n + str(g) for n, g in begun)} alive={name(alive)}")


def has_majority(state, groups):
    """Whether the newest committed group still has two living voters, so that some rule could help."""
    logs, _, _, alive, _ = state
    committed = 1 + sum(1 for log in logs if len(log) >= 2)
    return len(groups[committed - 1] & alive) >= 2


def report(title, groups, dead, failures, caught_up=False):
    results = {rule: explore(rule, groups, dead, failures, caught_up) for rule in ("wide", "narrow", "path", "code")}
    counts = {rule: sum(1 for s in stuck if has_majority(s, groups)) for rule, (_, stuck) in results.items()}
    print(f"{title}, failures {failures}: stuck although two voters live: "
          + ", ".join(f"{rule} {count}" for rule, count in counts.items()) + "; stuck where the wide rule goes on: "
          + ", ".join(f"{rule} {sum(1 for s in results[rule][1] if has_majority(s, groups) and any(c for c, _ in moves(s, 'wide', groups, caught_up)))}"
                      for rule in ("narrow", "path", "code")))
    if "-v" in argv:
        for rule, (_, stuck) in results.items():
            for line in sorted({text(s) for s in stuck if has_majority(s, groups)})[:6]:
                print("  ", rule, line)


for dead in (frozenset(), frozenset("c")):
    for failures in (0, 1, 2):
        report(f"one step, c {'dead' if dead else 'alive'}", (FIRST, SECOND), dead, failures)
for caught_up in (False, True):
    for kept in combinations("abd", 2):
        third = frozenset(kept) | {"e"}
        for dead in (frozenset(), frozenset("c")):
            for failures in (0, 1, 2):
                report(f"two steps, then {''.join(sorted(third))}{', caught up' if caught_up else ''}, c "
                       f"{'dead' if dead else 'alive'}", (FIRST, SECOND, third), dead, failures, caught_up)
