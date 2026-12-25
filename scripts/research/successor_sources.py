#!/usr/bin/env python3
"""Who has to give the state to a voter that cannot get it from its own group (M2B-03d, ADR 0014 decision 5)?

Enumerates one step of a range from the group {a, b, c} to {a, b, d}, with permanent failures of nodes at every moment,
and compares two rules for a voter that is named by the step and has not begun:
  wide:   it takes the state from any voter that has applied the last entry S, or that has begun in the next group
  narrow: it takes the state only from a voter that has begun in the next group

A state is what is durable or known: who has S in its log, who knows that S is committed, who has begun in the next group,
who is alive. Everything that can happen does so in every order. A state is stuck if nothing more can happen, S is
committed, and fewer than two voters of the next group that are alive have begun.

Simplifications: S is the last entry; an election needs two voters that have not left the old group; a leader without a
majority may still tell a follower that S is committed, or may not; the third voter is dead from the beginning, or not.
"""

OLD = frozenset("abc")
NEW = frozenset("abd")
STAY = OLD & NEW


def closure(state, rule, failures):
    """The states that one more event leads to. Returns pairs of event and state, with whether the event is certain."""
    log, known, begun, alive, left = state
    members = (OLD - begun) & alive
    # The commit of S: two logs have it. A leader that has S and a second voter bring it to every member.
    if len(members) >= 2 and members & log:
        for node in members - log:
            yield "append", True, (log | {node}, known, begun, alive, left)
        if len(log) >= 2:
            for node in members & log - known:
                yield "commit", True, (log, known | {node}, begun, alive, left)
    if len(log) >= 2 and members & known:
        for node in members & log - known:
            yield "last message", False, (log, known | {node}, begun, alive, left)
    for node in STAY & known & alive - begun:
        yield "begin", True, (log, known, begun | {node}, alive, left)
    sources = begun & alive if rule == "narrow" else (begun | known) & alive
    for node in NEW & alive - begun:
        if sources - {node}:
            yield "fetch", True, (log, known, begun | {node}, alive, left)
    if left:
        for node in alive:
            yield "fail", False, (log, known, begun, alive - {node}, left - 1)


def explore(rule, dead, failures):
    start = [(frozenset(leader), frozenset(), frozenset(), frozenset("abcd") - dead, failures) for leader in OLD - dead]
    seen, work, stuck = set(start), list(start), set()
    while work:
        state = work.pop()
        moves = list(closure(state, rule, failures))
        for _, _, following in moves:
            if following not in seen:
                seen.add(following)
                work.append(following)
        log, known, begun, alive, _ = state
        if not any(certain for _, certain, _ in moves) and len(log) >= 2 and len(begun & alive) < 2:
            stuck.add(state)
    return seen, stuck


def text(state):
    log, known, begun, alive, _ = state
    name = lambda nodes: "".join(sorted(nodes)) or "-"
    return f"log={name(log)} known={name(known)} begun={name(begun)} alive={name(alive)}"


for dead in (frozenset(), frozenset("c")):
    for failures in (0, 1, 2):
        states, wide = explore("wide", dead, failures)
        others, narrow = explore("narrow", dead, failures)
        print(f"c {'dead' if dead else 'alive'}, failures {failures}: states {len(states)}/{len(others)},"
              f" stuck wide {len(wide)}, narrow {len(narrow)}")
        for state in sorted(set(map(text, narrow)) - set(map(text, wide))):
            print("   only narrow:", state)
        if failures < 2:
            for state in sorted(set(map(text, wide))):
                print("   both:", state)
