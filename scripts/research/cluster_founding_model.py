#!/usr/bin/env python3
"""M3-07: tries every order of the steps of founding a cluster with one command (ADR 0015 decision 6).

The rules:
  1. A command asks for the highest number that a node has promised, and draws one with the next round. Two commands may
     draw the same round, but never the same number. Every node of the map promises to follow no lower number and no other
     one of the same round, and answers with its mark. Then the command asks every node again. From then on a node follows a command only while it
     still knows the promise to exactly this one, because a node that has lost its disk has forgotten it.
  2. If no node is finished, every node throws away what an earlier founding left. When all have, every node creates its
     voters. When the voters of every range have the first entry, every node writes "finished". When all have, every node
     writes "open".
  3. If a node is finished or open, nothing is created. The other nodes take the mark over. Then every node writes "open".
  4. A node serves clients only when it is open.
  5. A node without a mark, and one that is finished, take over "open" from any node that has it.

Commands may stop at any point and overlap. Disks may be lost at any point. A step that a command sends late is the same as
a command that waits before it.

Checked in every state: once a node has served, no range gets a first entry a second time, and no voter with data is
thrown away. No two foundings that create voters have the same round, because their groups start in a term that comes
from it (M3-08c). A node with voters that takes the mark over has the first entry in all of them, so it removes none. And from every state one more command, alone, opens the cluster, and a voter is missing only on a node that has
lost its disk since it got its voters. If the disks of all nodes are lost, nothing remembers the cluster: that case is
shown as the known limit.

  python3 scripts/research/cluster_founding_model.py            the rules, then each broken variant, which must fail
"""
import sys
from collections import deque, namedtuple
from concurrent.futures import ProcessPoolExecutor

NONE, BEGUN, FINISHED, OPEN = range(4)
# A voter is (its ID, the IDs that it has fixed or None, has it begun, has it the first entry).
Node = namedtuple('Node', 'promised mark number voters losses lost')
# done: the nodes that have confirmed the phase. finished: whether an answer in PROMISE or CONFIRM said so.
# number: (its round, which command), or None before it is drawn.
Command = namedtuple('Command', 'phase done finished number')
# created: the numbers of the commands for which a node has created voters.
State = namedtuple('State', 'nodes commands losses served created')
PROMISE, CONFIRM, DISCARD, CREATE, WAIT, FINISH, OPENING, ADOPT, DEAD = range(9)
NOTHING = (0, 0)
FRESH = Command(PROMISE, frozenset(), False, None)


class Broken(Exception):
    pass


class Model:
    def __init__(self, ranges, nodes, commands, losses, without=None):
        self.ranges, self.count, self.commands, self.losses, self.without = ranges, nodes, commands, losses, without

    def start(self):
        node = Node(NOTHING, NONE, NOTHING, (None,) * len(self.ranges), 0, False)
        return State((node,) * self.count, (FRESH,) * self.commands, self.losses,
                     (None,) * len(self.ranges), frozenset())

    # What a node does by itself: the founding of each range as in ADR 0014 decision 4.

    def own_steps(self, state):
        if any(node.mark == OPEN for node in state.nodes):
            for n, node in enumerate(state.nodes):
                if node.mark in (NONE, FINISHED):
                    yield self.node(state, n, node._replace(mark=OPEN))
        for r, members in enumerate(self.ranges):
            voters = [state.nodes[n].voters[r] for n in members]
            for n in members:
                voter = state.nodes[n].voters[r]
                if voter is None:
                    continue
                name, fixed, begun, entry = voter
                others = [state.nodes[m].voters[r] for m in members if m != n]
                if fixed is None and None not in others:
                    yield self.voter(state, n, r, (name, frozenset(v[0] for v in voters), False, False))
                if fixed is not None and not begun and name in fixed and (
                        all(v is not None and v[1] == fixed for v in others)
                        or any(v is not None and v[1] == fixed and v[2] for v in others)):
                    yield self.voter(state, n, r, (name, fixed, True, False))
                if begun and not entry and (all(v is not None and v[1] == fixed and v[2] for v in others)
                                            or any(v is not None and v[1] == fixed and v[3] for v in others)):
                    if state.served[r] is not None and state.served[r] != fixed:
                        raise Broken('a range that has served is founded again')
                    yield self.voter(state, n, r, (name, fixed, True, True))

    def voter(self, state, n, r, voter):
        node = state.nodes[n]
        return self.node(state, n, node._replace(voters=node.voters[:r] + (voter,) + node.voters[r + 1:]))

    @staticmethod
    def node(state, n, node):
        return state._replace(nodes=state.nodes[:n] + (node,) + state.nodes[n + 1:])

    # What a command asks a node to do. None: refused, and the command stops.

    def answer(self, state, number, phase, n):
        node = state.nodes[n]
        if self.without != 'promise' and (node.promised > number or phase != PROMISE and node.promised != number):
            return None
        if self.without not in ('own round', 'promise') and node.promised[0] == number[0] and node.promised != number:
            return None
        node = node._replace(promised=max(number, node.promised))
        empty = (None,) * len(self.ranges)
        if phase in (PROMISE, CONFIRM):
            return node
        if phase == DISCARD:
            if node.mark >= FINISHED:
                return None
            for r, voter in enumerate(node.voters):
                if voter is not None and voter[3] and state.served[r] is not None:
                    raise Broken('a voter with data is thrown away')
            return node._replace(mark=NONE, number=NOTHING, voters=empty)
        if phase == CREATE:
            if node.mark != NONE and (self.without != 'throw away first' or node.mark >= FINISHED):
                return None
            return node._replace(lost=False, mark=BEGUN, number=number, voters=tuple(
                ((n, number, node.losses), None, False, False) if n in members else None for members in self.ranges))
        if phase == WAIT:
            return node if node.mark == BEGUN and node.number == number and self.complete(node, n) else None
        if phase == FINISH:
            if node.mark != BEGUN or node.number != number or not self.complete(node, n):
                return None
            return node._replace(mark=FINISHED)
        if phase == ADOPT:
            if node.mark >= FINISHED:
                return node
            if node.mark == BEGUN and not self.complete(node, n):
                raise Broken('a node takes the mark over while a voter has no first entry')
            return node._replace(mark=FINISHED)
        if phase == OPENING:
            return node._replace(mark=OPEN) if node.mark >= FINISHED else None
        raise AssertionError(phase)

    def complete(self, node, n):
        return all(node.voters[r] is not None and node.voters[r][3] for r, m in enumerate(self.ranges) if n in m)

    def following(self, command):
        if command.phase == PROMISE and self.without != 'confirm':
            return CONFIRM
        if command.phase in (PROMISE, CONFIRM):
            return ADOPT if command.finished else CREATE if self.without == 'throw away first' else DISCARD
        if command.phase == FINISH or command.phase == ADOPT:
            return OPENING
        if command.phase == CREATE and self.without == 'wait':
            return FINISH
        return {DISCARD: CREATE, CREATE: WAIT, WAIT: FINISH, OPENING: DEAD}[command.phase]

    def draw(self, state, k):
        """Command k asks all nodes for the highest number and draws the next one."""
        number = (1, 1) if self.without == 'own number' else (max(node.promised[0] for node in state.nodes) + 1, k + 1)
        return state._replace(commands=state.commands[:k] + (state.commands[k]._replace(number=number),)
                              + state.commands[k + 1:])

    def ask(self, state, k, n):
        """Command k asks node n. A refusal in WAIT only means that it is too early."""
        command = state.commands[k]
        answered = self.answer(state, command.number, command.phase, n)
        if answered is None:
            if command.phase == WAIT:
                return None
            following = Command(DEAD, frozenset(), False, command.number)
        else:
            if command.phase == CREATE:
                if any(other != command.number and other[0] == command.number[0] for other in state.created):
                    raise Broken('two foundings start in the same term')
                state = state._replace(created=state.created | {command.number})
            state = self.node(state, n, answered)
            done = command.done | {n}
            finished = command.finished or command.phase in (PROMISE, CONFIRM) and answered.mark >= FINISHED
            following = Command(command.phase, done, finished, command.number)
            early = self.without == 'open waits for all' and command.phase in (FINISH, ADOPT)
            if len(done) == self.count or early:
                phase = self.following(following)
                following = Command(phase, frozenset(), finished and phase == CONFIRM, command.number)
        state = state._replace(commands=state.commands[:k] + (following,) + state.commands[k + 1:])
        return self.serve(state)

    def serve(self, state):
        """Clients may write to every range of a node that is open, and the write is there once two voters have it."""
        served = list(state.served)
        for r, members in enumerate(self.ranges):
            if served[r] is None and any(state.nodes[n].mark == OPEN and state.nodes[n].voters[r] is not None
                                         and state.nodes[n].voters[r][3] for n in members):
                served[r] = next(state.nodes[n].voters[r][1] for n in members if state.nodes[n].mark == OPEN
                                 and state.nodes[n].voters[r] is not None)
        return state._replace(served=tuple(served))

    def steps(self, state):
        yield from map(self.serve, self.own_steps(state))
        for k, command in enumerate(state.commands):
            if command.phase == DEAD:
                continue
            if command.number is None:
                yield self.draw(state, k)
                continue
            for n in range(self.count):
                if n not in command.done:
                    following = self.ask(state, k, n)
                    if following is not None:
                        yield following
        if state.losses:
            for n, node in enumerate(state.nodes):
                if node.promised != NOTHING or node.mark:
                    yield self.node(state, n, Node(NOTHING, NONE, NOTHING, (None,) * len(self.ranges), node.losses + 1, True))._replace(
                        losses=state.losses - 1)

    def finishes(self, state):
        """One more command, alone. It must open the cluster and keep every voter that has the first entry."""
        lives = any(node.mark >= FINISHED for node in state.nodes)
        k = len(state.commands)
        state = state._replace(commands=state.commands + (FRESH,))
        state = self.draw(state, k)
        while state.commands[k].phase != DEAD:
            progress = False
            for following in self.own_steps(state):
                state, progress = self.serve(following), True
                break
            if progress:
                continue
            for n in range(self.count):
                if n not in state.commands[k].done:
                    following = self.ask(state, k, n)
                    if following is not None:
                        state, progress = following, True
                        break
            if not progress:
                raise Broken('one more command does not get on in phase %d: %s' % (state.commands[k].phase, state.nodes,))
        if any(node.mark != OPEN for node in state.nodes):
            raise Broken('one more command does not open the cluster: %s' % (state.nodes,))
        if any(not self.complete(node, n) and not (lives and node.lost) for n, node in enumerate(state.nodes)):
            raise Broken('a voter is missing on a node that has its disk: %s' % (state.nodes,))

    def run(self, limit):
        first = self.start()
        seen, todo = {first}, deque([first])
        while todo:
            state = todo.popleft()
            self.finishes(state)
            for following in self.steps(state):
                if following not in seen:
                    seen.add(following)
                    todo.append(following)
            if len(seen) > limit:
                return len(seen), False
        return len(seen), True


ONE = ([(0, 1, 2)], 3)
TWO = ([(0, 1, 2), (1, 2, 3)], 4)


CASES = (('one range, two commands, two lost disks', ONE, 2, 2), ('one range, three commands, one lost disk', ONE, 3, 1),
         ('two ranges on four nodes, one command, three lost disks', TWO, 1, 3),
         ('two ranges on four nodes, two commands, one lost disk', TWO, 2, 1))


def check(case):
    limit, name, (ranges, nodes), commands, losses, without = case
    try:
        states, whole = Model(ranges, nodes, commands, losses, without).run(limit)
        return name, True, f'{states:,} states, {"all" if whole else "stopped at the limit"}, no contradiction'
    except Broken as broken:
        return name, False, str(broken).split(':')[0]


def main():
    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    jobs = [(limit, *case, None) for case in CASES]
    jobs += [(limit, f'without "{rule}"', ONE, 2, 2, rule) for rule in (
        'own number', 'own round', 'promise', 'confirm', 'throw away first', 'wait', 'open waits for all')]
    jobs.append((limit, 'all disks lost, the known limit', ONE, 1, 3, None))
    failed = False
    with ProcessPoolExecutor(4) as pool:
        for k, (name, sound, result) in enumerate(pool.map(check, jobs)):
            expected = sound if k < len(CASES) else not sound
            failed |= not expected
            print(f'{name}: {result}{"" if expected else "  <-- NOT EXPECTED"}', flush=True)
    sys.exit(failed)


if __name__ == '__main__':
    main()
