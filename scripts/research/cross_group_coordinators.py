#!/usr/bin/env python3
"""Compares rules for coordinators that meet each other in cross-group snapshots (ADR 0013, M2-02). A simulation.

Every node takes scans. It assumes the times of messages and commits; it measures no HisarDB. It answers one question:
how do the time to a snapshot, and the share of the time that a group holds replies, grow with the number of nodes
that take scans? Safety is not part of it (cross_group_hold_model.py).

random   each node coordinates its own scans; a group that holds for another round refuses, and the round tries again
         after a pause of random length that doubles up to a limit
ticket   each node coordinates its own scans; a scan keeps one number over all attempts, and a group that has heard
         of an older one takes no younger one until the older has its snapshot; a refused round first asks the
         groups, without a hold, until all are free for it (the design, if there are several coordinators)
ordered  each node pins one group after the other in the order of the map and waits in each for its turn
single   one node coordinates for all; scans that wait go together (the design)

Usage: python3 scripts/research/cross_group_coordinators.py [seconds of simulated time]
       python3 scripts/research/cross_group_coordinators.py two [seconds]
The second form has two coordinators that never hear of each other, and one slow group.
"""
import heapq
import multiprocessing
import random
import sys

GROUPS = 12


class Sim:
    def __init__(self, rule, nodes, rate, one_way, share, seed, seconds, slow=0.0, jitter=True, spread=False):
        self.rule, self.nodes, self.rate, self.one_way, self.share = rule, nodes, rate, one_way, share
        self.slow, self.jitter, self.spread = slow, jitter, spread
        self.random = random.Random(seed)
        self.counter = [0] * nodes          # the highest number that a coordinator has heard of
        self.heard = [0] * GROUPS           # and a group
        self.kept = [None] * GROUPS         # the oldest number a group has heard of, and until when it keeps its place
        self.tries = []
        self.end = seconds * 1000.0
        self.now, self.queue, self.serial = 0.0, [], 0
        self.holder = [None] * GROUPS       # the round a group holds for
        self.held_since = [0.0] * GROUPS
        self.free_at = [0.0] * GROUPS       # with a limit for the share, the next hold begins no earlier
        self.line = [[] for _ in range(GROUPS)]
        self.held = [0.0] * GROUPS
        self.latency, self.attempts, self.refused, self.arrived = [], 0, 0, 0
        self.waiting = [[] for _ in range(nodes)]
        self.running = [None] * nodes

    def at(self, delay, what, *args):
        self.serial += 1
        heapq.heappush(self.queue, (self.now + delay, self.serial, what, args))

    def message(self, a, b):
        """One way between two nodes; group g is led by node g modulo nodes."""
        return 0.05 if a == b else self.one_way * (self.random.uniform(0.9, 1.3) if self.jitter else 1)

    def commit(self, g=None):
        if g == GROUPS - 1 and self.slow:
            return self.slow * (self.random.uniform(0.8, 1.2) if self.jitter else 1)
        if not self.jitter:
            return 2 * self.one_way + 1
        # One round trip to a follower and a sync; now and then a slow sync.
        sync = self.random.lognormvariate(0.0, 0.5)
        return 2 * self.one_way + sync + (self.random.uniform(5, 30) if self.random.random() < 0.01 else 0)

    def run(self):
        for node in range(self.nodes):
            self.at(self.random.expovariate(self.rate / 1000.0), self.arrive, node)
        while self.queue:
            when, _, what, args = heapq.heappop(self.queue)
            if when > self.end:
                break
            self.now = when
            what(*args)
        return self

    def arrive(self, node):
        self.arrived += 1
        place = 0 if self.rule == 'single' else node
        self.at(self.message(node, place) if place != node else 0, self.join, place, self.now)
        self.at(self.random.expovariate(self.rate / 1000.0), self.arrive, node)

    def join(self, place, since):
        self.waiting[place].append(since)
        self.begin(place)

    def begin(self, node):
        if self.running[node] is None and self.waiting[node]:
            scans, self.waiting[node] = self.waiting[node], []
            wait = max(0.0, max(self.free_at) - self.now) if self.rule == 'single' else 0.0
            self.counter[node] += 1
            # A round may read a part of the groups; the parts overlap.
            first = self.random.randrange(GROUPS - 3) if self.spread else 0
            groups = list(range(first, first + 4)) if self.spread else list(range(GROUPS))
            self.running[node] = dict(node=node, scans=scans, ticket=(self.counter[node], node), tries=0, groups=groups)
            self.at(wait, self.attempt, self.running[node])

    def attempt(self, scan):
        self.attempts += 1
        scan['tries'] += 1
        scan['pins'], scan['answers'], scan['lost'], scan['try'] = set(), 0, False, scan['tries']
        for g in scan['groups'] if self.rule != 'ordered' else (0,):
            self.send_pin(scan, g)

    def send_pin(self, scan, g):
        self.at(self.message(scan['node'], g % self.nodes), self.arrives, scan, g, scan['tries'])

    def arrives(self, scan, g, attempt):
        if self.rule == 'ticket':
            self.keep(scan, g)
        self.at(self.commit(g), self.pin, scan, g, attempt)

    def keep(self, scan, g):
        self.heard[g] = max(self.heard[g], scan['ticket'][0])
        kept = self.kept[g]
        if kept is None or kept[1] < self.now or scan['ticket'] <= kept[0]:
            self.kept[g] = (scan['ticket'], self.now + 1000.0)

    def ask(self, scan):
        scan['waits'] = []
        for g in scan['groups']:
            self.at(self.message(scan['node'], g % self.nodes), self.asked, scan, g)

    def asked(self, scan, g):
        self.keep(scan, g)
        wait = max(0.0, self.free_at[g] - self.now)
        if self.holder[g] is not None or self.kept[g][0] != scan['ticket']:
            wait = max(wait, 5.0)
        self.at(self.message(g % self.nodes, scan['node']), self.told, scan, wait)

    def told(self, scan, wait):
        scan['waits'].append(wait)
        if len(scan['waits']) == len(scan['groups']):
            if max(scan['waits']) > 0:
                self.at(max(scan['waits']), self.ask, scan)
            else:
                self.attempt(scan)

    def pin(self, scan, g, attempt):
        if attempt != scan['tries'] or scan.get('done'):
            return
        other = self.holder[g]
        if other is not None and other is not scan or self.now < self.free_at[g]:
            if self.rule == 'ordered':
                self.line[g].append((scan, attempt))
                if other is None:
                    self.at(self.free_at[g] - self.now, self.next_in_line, g)
                return
            self.at(self.message(g % self.nodes, scan['node']), self.answer, scan, g, attempt, False)
            return
        if self.rule == 'ticket' and self.kept[g] is not None and self.kept[g][1] >= self.now and self.kept[g][0] < scan['ticket']:
            self.at(self.message(g % self.nodes, scan['node']), self.answer, scan, g, attempt, False)
            return
        self.holder[g], self.held_since[g] = scan, self.now
        scan['pins'].add(g)
        self.at(self.message(g % self.nodes, scan['node']), self.answer, scan, g, attempt, True)

    def next_in_line(self, g):
        if self.holder[g] is None and self.line[g] and self.now >= self.free_at[g]:
            scan, attempt = self.line[g].pop(0)
            self.pin(scan, g, attempt)

    def let_go(self, g, pause=True):
        if self.holder[g] is not None:
            length = self.now - self.held_since[g]
            self.held[g] += length
            self.holder[g] = None
            if pause and self.share < 1:
                self.free_at[g] = self.now + length * (1 / self.share - 1)
            if self.line[g]:
                self.at(max(0.0, self.free_at[g] - self.now), self.next_in_line, g)

    def answer(self, scan, g, attempt, pinned):
        if attempt != scan['tries']:
            return
        scan['answers'] += 1
        self.counter[scan['node']] = max(self.counter[scan['node']], self.heard[g])
        scan['lost'] |= not pinned
        if self.rule == 'ordered' and g + 1 < GROUPS:
            self.send_pin(scan, g + 1)
        if scan['answers'] < len(scan['groups']):
            return
        if scan['lost']:
            # The groups it did pin hear of it, and it tries again.
            self.refused += 1
            for h in list(scan['pins']):
                self.at(self.message(scan['node'], h % self.nodes), self.release, scan, h)
            if self.rule == 'random':
                pause = self.random.uniform(0, min(200.0, 5.0 * 2 ** scan['tries']))
                self.at(2 * self.one_way + pause, self.attempt, scan)
            elif self.rule == 'ticket':
                self.ask(scan)
            else:
                self.at(2 * self.one_way + max(0.0, max(self.free_at) - self.now), self.attempt, scan)
            return
        for h in scan['groups']:
            self.at(self.message(scan['node'], h % self.nodes), self.release, scan, h, True)
        self.tries.append(scan['tries'])
        self.at(max(self.message(scan['node'], h % self.nodes) * 2 + self.commit(h) for h in scan['groups']),
                self.finish, scan)

    def release(self, scan, g, complete=False):
        if complete and self.kept[g] is not None and self.kept[g][0] == scan['ticket']:
            self.kept[g] = None
        if self.holder[g] is scan:
            self.let_go(g)

    def finish(self, scan):
        node = scan['node']
        scan['done'] = True
        for since in scan['scans']:
            self.latency.append(self.now - since + (self.one_way if self.rule == 'single' else 0))
        self.running[node] = None
        self.begin(node)


def job(args):
    rule, nodes, rate, one_way, share, seconds, *more = args
    sim = Sim(rule, nodes, rate, one_way, share, 1, seconds, *more).run()
    times = sorted(sim.latency) or [float('nan')]
    pick = lambda q: times[min(len(times) - 1, int(q * len(times)))]
    return args, (sim.arrived, len(sim.latency), pick(0.5), pick(0.99), times[-1],
                  sim.refused / max(1, sim.attempts), max(sim.held) / sim.end, max(sim.tries, default=0))


def two(seconds):
    print('Two coordinators that hear of each other only through the groups, 50 scans a second at each, 5 ms one way')
    print('| Rule | Groups of a scan | Commit in one group | Times vary | Scans done | Median / p99 / longest ms |'
          ' Most attempts of a round | Refused | Time held |')
    print('| --- | --- | --- | --- | --- | --- | --- | --- | --- |')
    jobs = [(rule, 2, 50.0, 5.0, share, seconds, slow, jitter, spread) for spread in (False, True)
            for slow in (0.0, 30.0, 100.0) for jitter in (False, True)
            for rule, share in (('random', 1), ('ticket', 1), ('ticket', 0.25))]
    with multiprocessing.Pool(3) as pool:
        for args, (arrived, done, mid, high, most, refused, held, tries) in pool.imap(job, jobs):
            rule, _, _, _, share, _, slow, jitter, spread = args
            print(f"| {rule}{'' if share == 1 else ', at most 25% held'} | {'4 of 12' if spread else 'all'} |"
                  f" {f'{slow:.0f} ms' if slow else 'as the others'} | {'yes' if jitter else 'no'} |"
                  f' {done / max(1, arrived):.1%} | {mid:.0f} / {high:.0f} / {most:.0f} | {tries} | {refused:.0%} |'
                  f' {held:.0%} |', flush=True)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == 'two':
        return two(float(sys.argv[2]) if len(sys.argv) > 2 else 60)
    seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 60
    jobs = [(rule, nodes, 50.0, one_way, share, seconds)
            for one_way in (0.25, 1.0, 5.0)
            for nodes in (1, 2, 3, 6, 12)
            for rule, share in (('random', 1), ('ticket', 1), ('ordered', 1), ('single', 1), ('single', 0.25))]
    print(f'{GROUPS} groups, every scan reads all of them, 50 scans a second arrive at each node, {seconds:.0f} s')
    print('| One way | Nodes | Rule | Scans done | Median / p99 / longest ms | Refused attempts | Time held |')
    print('| --- | --- | --- | --- | --- | --- | --- |')
    with multiprocessing.Pool(3) as pool:
        for (rule, nodes, _, one_way, share, *_), (arrived, done, mid, high, most, refused, held, _) in pool.imap(job, jobs):
            name = rule if share == 1 else f'{rule}, at most {share:.0%} held'
            print(f'| {one_way} ms | {nodes} | {name} | {done / max(1, arrived):.1%} | {mid:.0f} / {high:.0f} / {most:.0f} |'
                  f' {refused:.0%} | {held:.0%} |', flush=True)


if __name__ == '__main__':
    main()
