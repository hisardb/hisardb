#!/usr/bin/env python3
"""Do several coordinators of cross-group snapshots keep each other from finishing? (ADR 0013 decision 4, M2-02)

A simulation of the rules for coordinators that hear of each other only through the groups: a number for each scan,
places, asking before the next attempt, the pause after a hold, the limits, slow groups, a coordinator that dies and
one that does not reach a group. The times of messages and commits are assumptions; it measures no HisarDB. Safety is
not part of it (cross_group_hold_model.py). Every case also runs without the rule that it is about.

Usage: python3 scripts/research/cross_group_two_coordinators.py [runs for each case]
"""
import heapq
import multiprocessing
import random
import sys

WAIT, LIMIT, PLACE, DEADLINE = 150.0, 250.0, 1000.0, 5000.0
ASK_AGAIN = 10.0    # when a group holds for another round or keeps a place for it
BACK = 120.0        # a slow group comes back after three answers in a row within this time
RULES = frozenset({'give back', 'owner', 'ask', 'three probes'})


class Sim:
    def __init__(self, coordinators, commits, rules=RULES, seed=0, jitter=0.3, one_way=None, dies=None, cut=None, late=0.0, back=BACK):
        self.commits, self.rules, self.jitter = commits, rules, jitter
        self.random = random.Random(seed)
        self.one_way = one_way or (lambda c, g: 5.0)
        self.dies = dies                                # (time, coordinator)
        self.late_commits, self.back = late, back      # the share of commits that take 60 ms more
        self.cut = cut                                  # (coordinator, group): no message passes
        self.now, self.queue, self.events = 0.0, [], 0
        self.holder = {g: None for g in commits}        # the attempt that a group holds for
        self.since, self.held = {}, {g: 0.0 for g in commits}
        self.free_at = {g: 0.0 for g in commits}
        self.place = {g: None for g in commits}         # (order of the round, until when)
        self.highest = {g: 0 for g in commits}
        self.canceled = set()
        self.counter = [0] * coordinators
        self.waiting = [[] for _ in range(coordinators)]
        self.busy = [{} for _ in range(coordinators)]   # group -> round
        self.slow = [set() for _ in range(coordinators)]
        self.scans, self.attempts = [], 0
        if dies:
            self.at(dies[0] + 300, self.moved, dies[1])

    def at(self, delay, event, *arguments):
        self.events += 1
        heapq.heappush(self.queue, (self.now + delay, self.events, event, arguments))

    def vary(self, time):
        return time * self.random.uniform(1 - self.jitter, 1 + self.jitter)

    def commit(self, g):
        late = 60.0 if self.late_commits and self.random.random() < self.late_commits else 0.0
        return self.vary(self.commits[g]) + late

    def alive(self, c):
        return not (self.dies and self.dies[1] == c and self.now >= self.dies[0])

    def send(self, c, g, event, *arguments):
        if self.cut != (c, g):
            self.at(self.vary(self.one_way(c, g)), event, *arguments)

    def run(self, end):
        while self.queue and self.queue[0][0] <= end:
            self.now, _, event, arguments = heapq.heappop(self.queue)
            event(*arguments)
        return self

    # A coordinator

    def scan(self, time, c, groups, number=None):
        self.at(time, self.arrives, dict(groups=frozenset(groups), number=number, start=time, tries=0, done=None), c)

    def arrives(self, scan, c):
        if not any(scan is s for s in self.scans):
            self.scans.append(scan)
        if not self.alive(c):
            self.at(300, self.arrives, scan, (c + 1) % len(self.counter))
            return
        if scan['number'] is None:
            self.counter[c] += 1
            scan['number'] = (self.counter[c], c)
        self.waiting[c].append(scan)
        self.plan(c)

    def moved(self, c):
        """The nodes miss the signs of life of a dead coordinator and give its scans to the next one."""
        rounds = {id(r): r for r in self.busy[c].values()}.values()
        for scan in self.waiting[c] + [s for r in rounds for s in r['scans']]:
            if scan['done'] is None:
                self.at(self.vary(5.0), self.arrives, scan, (c + 1) % len(self.counter))

    def plan(self, c):
        ready = []
        for scan in list(self.waiting[c]):
            if scan['done'] is not None or self.now - scan['start'] >= DEADLINE:
                self.waiting[c].remove(scan)
            elif not scan['groups'] & self.slow[c]:
                ready.append(scan)
        while ready:
            scans, groups = [ready.pop(0)], None
            while groups != (groups := frozenset().union(*(s['groups'] for s in scans))):
                scans += [s for s in ready if s['groups'] & groups]
                ready = [s for s in ready if not s['groups'] & groups]
            if groups & set(self.busy[c]):
                continue
            number = min(s['number'] for s in scans)
            order = (number, c) if 'owner' in self.rules else (number,)
            round_ = dict(c=c, scans=scans, groups=groups, order=order, attempt=None, answers=None)
            for scan in scans:
                self.waiting[c].remove(scan)
            for g in groups:
                self.busy[c][g] = round_
            if any(s['tries'] for s in scans) and 'ask' in self.rules:
                self.ask(round_)
            else:
                self.pin(round_)

    def ask(self, round_):
        if not self.alive(round_['c']):
            return
        if self.now - min(s['start'] for s in round_['scans']) >= DEADLINE:
            self.over(round_)
            return
        round_['answers'] = answers = {}
        for g in round_['groups']:
            self.send(round_['c'], g, self.asked, round_, answers, g)
        self.at(WAIT, self.unanswered, round_, answers)

    def told(self, round_, answers, g, wait, highest):
        c = round_['c']
        self.counter[c] = max(self.counter[c], highest)
        if round_['answers'] is not answers or not self.alive(c):
            return
        answers[g] = wait
        if len(answers) == len(round_['groups']):
            round_['answers'] = None
            if max(answers.values()) > 0:
                self.at(min(LIMIT, max(answers.values())), self.ask, round_)
            else:
                self.pin(round_)

    def unanswered(self, round_, answers):
        if round_['answers'] is answers and self.alive(round_['c']):
            round_['answers'] = None
            self.over(round_, lost=round_['groups'] - set(answers))

    def pin(self, round_):
        c = round_['c']
        if not self.alive(c):
            return
        self.attempts += 1
        attempt = dict(id=self.attempts, round=round_, pins={}, released={}, answers=0, closed=False)
        round_['attempt'] = attempt
        for scan in round_['scans']:
            scan['tries'] += 1
            scan['pinned'] = None
        for g in round_['groups']:
            self.send(c, g, self.marker, attempt, g)
        self.at(WAIT, self.late, attempt)

    def late(self, attempt):
        c = attempt['round']['c']
        if not self.alive(c):
            return
        for g in attempt['round']['groups']:
            if g not in attempt['pins'] and g not in attempt['released']:
                attempt['pins'][g] = False
                self.slow[c].add(g)
                self.probe(c, g, 0)
        self.decide(attempt)

    def probe(self, c, g, good):
        if self.cut == (c, g):
            self.at(WAIT, self.unreachable, c, g)       # not even the receipt of the probe is confirmed
            return
        time = 2 * self.vary(self.one_way(c, g)) + self.commit(g)
        if 'three probes' in self.rules:
            good = good + 1 if time <= self.back else 0
            needed = 3
        else:
            good, needed = (1 if time <= WAIT else 0), 1
        self.at(time, self.well if good == needed else self.probe, c, g, *(() if good == needed else (good,)))

    def well(self, c, g):
        self.slow[c].discard(g)
        self.plan(c)

    def unreachable(self, c, g):
        for scan in list(self.waiting[c]):
            if g in scan['groups']:
                self.waiting[c].remove(scan)
                self.at(self.vary(5.0), self.arrives, scan, (c + 1) % len(self.counter))
        self.at(1000, self.probe, c, g, 0)

    def pinned(self, attempt, g, success, highest):
        c = attempt['round']['c']
        self.counter[c] = max(self.counter[c], highest)
        if self.alive(c) and g not in attempt['pins']:
            attempt['pins'][g] = success
            self.decide(attempt)

    def decide(self, attempt):
        round_, pins = attempt['round'], attempt['pins']
        for scan in round_['scans']:
            if scan['pinned'] is None:
                if any(pins.get(g) is False for g in scan['groups']):
                    scan['pinned'] = False
                elif all(pins.get(g) for g in scan['groups']):
                    scan['pinned'] = True
        for g in round_['groups'] - set(attempt['released']):
            users = [s for s in round_['scans'] if g in s['groups']]
            if all(s['pinned'] is not None for s in users):
                attempt['released'][g] = None
                self.send(round_['c'], g, self.release, attempt, g, any(s['pinned'] for s in users))
                if self.cut == (round_['c'], g):
                    self.at(WAIT, self.confirmed, attempt, g, False)

    def confirmed(self, attempt, g, success):
        round_ = attempt['round']
        attempt['released'][g] = success
        attempt['answers'] += 1
        if attempt['answers'] < len(round_['groups']) or attempt['closed'] or not self.alive(round_['c']):
            return
        attempt['closed'] = True
        for scan in round_['scans']:
            if scan['pinned'] and all(attempt['released'][h] for h in scan['groups']) and scan['done'] is None:
                scan['done'] = self.now
        self.over(round_)

    def over(self, round_, lost=frozenset()):
        c = round_['c']
        for g in round_['groups']:
            del self.busy[c][g]
        for scan in round_['scans']:
            if scan['done'] is None:
                self.waiting[c].append(scan)
        for g in lost:
            self.unreachable(c, g)
        self.plan(c)
        for g in round_['groups']:
            next_ = self.busy[c].get(g)
            if 'give back' in self.rules and (next_ is None or next_['order'] != round_['order']):
                self.send(c, g, self.give_back, g, round_['order'])

    # The leader of a group

    def keep(self, g, order):
        self.highest[g] = max(self.highest[g], order[0][0])
        if self.place[g] is None or self.place[g][1] < self.now or order <= self.place[g][0]:
            self.place[g] = (order, self.now + PLACE)

    def give_back(self, g, order):
        if self.place[g] is not None and self.place[g][0] == order:
            self.place[g] = None

    def asked(self, round_, answers, g):
        self.keep(g, round_['order'])
        wait = max(0.0, self.free_at[g] - self.now)
        if self.holder[g] is not None or self.place[g][0] != round_['order']:
            wait = max(wait, ASK_AGAIN)
        self.send(round_['c'], g, self.told, round_, answers, g, wait, self.highest[g])

    def marker(self, attempt, g):
        self.keep(g, attempt['round']['order'])
        self.at(self.commit(g), self.applied, attempt, g, self.now)

    def applied(self, attempt, g, received):
        if (attempt['id'], g) in self.canceled or self.now - received > WAIT:
            return
        place, order = self.place[g], attempt['round']['order']
        taken = place is not None and place[1] >= self.now and place[0] < order
        success = self.holder[g] is None and self.now >= self.free_at[g] and not taken
        if success:
            self.holder[g], self.since[g] = attempt, self.now
            self.at(LIMIT, self.limit, attempt, g)
        self.send(attempt['round']['c'], g, self.pinned, attempt, g, success, self.highest[g])

    def let_go(self, g):
        time = self.now - self.since[g]
        self.held[g] += time
        self.holder[g] = None
        self.free_at[g] = self.now + 3 * time

    def limit(self, attempt, g):
        if self.holder[g] is attempt:
            self.let_go(g)

    def release(self, attempt, g, complete):
        in_time = self.holder[g] is attempt
        if in_time:
            self.let_go(g)
            if complete:
                self.give_back(g, attempt['round']['order'])
        else:
            self.canceled.add((attempt['id'], g))
        self.at(self.commit(g) if complete else 0, self.send, attempt['round']['c'], g, self.confirmed,
                attempt, g, in_time)


TWELVE = {g: 12.0 for g in range(12)}


def load(seed, rules, coordinators, rate, groups, slow=12.0, **more):
    sim = Sim(coordinators, {**TWELVE, 11: slow}, rules, seed, **more)
    source = random.Random(seed + 1000)
    for c in range(coordinators):
        time = 0.0
        while (time := time + source.expovariate(rate / 1000)) < 15_000:
            first = source.randrange(9)
            sim.scan(time, c, range(12) if groups == 12 else range(first, first + 4))
    return sim.run(21_000)


def twice(seed, rules):
    """A node gave the scan to a second coordinator while the first goes on. Each is near to one group."""
    sim = Sim(2, dict(A=11.0, B=11.0), rules, seed, 0.1 if seed else 0.0,
              lambda c, g: 1.0 if (g == 'A') == (c == 0) else 5.0)
    for c in (0, 1):
        sim.scan(10, c, 'AB', (5, 0))
    return sim.run(6000)


CASES = [
    ('two coordinators, all 12 groups', None, load, dict(coordinators=2, rate=20, groups=12)),
    ('two coordinators, all 12 groups, one commits in 100 ms', None, load,
     dict(coordinators=2, rate=20, groups=12, slow=100.0)),
    ('the same, and 2% of the commits take 60 ms more', None, load,
     dict(coordinators=2, rate=20, groups=12, slow=100.0, late=0.02)),
    ('two coordinators, 4 of 12 groups', 'ask', load, dict(coordinators=2, rate=20, groups=4)),
    ('two coordinators, 4 of 12 groups, one commits in 100 ms', 'ask', load,
     dict(coordinators=2, rate=20, groups=4, slow=100.0)),
    ('three coordinators, 4 of 12 groups', 'ask', load, dict(coordinators=3, rate=20, groups=4)),
    ('one coordinator, 4 of 12 groups', 'give back', load, dict(coordinators=1, rate=40, groups=4)),
    ('three coordinators, 4 of 12 groups, one commits in about 130 ms', 'three probes', load,
     dict(coordinators=3, rate=20, groups=4, slow=130.0)),
    ('one of two coordinators dies', None, load, dict(coordinators=2, rate=20, groups=4, dies=(7000.0, 0))),
    ('one of two coordinators does not reach one group', None, load,
     dict(coordinators=2, rate=20, groups=4, cut=(0, 5))),
    ('one scan at two coordinators, each near to another group', 'owner', twice, {}),
]


def work(job):
    case, rules, seed = job
    name, _, function, more = CASES[case]
    sim = function(seed, rules, **more)
    slow = more.get('slow', 0) > 100 and 'late' not in more
    # Scans of a group that is too slow for a round cannot complete. They must not delay the others.
    scans = [s for s in sim.scans if not (slow and 11 in s['groups'])]
    return ([s['done'] - s['start'] for s in scans if s['done'] is not None], len(scans),
            max(s['tries'] for s in scans), max(sim.held.values()) / sim.now)


def main():
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 6
    print('| Case | Rule left out | Scans done | Median / p99 / longest ms | Most attempts | Most time held |')
    print('| --- | --- | --- | --- | --- | --- |')
    with multiprocessing.Pool(4) as pool:
        for case, (name, rule, function, _) in enumerate(CASES):
            for left_out in (None, rule) if rule else (None,):
                seeds = runs if function is load else 200
                results = pool.map(work, [(case, RULES - {left_out}, seed) for seed in range(seeds)])
                times = sorted(t for r in results for t in r[0])
                total = sum(r[1] for r in results)
                print(f"| {name} | {left_out or '-'} | {len(times) / total:.2%} | {times[len(times) // 2]:.0f} /"
                      f' {times[int(len(times) * 0.99)]:.0f} / {times[-1]:.0f} | {max(r[2] for r in results)} |'
                      f' {max(r[3] for r in results):.0%} |', flush=True)


if __name__ == '__main__':
    main()
