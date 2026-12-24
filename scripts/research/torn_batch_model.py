#!/usr/bin/env python3
"""Enumerates what a power loss and disk damage can leave of a Raft log, and what a restart concludes (M1-51).

The question: when may a voter drop a damaged entry at the end of its log as a write that never finished? Only when it
can prove that it never acknowledged the entry. The model runs one log worker over short histories, cuts the power after
every step with every subset of the unsynced sectors on the disk, damages what is left, and restarts.

  python3 scripts/research/torn_batch_model.py

Assumptions, as in the design: a sector is written completely or not at all; a sync that succeeded put every earlier
write of that file on the disk; replacing a file by a synced copy is atomic. Damage breaks the second assumption on
purpose: a sector reads as zeros or garbage, or a copy of the mark holds its previous value (a lost write).

"dropped" counts restarts that drop an acknowledged entry. "refused" counts refused restarts after a power loss without
any damage.
"""
import itertools

SECTORS = 2          # per entry
GARBAGE = 'x'


class Voter:
    """The disk of one voter. An entry i of term t is SECTORS sectors that hold t. A mark is (last, term, low)."""

    def __init__(self, variant):
        self.variant = variant
        self.log = {}                # synced sectors: (index, part) -> term
        self.new = {}                # written, not synced
        first = (0, 0, None)
        self.marks = [first, first]  # synced copies
        self.previous = [first, first]
        self.newmark = None
        self.acked = {}              # index -> term
        self.shortened = None        # the segment is a copy that ends right after this entry, without padding

    def copy(self):
        other = Voter(self.variant)
        other.log, other.new, other.acked = dict(self.log), dict(self.new), dict(self.acked)
        other.marks, other.previous, other.newmark = list(self.marks), list(self.previous), self.newmark
        other.shortened = self.shortened
        return other

    # The steps of the worker. Each is one point after which the power can fail.
    def write(self, entries):
        for index, term in entries:
            for part in range(SECTORS):
                self.new[index, part] = term
        self.shortened = None        # the space for the entries is allocated first

    def sync(self):
        self.log.update(self.new)
        self.new = {}

    def write_mark(self, mark):
        self.newmark = mark

    def sync_mark(self):
        self.previous, self.marks, self.newmark = list(self.marks), [self.newmark] * 2, None

    def replace(self, last):
        self.log = {key: term for key, term in self.log.items() if key[0] <= last}
        self.shortened = last


def history(variant, batches, truncation):
    """The steps of a worker as (name, function) pairs. truncation: (last kept index, entries of the new term)."""
    steps = []

    def append(entries):
        last, term = entries[-1]
        steps.append(('write', lambda v: v.write(entries)))
        if variant == 'mark in the same sync':
            steps.append(('mark', lambda v: v.write_mark((last, term, None))))
            steps.append(('sync both', lambda v: (v.sync(), v.sync_mark())))
        else:
            steps.append(('sync', lambda v: v.sync()))
            if variant != 'no mark':
                steps.append(('mark', lambda v: v.write_mark((last, term, None))))
                steps.append(('sync mark', lambda v: v.sync_mark()))
        steps.append(('acknowledge', lambda v: v.acked.update(dict(entries))))

    for batch in batches:
        append(batch)
    if truncation:
        keep, entries = truncation
        last, term = batches[-1][-1]
        kept = dict(entry for batch in batches for entry in batch).get(keep, 0)

        def forget(v):  # A leader of a newer term replaces these entries, so they were never committed.
            v.acked = {i: t for i, t in v.acked.items() if i <= keep}
        if variant == 'no mark':
            steps.append(('replace', lambda v: (forget(v), v.replace(keep))))
        elif variant == 'mark lowered after the truncation only':
            steps.append(('replace', lambda v: (forget(v), v.replace(keep))))
            steps.append(('mark', lambda v: v.write_mark((keep, kept, None))))
            steps.append(('sync mark', lambda v: v.sync_mark()))
        else:
            steps.append(('mark', lambda v: v.write_mark((last, term, keep))))
            steps.append(('sync mark', lambda v: v.sync_mark()))
            steps.append(('replace', lambda v: (forget(v), v.replace(keep))))
            steps.append(('mark', lambda v: v.write_mark((keep, kept, None))))
            steps.append(('sync mark', lambda v: v.sync_mark()))
        append(entries)
    return steps


def cuts(voter):
    """Every state that a power loss can leave."""
    keys = list(voter.new)
    marks = [voter.marks]
    if voter.newmark:
        marks = [[voter.newmark if on else old for on, old in zip(chosen, voter.marks)]
                 for chosen in itertools.product((False, True), repeat=2)]
    for size in range(len(keys) + 1):
        for chosen in itertools.combinations(keys, size):
            for mark in marks:
                after = voter.copy()
                after.log.update({key: voter.new[key] for key in chosen})
                after.new, after.newmark, after.marks = {}, None, list(mark)
                yield after


def restart(variant, log, marks, shortened):
    """The entries that the restart keeps, or None if it refuses."""
    kept, index = {}, 1
    while True:
        parts = [log.get((index, part), 0) for part in range(SECTORS)]
        if parts[0] in (0, GARBAGE) or any(part != parts[0] for part in parts):
            break
        kept[index] = parts[0]
        index += 1
    end = index - 1
    rest = {key: value for key, value in log.items() if key[0] > end and value != 0}
    if variant == 'today':
        return None if rest else kept
    if variant == 'no mark':
        # etcd: a sector of zeros in the damaged entry means a write that never finished.
        zeros = any(log.get((index, part), 0) == 0 for part in range(SECTORS))
        return kept if not rest or zeros else None
    if variant == 'one copy':
        marks = marks[:1] * 2
    if GARBAGE in marks:
        return None
    if marks[0] != marks[1]:
        # A power loss while the mark was written: the log was synced before, so nothing in it may be damaged.
        if rest:
            return None
        need = any if variant == 'two copies, first version' else all
        return kept if need(reached(variant, kept, mark, shortened) for mark in marks) else None
    if rest and marks[0][2] is not None:
        return None
    return kept if reached(variant, kept, marks[0], shortened) else None


def reached(variant, kept, mark, shortened):
    last, term, low = mark
    if last == 0 or kept.get(last) == term:
        return True
    return low is not None and len(kept) == low and (shortened == low or variant == 'two copies, first version')


def damages(state, marks_too):
    """Every damage to at most two sectors of the log, with at most `marks_too` damaged copies of the mark."""
    keys = sorted(state.log)
    logs = [state.log]
    for size in (1, 2):
        for chosen in itertools.combinations(keys, size):
            for values in itertools.product((0, GARBAGE), repeat=size):
                logs.append({**state.log, **dict(zip(chosen, values))})
    marks = []
    for values in itertools.product(('good', 'stale', GARBAGE), repeat=2):
        if sum(value != 'good' for value in values) <= marks_too:
            marks.append([state.marks[i] if value == 'good' else state.previous[i] if value == 'stale' else GARBAGE
                          for i, value in enumerate(values)])
    return itertools.product(logs, marks)


HISTORIES = [
    ([[(1, 1)], [(2, 1)]], None),
    ([[(1, 1), (2, 1)], [(3, 1), (4, 1)]], None),
    ([[(1, 1)], [(2, 1), (3, 1)], [(4, 1)]], None),
    ([[(1, 1), (2, 1), (3, 1)]], (1, [(2, 2), (3, 2)])),
    ([[(1, 1)], [(2, 1), (3, 1)]], (2, [(3, 2)])),
    ([[(1, 1), (2, 1)]], (0, [(1, 2)])),
]


def run(variant, writer, marks_too):
    states = dropped = refused = refusals = 0
    example = None
    for batches, truncation in HISTORIES:
        steps = history(writer, batches, truncation)
        for stop in range(len(steps) + 1):
            voter = Voter(writer)
            for _, step in steps[:stop]:
                step(voter)
            for state in cuts(voter):
                if restart(variant, state.log, state.marks, state.shortened) is None:
                    refused += 1
                for log, marks in damages(state, marks_too):
                    states += 1
                    kept = restart(variant, log, marks, state.shortened)
                    if kept is None:
                        refusals += 1
                    elif any(kept.get(i) != t for i, t in state.acked.items()):
                        dropped += 1
                        example = example or (steps[stop - 1][0], sorted(state.acked.items()), log, marks)
    print(f'| {variant} | {marks_too} | {states:,} | {refused} | {dropped:,} |')
    return dropped, refused, example


def main():
    print('| Rule | Damaged copies of the mark | Restarts | Refused without damage | Acknowledged entry dropped |')
    print('| --- | --- | --- | --- | --- |')
    today = run('today', 'no mark', 0)
    run('no mark', 'no mark', 0)
    run('mark in the same sync', 'mark in the same sync', 0)
    run('one copy', 'two copies', 0)
    run('one copy', 'two copies', 1)
    run('mark lowered after the truncation only', 'mark lowered after the truncation only', 0)
    run('two copies, first version', 'two copies', 0)
    run('two copies, first version', 'two copies', 1)
    none = run('two copies', 'two copies', 0)
    one = run('two copies', 'two copies', 1)
    both = run('two copies', 'two copies', 2)
    assert none[:2] == (0, 0) and one[:2] == (0, 0), 'the proposed rule holds'
    print('\nExample of today:', today[2])
    print('Example with both copies lost:', both[2])


if __name__ == '__main__':
    main()
