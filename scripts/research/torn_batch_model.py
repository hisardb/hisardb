#!/usr/bin/env python3
"""Enumerates what a power loss and disk damage can leave of a Raft log, and what a restart concludes (M1-51).

The question: when may a voter drop a damaged entry at the end of its log as a write that never finished? Only when it
can prove that it never acknowledged the entry. The model runs one log worker over short histories with several segments
and truncations, stops it after every step with every subset of the unsynced sectors on the disk, damages what is left,
restarts, stops again at every step of the restart, and restarts once more.

  python3 scripts/research/torn_batch_model.py

Assumptions, as in the design: a sector is written completely or not at all; a sync that succeeded put every earlier
write of that file on the disk; a file is replaced or deleted atomically and durably before the next step. Damage breaks
the second assumption on purpose: a sector reads as zeros or garbage, or a copy of the mark holds its previous value (a
lost write). Not modeled: installs, purges, and loss of a file's name.
"""
import itertools

SECTORS = 2          # per entry
GARBAGE = 'x'


class Voter:
    """The disk of one voter. An entry i of term t is SECTORS sectors that hold t. A mark is (last, term, low)."""

    def __init__(self):
        self.log = {}                # synced sectors: (index, part) -> term
        self.new = {}                # written, not synced
        self.marks = [(0, 0, None)] * 2
        self.previous = list(self.marks)
        self.newmark = None
        self.acked = {}              # index -> term
        self.superseded = None       # a leader of a newer term ordered to drop every entry above this one
        self.exact = None            # the last file ends right after this entry, without padding

    def copy(self):
        other = Voter()
        for name, value in vars(self).items():
            setattr(other, name, value.copy() if isinstance(value, (dict, list)) else value)
        return other

    def write(self, entries):
        self.new.update({(index, part): term for index, term in entries for part in range(SECTORS)})
        self.exact = None            # the space for the entries is allocated first

    def sync(self):
        self.log.update(self.new)
        self.new = {}

    def write_mark(self, mark):
        self.newmark = mark

    def sync_mark(self):
        self.previous, self.marks, self.newmark = list(self.marks), [self.newmark] * 2, None

    def end_at(self, last):
        self.log = {key: term for key, term in self.log.items() if key[0] <= last}
        self.exact = last

    def supersede(self, last):
        self.superseded = last


def history(writer, segments, truncation):
    """The steps of a worker as (name, function) pairs. truncation: (last kept index, entries of the new term)."""
    steps = []

    def mark(*value):
        steps.append(('mark', lambda v: v.write_mark(value)))
        steps.append(('sync mark', lambda v: v.sync_mark()))

    def append(entries):
        steps.append(('write', lambda v: v.write(entries)))
        if writer == 'same sync':
            steps.append(('mark', lambda v: v.write_mark((*entries[-1], None))))
            steps.append(('sync both', lambda v: (v.sync(), v.sync_mark())))
        else:
            steps.append(('sync', lambda v: v.sync()))
            if writer != 'no mark':
                mark(*entries[-1], None)
        steps.append(('acknowledge', lambda v: v.acked.update(dict(entries))))

    for segment in segments:
        for batch in segment:
            append(batch)
    if truncation:
        keep, entries = truncation
        ranges = [(segment[0][0][0], segment[-1][-1][0]) for segment in segments]
        terms = dict(entry for segment in segments for batch in segment for entry in batch)
        last = ranges[-1][1]
        steps.append(('truncation ordered', lambda v: v.supersede(keep)))
        if writer == 'target first':
            mark(keep, terms.get(keep, 0), None)
        elif writer == 'two copies':
            mark(last, terms[last], keep)
        for start, end in reversed(ranges):
            if start > keep:
                steps.append(('delete a segment', lambda v, before=start - 1: v.end_at(before)))
            elif end > keep:
                steps.append(('shorten a segment', lambda v: v.end_at(keep)))
        if writer == 'two copies':
            mark(keep, terms.get(keep, 0), None)
        append(entries)
    return steps


def cuts(voter):
    """Every state that a power loss can leave."""
    keys = list(voter.new)
    marks = [voter.marks]
    if voter.newmark:
        marks = [[voter.newmark if new else old for new, old in zip(chosen, voter.marks)]
                 for chosen in itertools.product((False, True), repeat=2)]
    for size in range(len(keys) + 1):
        for chosen in itertools.combinations(keys, size):
            for mark in marks:
                after = voter.copy()
                after.log.update({key: voter.new[key] for key in chosen})
                after.new, after.newmark, after.marks = {}, None, list(mark)
                yield after


def restart(rule, log, marks, exact):
    """The entries that the restart keeps, or None if it refuses."""
    kept, index = {}, 1
    while True:
        parts = [log.get((index, part), 0) for part in range(SECTORS)]
        if parts[0] in (0, GARBAGE) or any(part != parts[0] for part in parts):
            break
        kept[index] = parts[0]
        index += 1
    damaged = any(key[0] >= index and value != 0 for key, value in log.items())
    if rule == 'today':
        return None if damaged else kept
    if rule == 'zeros':  # etcd: a sector of zeros in the damaged entry means a write that never finished.
        return kept if not damaged or any(log.get((index, part), 0) == 0 for part in range(SECTORS)) else None
    if rule == 'one copy':
        marks = marks[:1] * 2
    if GARBAGE in marks or not all(reached(rule, kept, mark, exact) for mark in marks):
        return None
    # Different copies: the power failed while the mark was written. The log was synced before that.
    if damaged and (marks[0] != marks[1] or marks[0][2] is not None):
        return None
    return kept


def reached(rule, kept, mark, exact):
    last, term, low = mark
    if last == 0 or kept.get(last) == term:
        return True
    if low is None or exact != len(kept):
        return False
    return len(kept) == low if rule == 'two copies, target only' else len(kept) >= low


def damages(state, marks_too):
    """Every damage to at most two sectors of the log, with at most `marks_too` damaged copies of the mark."""
    logs = [state.log]
    for size in (1, 2):
        for chosen in itertools.combinations(sorted(state.log), size):
            for values in itertools.product((0, GARBAGE), repeat=size):
                logs.append({**state.log, **dict(zip(chosen, values))})
    marks = []
    for values in itertools.product(('good', 'stale', GARBAGE), repeat=2):
        if sum(value != 'good' for value in values) <= marks_too:
            marks.append([state.marks[i] if value == 'good' else state.previous[i] if value == 'stale' else GARBAGE
                          for i, value in enumerate(values)])
    return itertools.product(logs, marks)


def second_stops(log, marks, exact, kept):
    """What a stop during an accepted restart leaves: it cuts the log, then overwrites the mark in place."""
    yield log, marks, exact
    end = len(kept)
    if any(key[0] > end and value != 0 for key, value in log.items()):
        log, exact = {key: term for key, term in log.items() if key[0] <= end}, end
    new = (end, kept.get(end, 0), None)
    for chosen in itertools.product((False, True), repeat=2):
        yield log, [new if done else old for done, old in zip(chosen, marks)], exact


HISTORIES = [  # the batches of each segment, and a truncation
    ([[[(1, 1)], [(2, 1)]]], None),
    ([[[(1, 1), (2, 1)], [(3, 1), (4, 1)]]], None),
    ([[[(1, 1)]], [[(2, 1), (3, 1)], [(4, 1)]]], None),
    ([[[(1, 1), (2, 1), (3, 1)]]], (1, [(2, 2), (3, 2)])),
    ([[[(1, 1)], [(2, 1), (3, 1)]]], (2, [(3, 2)])),
    ([[[(1, 1), (2, 1)]]], (0, [(1, 2)])),
    ([[[(1, 1)]], [[(2, 1)]]], (0, [(1, 2)])),
    ([[[(1, 1)]], [[(2, 1)]], [[(3, 1)]]], (1, [(2, 2)])),
    ([[[(1, 1), (2, 1)]], [[(3, 1)]], [[(4, 1)]]], (1, [(2, 2)])),
]


def run(name, rule, writer, marks_too):
    states = refused = dropped = superseded = again = 0
    for segments, truncation in HISTORIES:
        steps = history(writer, segments, truncation)
        for stop in range(len(steps) + 1):
            voter = Voter()
            for _, step in steps[:stop]:
                step(voter)
            for state in cuts(voter):
                if restart(rule, state.log, state.marks, state.exact) is None:
                    refused += 1
                for log, marks in damages(state, marks_too):
                    states += 1
                    kept = restart(rule, log, marks, state.exact)
                    if kept is None:
                        continue
                    # An entry that the truncation already removed from the files is no longer promised.
                    lost = [i for i, t in state.acked.items() if kept.get(i) != t and state.log.get((i, 0)) == t]
                    newer = [i for i in lost if state.superseded is not None and i > state.superseded]
                    dropped += len(newer) < len(lost)
                    superseded += len(newer) == len(lost) > 0
                    if rule in ('two copies', 'target first'):
                        again += any(restart(rule, *disk) != kept for disk in second_stops(log, marks, state.exact, kept))
    print(f'| {name} | {marks_too} | {states:,} | {refused} | {dropped:,} | {superseded:,} | {again} |')
    return refused, dropped, superseded, again


def main():
    print('| Rule | Damaged copies of the mark | Restarts | Refused without damage | Acknowledged entry dropped '
          '| Superseded entry dropped | Second restart differs |')
    print('| --- | --- | --- | --- | --- | --- | --- |')
    run('Today', 'today', 'no mark', 0)
    run('Zeros mean a torn write', 'zeros', 'no mark', 0)
    run('Mark in the same sync', 'two copies', 'same sync', 0)
    run('One copy', 'one copy', 'two copies', 1)
    run('Two copies, only the target of a truncation', 'two copies, target only', 'two copies', 0)
    run('Two copies, target marked first', 'target first', 'target first', 1)
    proposed = [run('**Proposed**', 'two copies', 'two copies', copies) for copies in (0, 1)]
    run('Proposed', 'two copies', 'two copies', 2)
    assert proposed == [(0, 0, 0, 0)] * 2, 'the proposed rule holds'


if __name__ == '__main__':
    main()
