"""Enumerate two-group histories with atomic reads and a fixed order of writes."""

from itertools import combinations, permutations


def histories(writes):
    # Place the four scan actions among the ordered writes. Each interleaving
    # appears once even when the same group is written more than once.
    positions = range(4 + len(writes))
    for scan_positions in combinations(positions, 4):
        for pin_order in permutations("AB"):
            for verify_order in permutations("AB"):
                scan = [("pin", group) for group in pin_order]
                scan.extend(("verify", group) for group in verify_order)
                scan_actions = iter(scan)
                write_actions = iter(("write", group) for group in writes)
                yield [
                    next(scan_actions) if pos in scan_positions else next(write_actions)
                    for pos in positions
                ]


def check_history(history):
    revisions = {"A": 0, "B": 0}
    pinned = {}
    verified = {}
    seen = set()
    for action, group in history:
        if action == "write":
            revisions[group] += 1
        elif action == "pin":
            pinned[group] = revisions[group]
        else:
            verified[group] = revisions[group]

        # Each write flips the group value, including a write that restores 0.
        if pinned:
            seen.add((revisions["A"] % 2, revisions["B"] % 2))
        if len(verified) == 2:
            break

    pinned_values = (pinned["A"] % 2, pinned["B"] % 2)
    return pinned_values not in seen, pinned == verified


if __name__ == "__main__":
    print("Writes | Histories | Invalid pins | Accepted | Invalid among accepted")
    for writes in ("AB", "ABA"):
        total = invalid_pins = accepted = invalid_accepted = 0
        for history in histories(writes):
            invalid, validated = check_history(history)
            total += 1
            invalid_pins += invalid
            accepted += validated
            invalid_accepted += invalid and validated
        print(", ".join(writes), total, invalid_pins, accepted, invalid_accepted, sep=" | ")
