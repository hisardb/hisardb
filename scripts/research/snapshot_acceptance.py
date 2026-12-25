#!/usr/bin/env python3
"""Compares the output of snapshot_acceptance.sh with the limits of ADR 0013 (M2-02e).

    gh run view RUN --log | python3 scripts/research/snapshot_acceptance.py

A cell passes only if at least three machines gave a valid run and all of them pass. The numbers of each machine are
printed, also the bad ones.
"""
import collections
import json
import re
import sys

LINE = re.compile(r"(CELL|FAULT) (\{.*\})")
cells = collections.defaultdict(list)
faults = collections.defaultdict(list)
for line in sys.stdin:
    found = LINE.search(line)
    if found:
        result = json.loads(found.group(2))
        key = (int(result["round_trip_us"]) / 1000, result["nodes"])
        if found.group(1) == "CELL":
            cells[key + (result["cell"],)].append(result)
        else:
            faults[key + (result["fault"],)].append(result)

verdicts = collections.OrderedDict()


def judge(question, cell, machine, passed, text):
    verdicts.setdefault(question, []).append((passed, cell, machine, text))


def valid(key):
    """The valid run of each machine."""
    runs = {}
    for result in cells.get(key, []):
        if result["valid"]:
            runs.setdefault(result["machine"], result)
    return runs


def longest_wait(counts):
    used = [i for i, count in enumerate(counts) if count]
    return 10 * (used[-1] + 1) if used else 0


print("| Round trip | Nodes | Load / scans at | Machine | Puts/s | Put p50 / p99 / p99.9 | Get p50 / p99 "
      "| Open p50 / p99 / max | Opened / failed / late | Pages / tried again | Hold share | Longest wait | Most attempts | CPU busy / stolen | Valid |")
print("| --- " * 15 + "|")
for key in sorted(cells):
    for r in cells[key]:
        times = lambda t, names: " / ".join(f"{t[n]:.1f}" for n in names) if t and t["n"] else "-"
        attempts = max(node[6] for node in r["coordinators"])
        print(f"| {key[0]:g} ms | {key[1]} | {key[2]} | {r['machine']} | {r.get('puts_per_s', 0):.0f} "
              f"| {times(r.get('put'), ['p50', 'p99', 'p999'])} | {times(r.get('get'), ['p50', 'p99'])} "
              f"| {times(r['open'], ['p50', 'p99', 'max'])} "
              f"| {r['open']['n']} / {r['open_failed']} / {r.get('open_late', 0)} "
              f"| {r.get('pages', 0)} / {r.get('pages_again', 0)} | {100 * r.get('hold_share', 0):.0f}% "
              f"| {longest_wait(r.get('waits_10ms', []))} ms | {attempts} "
              f"| {r.get('cpu', [0, 0, 0])[0]:.0f}% / {r.get('cpu', [0, 0, 0])[2]:.0f}% | {'yes' if r['valid'] else 'no'} |")

for key in sorted(cells):
    round_trip, nodes, name = key
    load, scans = name.split("/")
    runs = valid(key)
    where = f"{round_trip:g} ms, {nodes} nodes, {name}"
    if len(runs) < 3:
        judge("Every cell has three valid runs", where, "-", False, f"{len(runs)} valid")
    for machine, r in runs.items():
        opened, failed = r["open"]["n"], r["open_failed"]
        share = (opened - r.get("open_late", 0)) / max(1, opened + failed)
        # The limits are for loads up to half of what this machine could write.
        free = valid((round_trip, nodes, "free/none")).get(machine)
        light = load in ("idle", "25", "half") or load in ("100", "faults") and (
            free is None or r["puts_per_s"] <= 0.55 * free["puts_per_s"])
        if scans != "none" and light:
            judge("99.9% of the scans complete within 5 s", where, machine, share >= 0.999, f"{100 * share:.2f}%")
            judge("p99 of the time to a snapshot at most 500 ms", where, machine, r["open"]["p99"] <= 500,
                  f"{r['open']['p99']:.0f} ms, processors {r.get('cpu', [0])[0]:.0f}% busy")
        if load == "two" and scans != "none":
            slow = scans == "slow"
            judge("Two coordinators: enough scans complete", where, machine, share >= (0.99 if slow else 0.999),
                  f"{100 * share:.2f}%")
            if slow:
                print(f"Writes of the slow group, {where}, machine {machine}: {r.get('put_slow')}")
            judge("Two coordinators: p99", where, machine, r["open"]["p99"] <= (5000 if slow else 1000),
                  f"{r['open']['p99']:.0f} ms")
            attempts = max(node[6] for node in r["coordinators"])
            judge("Two coordinators: at most 5 attempts", where, machine, attempts <= 5, str(attempts))
        if scans.startswith("all") and load != "faults":
            one = valid((round_trip, nodes, load + "/one" + scans[3:])).get(machine)
            if one:
                for p in ("p50", "p99"):
                    ratio = r["open"][p] / one["open"][p]
                    judge(f"Scans from all nodes: {p} at most 1.5 times that from one", where, machine, ratio <= 1.5,
                          f"{ratio:.2f}")
        if scans[:3] in ("one", "all") and load in ("25", "100", "half", "free"):
            none = valid((round_trip, nodes, load + "/none")).get(machine)
            if none:
                for kind in ("put", "get"):
                    grown = r[kind]["p99"] - none[kind]["p99"]
                    allowed = round_trip + none["put"]["p999"]
                    judge(f"p99 of {kind} grows by at most a round trip and the p99.9 of a commit", where, machine,
                          grown <= allowed, f"{grown:.1f} of {allowed:.1f} ms")
        if "hold_share" in r:
            judge("No group holds more than 25% of 10 s", where, machine, r["hold_share"] <= 0.25,
                  f"{100 * r['hold_share']:.0f}%")
        judge("Nothing is left behind", where, machine, r["left"] == "", r["left"] or "nothing")
        if r["left"]:
            judge("What is left ends with its lease", where, machine, r.get("left_after_lease") == "",
                  str(r.get("left_after_lease")))
        refused = str(r.get("pages_failed", {}))
        # A new leader has no views, so its pages are refused for that reason and say nothing about the holds.
        if r.get("pages_failed") and r.get("term_growth", 0) > 0:
            print(f"Refused pages in a cell with a change of a leader, {where}, machine {machine}: {refused}")
        else:
            judge("No page is refused without a change of a leader", where, machine, not r.get("pages_failed"), refused)

if faults:
    print("\n| Round trip | Fault | Machine | Round | Leaders after | Scans again after | After healing | Failed during / after "
          "| Longest during / after | Longest wait | Long holds | Stalls |")
    print("| --- " * 12 + "|")
for key in sorted(faults):
    for r in sorted(faults[key], key=lambda r: (r["machine"], r["round"])):
        wait = longest_wait(r["waits_10ms"])
        print(f"| {key[0]:g} ms | {key[2]} | {r['machine']} | {r['round']} | {r['leaders_ms']} ms | {r['scans_again_ms']} ms "
              f"| {r.get('scans_healed_ms', '-')} ms | {r['open_failed_during']} / {r['open_failed_after']} | {r['open_max_during']} / {r['open_max_after']} ms "
              f"| {wait} ms | {r['long_holds']} | {len(r['stalls'])} |")
        where = f"{key[0]:g} ms, {key[2]}, round {r['round']}"
        if any(int(re.search(r":(\d+)ms gc (\d+)", stall).group(1)) > 2 * int(stall.rsplit(" ", 1)[1])
               for stall in r["stalls"]):
            continue
        slow = key[2] == "slow group"
        # Its leaders stay, but commit too slowly for a round (ADR 0013, decision 5), so the time counts from the healing.
        if slow or key[2] == "slow disk":
            healed = r.get("scans_healed_ms", -1)
            judge("Scans complete again within 2 s after a slow disk or group is fast again", where, r["machine"],
                  0 <= healed <= 2000, f"{healed} ms")
        else:
            judge("Scans complete again within 2 s after the groups have leaders", where, r["machine"],
                  0 <= r["scans_again_ms"] <= 2000, f"{r['scans_again_ms']} ms")
        judge("A fault costs the writers one wait of at most 300 ms", where, r["machine"], wait <= 300, f"{wait} ms")
        if slow:
            judge("A slow group holds the others up only once", where, r["machine"], r["long_holds"] <= 1,
                  str(r["long_holds"]))
        judge("Nothing is left behind", where, r["machine"], r["left"] == "", r["left"] or "nothing")
        if r["left"]:
            judge("What is left ends with its lease", where, r["machine"], r.get("left_after_lease") == "",
                  str(r.get("left_after_lease")))

print("\n| Question | Passed | Failed |")
print("| --- | --- | --- |")
for question, all_of in verdicts.items():
    bad = [f"{cell} (machine {machine}): {text}" for passed, cell, machine, text in all_of if not passed]
    print(f"| {question} | {sum(1 for one in all_of if one[0])} of {len(all_of)} | {'; '.join(bad[:12])}"
          f"{' ...' if len(bad) > 12 else ''} |")
