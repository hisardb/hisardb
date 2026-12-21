"""M1-24: summarize Raft log roll times, slow log steps and leader changes in kept voter consoles.

Reads the artifacts of a disk-faults.yml run, downloaded with
    gh run download <run> -R hisardb/hisardb -D <dir>
Each artifact directory (one per copy) holds server/target/child-consoles/<test>-voter<N>-*.log, written by
PointImageSpaceDiskFaultIT, and server/target/failsafe-reports. The consoles need the M1-24 patched log worker, which
logs every roll ("Roll of segment ... took") and every step of 50 ms or more ("slow ...").

Usage: python3 scripts/research/m1_24_roll_times.py <dir> [<dir> ...]
"""

import re
import statistics
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

TIME = r"^(?P<t>\d\d:\d\d:\d\d\.\d{3}) "
ROLL = re.compile(TIME + r".*Roll of segment (?P<seg>\S+) took (?P<total>\d+) ms: queued (?P<queued>\d+) ms, close "
                  r"(?P<close>\d+) ms, sync (?P<sync>\d+) ms, rename (?P<rename>\d+) ms, directory sync (?P<dirsync>\d+) ms")
SLOW = re.compile(TIME + r"WARN .*: slow (?P<step>.+?) of (?P<target>\S+): (?P<ms>\d+) ms \((?P<queued>\d+) tasks queued\)")
SLOW_META = re.compile(TIME + r"WARN .*Slow write of .*: (?P<ms>\d+) ms, of which the directory sync took (?P<dir>\d+) ms")
ROLE = re.compile(TIME + r".*?(?P<peer>point-\d)@group-\S+: changes role from\s+(?P<old>\S+) to (?P<new>\S+) at term "
                  r"(?P<term>\d+) for (?P<why>\S+)")
STEPS = ("total", "queued", "close", "sync", "rename", "dirsync")


def seconds(t):
    h, m, s = t.split(":")
    return int(h) * 3600 + int(m) * 60 + float(s)


def dist(values):
    if not values:
        return "n=0"
    v = sorted(values)
    pick = lambda q: v[min(len(v) - 1, int(len(v) * q))]
    return f"n={len(v)} median={statistics.median(v):.0f} p90={pick(0.9)} p99={pick(0.99)} max={v[-1]}"


def result(copy):
    for report in copy.glob("**/failsafe-reports/TEST-*.xml"):
        root = ET.parse(report).getroot()
        for case in root.iter("testcase"):
            for kind in ("failure", "error"):
                failed = case.find(kind)
                if failed is not None:
                    return f"{kind}: {(failed.get('message') or '').splitlines()[0][:160]}"
            return "pass"
    return "no report"


def main():
    for run in map(Path, sys.argv[1:]):
        print(f"=== {run}")
        rolls = {}  # voter -> step -> values
        slow = {}  # (voter, step) -> values
        for copy in sorted(p for p in run.iterdir() if p.is_dir()):
            events = []
            for console in sorted(copy.glob("**/child-consoles/*-voter*.log")):
                voter = re.search(r"-voter(\d)", console.name)[1]
                for line in console.read_text(errors="replace").splitlines():
                    if m := ROLL.match(line):
                        for step in STEPS:
                            rolls.setdefault(voter, {}).setdefault(step, []).append(int(m[step]))
                        if int(m["total"]) >= 150:
                            events.append((seconds(m["t"]), voter, f"roll {m['seg']}: " + line.split("took ", 1)[1]))
                    elif m := SLOW.match(line):
                        slow.setdefault((voter, m["step"]), []).append(int(m["ms"]))
                        if int(m["ms"]) >= 150:
                            events.append((seconds(m["t"]), voter, f"slow {m['step']} {m['ms']} ms"))
                    elif m := SLOW_META.match(line):
                        slow.setdefault((voter, "term and vote write"), []).append(int(m["ms"]))
                        events.append((seconds(m["t"]), voter, f"slow term and vote write {m['ms']} ms"))
                    elif m := ROLE.match(line):
                        events.append((seconds(m["t"]), voter, f"{m['old']} -> {m['new']} term {m['term']} ({m['why']})"))
            print(f"--- {copy.name}: {result(copy)}")
            leader_lost = [e for e in events if "LEADER ->" in e[2]]
            for when, voter, _ in leader_lost:
                print(f"    leader change on voter {voter}; events within 2 s before and 1 s after:")
                for e in sorted(x for x in events if when - 2 <= x[0] <= when + 1):
                    print(f"      {e[0] - when:+.3f} s voter {e[1]}: {e[2]}")
        for voter in sorted(rolls):
            print(f"rolls of voter {voter} (ms):")
            for step in STEPS:
                print(f"  {step:8} {dist(rolls[voter][step])}")
        for (voter, step), values in sorted(slow.items()):
            print(f"slow steps of voter {voter}, {step} (ms): {dist(values)}")


if __name__ == "__main__":
    main()
