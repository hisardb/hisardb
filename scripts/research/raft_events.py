"""Summarize Raft role changes, JVM pauses and slow-operation warnings in the logs kept by parallel_it_probe.sh."""

import argparse
import re
from pathlib import Path

ROLE = re.compile(r"^(\S+) .*? (\S+)@group-\S+: changes role from\s+(\S+) to (\S+) at term (\d+) for (\S+)")
PAUSE = re.compile(r"^(\S+) .*JvmPauseMonitor.*(Detected pause|pause of approximately|GC pool).*", re.I)
SLOW = re.compile(r"^(\S+) (WARN|ERROR) .*", re.I)


def logs(run):
    yield from sorted(run.glob("tmp/**/console.log"))
    yield from sorted(run.glob("failsafe-reports/*-output.txt"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path, help="a run-N directory written by parallel_it_probe.sh")
    parser.add_argument("--warnings", action="store_true", help="also print every WARN and ERROR line")
    args = parser.parse_args()
    for log in logs(args.run):
        events = []
        for line in log.read_text(errors="replace").splitlines():
            if m := ROLE.match(line):
                time, peer, old, new, term, reason = m.groups()
                # The first election of each group is expected; later ones are the events of interest.
                if old == "LEADER" or (new == "CANDIDATE" and int(term) > 0) or reason not in (
                        "startAsFollower", "changeToCandidate", "changeToLeader", "changeToFollower"):
                    events.append(f"{time} {peer} {old}->{new} term {term} ({reason})")
            elif PAUSE.match(line):
                events.append(line[:240])
            elif args.warnings and SLOW.match(line):
                events.append(line[:240])
        if events:
            print(f"== {log.relative_to(args.run)}")
            print("\n".join(events))


if __name__ == "__main__":
    main()
