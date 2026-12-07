"""Compare two clean Surefire or Failsafe report directories for an execution experiment."""

import argparse
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree


def inventory(directory):
    cases = Counter()
    for report in sorted(directory.glob("TEST-*.xml")):
        suite = ElementTree.parse(report).getroot()
        for counter in ("errors", "failures", "skipped", "flakes"):
            if int(suite.get(counter, "0")):
                raise ValueError(f"{report.name} reports {counter}={suite.get(counter)}")
        tests = suite.findall("testcase")
        if len(tests) != int(suite.attrib["tests"]):
            raise ValueError(f"Incomplete report: {report}")
        cases.update((test.attrib["classname"], test.attrib["name"]) for test in tests)
    if not cases:
        raise ValueError(f"No test cases in {directory}")
    return cases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", nargs="+", type=Path)
    args = parser.parse_args()
    before = inventory(args.baseline)
    after = Counter()
    for directory in args.candidate:
        after.update(inventory(directory))
    if before != after:
        raise SystemExit(f"Missing: {before - after}\nAdded: {after - before}")
    print(f"Matched {sum(before.values())} cases in {len({name for name, _ in before})} classes")


if __name__ == "__main__":
    main()
