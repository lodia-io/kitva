"""Compares ginkgo's JUnit report with the conformance list on stdin, one spec name a line.

Exits 0 when the specs that passed are exactly the list's, each once, and none failed or was skipped at run time.
Otherwise prints each problem on a line and exits 1.
"""

import collections
import sys
import xml.etree.ElementTree as ET

SPEC = "[It] "
SHOWN = 5


def names(counter):
    shown = sorted(counter)[:SHOWN]
    more = len(counter) - len(shown)
    return "; ".join(shown) + (f"; and {more} more" if more > 0 else "")


def check(path, want):
    try:
        root = ET.parse(path).getroot()
    except (OSError, ET.ParseError) as err:
        return [f"{path} cannot be read: {err}"], 0

    problems = []
    passed = collections.Counter()
    for suite in root.iter("testsuite"):
        for prop in suite.iter("property"):
            if prop.get("name") == "SuiteSucceeded" and prop.get("value") != "true":
                problems.append("ginkgo's SuiteSucceeded is not true")
    if root.get("failures") != "0" or root.get("errors") != "0":
        problems.append(f"the report counts {root.get('failures')} failures and {root.get('errors')} errors")

    for case in root.iter("testcase"):
        name = case.get("name", "")
        skipped = case.find("skipped")
        if case.find("failure") is not None or case.find("error") is not None:
            problems.append(f"failed: {name}")
        elif skipped is not None:
            message = skipped.get("message", "")
            if message != "skipped":
                problems.append(f"skipped at run time ({message}): {name}")
            elif "[Conformance]" in name:
                problems.append(f"a conformance spec did not run: {name}")
        elif case.get("status") != "passed":
            problems.append(f"status {case.get('status')}: {name}")
        elif name.startswith(SPEC):
            passed[name[len(SPEC):]] += 1

    missing = want - passed
    extra = passed - want
    if missing:
        problems.append(f"{sum(missing.values())} specs of the list did not pass: {names(missing)}")
    if extra:
        problems.append(f"{sum(extra.values())} specs passed that are not on the list or passed twice: {names(extra)}")
    return problems, sum(passed.values())


def main():
    if len(sys.argv) != 2:
        print("expected one JUnit report")
        return 1
    want = collections.Counter(line for line in sys.stdin.read().splitlines() if line)
    if not want:
        print("the conformance list is empty")
        return 1
    problems, passed = check(sys.argv[1], want)
    if problems:
        print("\n".join(problems))
        return 1
    print(f"the {passed} specs that passed are the {sum(want.values())} of the list, none failed or was skipped at run time")
    return 0


if __name__ == "__main__":
    sys.exit(main())
