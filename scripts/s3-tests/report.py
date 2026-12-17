"""Compares an s3-tests JUnit report with the pass list: the pass rate, the pass-listed tests that did not pass
(regressions), and the passing tests the list does not have yet.

  python3 -I scripts/s3-tests/report.py --junit target/s3-tests/junit.xml --pass-list scripts/s3-tests/phase1-pass-list.txt [--update]

Exits 1 if there are regressions. --update first rewrites the pass list as every test that passed.
"""
import argparse
import xml.etree.ElementTree as ET
from dataclasses import dataclass


@dataclass
class Report:
    passed: int
    total: int
    regressions: list
    newly_passing: list


def node_id(classname, name):
    """`s3tests.functional.test_s3`, `test_x[a]` -> `s3tests/functional/test_s3.py::test_x[a]`."""
    return classname.replace(".", "/") + ".py::" + name


def parse_junit(path):
    """Node id -> passed. A testcase passes when it has no failure, error or skipped child; a node id seen more than
    once (pytest may add an entry for a teardown error) passes only if every entry passed."""
    results = {}
    for case in ET.parse(path).getroot().iter("testcase"):
        test = node_id(case.get("classname", ""), case.get("name", ""))
        ok = not any(case.find(tag) is not None for tag in ("failure", "error", "skipped"))
        results[test] = results.get(test, True) and ok
    return results


def compare(results, pass_list):
    passed = {t for t, ok in results.items() if ok}
    return Report(
        passed=len(passed),
        total=len(results),
        regressions=sorted(pass_list - passed),
        newly_passing=sorted(passed - pass_list))


def format_report(report):
    pct = 100.0 * report.passed / report.total if report.total else 0.0
    lines = [f"s3-tests: {report.passed} passed of {report.total} ({pct:.1f}%)",
             f"regressions: {len(report.regressions)}"]
    lines += [f"  {t}" for t in report.regressions]
    lines.append(f"newly passing: {len(report.newly_passing)}")
    lines += [f"  {t}" for t in report.newly_passing]
    if report.newly_passing:
        lines.append("run with --update to add them to the pass list")
    return "\n".join(lines)


def read_pass_list(path):
    with open(path) as f:
        return {line.strip() for line in f if line.strip() and not line.startswith("#")}


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--junit", required=True)
    parser.add_argument("--pass-list", required=True)
    parser.add_argument("--update", action="store_true", help="rewrite the pass list as every test that passed")
    args = parser.parse_args(argv)
    results = parse_junit(args.junit)
    if args.update:
        with open(args.pass_list, "w") as f:
            f.writelines(t + "\n" for t in sorted(t for t, ok in results.items() if ok))
    report = compare(results, read_pass_list(args.pass_list))
    print(format_report(report))
    return 1 if report.regressions else 0


if __name__ == "__main__":
    import sys
    sys.exit(main(sys.argv[1:]))
