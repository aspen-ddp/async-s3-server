"""Compares an s3-tests JUnit report with the pass list: the pass rate, the pass-listed tests that did not pass
(regressions), and the passing tests the list does not have yet.

  python3 -I scripts/s3-tests/report.py --junit target/s3-tests/junit.xml --pass-list scripts/s3-tests/phase1-pass-list.txt [--subset] [--update]

Exits 1 if there are regressions. A pass-listed test missing from the report is a regression, unless --subset says
the run was partial (pytest -k ...): then only the pass-listed tests that ran are checked. --update adds every test
that passed to the pass list; it never removes one, so a regression stays listed (and reported) until fixed or
removed by hand.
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
    not_run: int = 0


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


def compare(results, pass_list, subset=False):
    """With `subset`, pass-listed tests absent from `results` were not run: counted in `not_run`, not regressions."""
    passed = {t for t, ok in results.items() if ok}
    checked = pass_list & results.keys() if subset else pass_list
    return Report(
        passed=len(passed),
        total=len(results),
        regressions=sorted(checked - passed),
        newly_passing=sorted(passed - pass_list),
        not_run=len(pass_list - checked))


def format_report(report):
    pct = 100.0 * report.passed / report.total if report.total else 0.0
    lines = [f"s3-tests: {report.passed} passed of {report.total} ({pct:.1f}%)",
             f"regressions: {len(report.regressions)}"]
    lines += [f"  {t}" for t in report.regressions]
    if report.not_run:
        lines.append(f"partial run: {report.not_run} pass-listed tests not run")
    lines.append(f"newly passing: {len(report.newly_passing)}")
    lines += [f"  {t}" for t in report.newly_passing]
    if report.newly_passing:
        lines.append("run with --update to add them to the pass list")
    return "\n".join(lines)


def read_pass_list(path):
    with open(path) as f:
        stripped = (line.strip() for line in f)
        return {line for line in stripped if line and not line.startswith("#")}


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--junit", required=True)
    parser.add_argument("--pass-list", required=True)
    parser.add_argument("--subset", action="store_true", help="a partial run: check only the listed tests that ran")
    parser.add_argument("--update", action="store_true", help="add every test that passed to the pass list")
    args = parser.parse_args(argv)
    results = parse_junit(args.junit)
    pass_list = read_pass_list(args.pass_list)
    report = compare(results, pass_list, args.subset)
    if args.update:
        updated = pass_list | {t for t, ok in results.items() if ok}
        with open(args.pass_list, "w") as f:
            f.writelines(t + "\n" for t in sorted(updated))
        report = compare(results, updated, args.subset)
    print(format_report(report))
    return 1 if report.regressions else 0


if __name__ == "__main__":
    import sys
    sys.exit(main(sys.argv[1:]))
