"""Compares an s3-tests JUnit report with the pass lists: the pass rate, the pass-listed tests that did not pass
(regressions), and the passing tests no list has yet.

  python3 -I scripts/s3-tests/report.py --junit target/s3-tests/junit.xml --pass-list scripts/s3-tests/phase1-pass-list.txt
      [--pass-list scripts/s3-tests/phase2-pass-list.txt] [--subset] [--update] [--exceptions FILE]

--pass-list may be repeated: the lists are one set for every check.

Exits 1 if there are regressions. A pass-listed test missing from the report is a regression, unless --subset says
the run was partial (pytest -k ...): then only the pass-listed tests that ran are checked. --update adds every test
that passed and is on no list to the last list given; it never removes one, so a regression stays listed (and
reported) until fixed or removed by hand.

--exceptions names a file of pass-listed tests that are known gaps of the server under test (lines `node-id  # reason`;
blank and `#` lines are ignored). They are removed from the pass lists before regressions are computed, so they never
fail the run; one that passed is listed ("the list can shrink"). An exception naming a test not on the pass list is an
error: exit 2.
"""
import argparse
import sys
import xml.etree.ElementTree as ET
from dataclasses import dataclass


@dataclass
class Report:
    passed: int
    total: int
    regressions: list
    newly_passing: list
    not_run: int = 0
    excepted: int = 0
    excepted_passing: tuple = ()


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


def apply_exceptions(results, pass_list, exceptions):
    """The pass list without the exceptions, and the excepted tests that passed. Raises ValueError for exceptions
    that are not on the pass list."""
    unknown = sorted(exceptions - pass_list)
    if unknown:
        raise ValueError("exceptions not on the pass list:\n" + "\n".join(f"  {t}" for t in unknown))
    passing = tuple(sorted(t for t in exceptions if results.get(t)))
    return pass_list - exceptions, passing


def format_report(report):
    pct = 100.0 * report.passed / report.total if report.total else 0.0
    lines = [f"s3-tests: {report.passed} passed of {report.total} ({pct:.1f}%)",
             f"regressions: {len(report.regressions)}"]
    lines += [f"  {t}" for t in report.regressions]
    if report.not_run:
        lines.append(f"partial run: {report.not_run} pass-listed tests not run")
    if report.excepted:
        lines.append(f"excepted: {report.excepted}")
    if report.excepted_passing:
        lines.append("excepted but passing (the list can shrink):")
        lines += [f"  {t}" for t in report.excepted_passing]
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
    parser.add_argument("--pass-list", required=True, action="append",
                        help="may be repeated; --update adds to the last")
    parser.add_argument("--subset", action="store_true", help="a partial run: check only the listed tests that ran")
    parser.add_argument("--exceptions", help="a file of pass-listed tests that are known gaps (node-id  # reason)")
    parser.add_argument("--update", action="store_true", help="add the newly passing tests to the last pass list")
    args = parser.parse_args(argv)
    results = parse_junit(args.junit)
    lists = [read_pass_list(path) for path in args.pass_list]
    pass_list = set().union(*lists)
    try:
        exceptions = read_pass_list(args.exceptions) if args.exceptions else set()
        exceptions = {line.split("#", 1)[0].strip() for line in exceptions}
        checked, passing = apply_exceptions(results, pass_list, exceptions)
    except (OSError, ValueError) as e:
        print(f"report.py: {e}", file=sys.stderr)
        return 2
    report = compare(results, checked, args.subset)
    if args.update:
        added = {t for t, ok in results.items() if ok} - pass_list
        with open(args.pass_list[-1], "w") as f:
            f.writelines(t + "\n" for t in sorted(lists[-1] | added))
        pass_list |= added
        report = compare(results, pass_list - exceptions, args.subset)
    # Only regressions leave out the exceptions: an excepted test that passed is on the list, so not newly passing.
    report.newly_passing = sorted({t for t, ok in results.items() if ok} - pass_list)
    report.excepted = len(exceptions)
    report.excepted_passing = passing
    print(format_report(report))
    return 1 if report.regressions else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
