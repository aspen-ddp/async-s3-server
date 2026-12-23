"""Tests for report.py: python3 -I -m unittest discover -s scripts/s3-tests -p 'test_*.py'"""
import contextlib
import io
import os
import tempfile
import unittest

from report import Report, compare, format_report, main, node_id, parse_junit

MOD = "s3tests.functional.test_s3"


def junit(*cases):
    """A JUnit file body; each case is (name, child) with child None, 'failure', 'error' or 'skipped'."""
    body = "".join(
        f'<testcase classname="{MOD}" name="{name}" time="0.1">'
        + (f'<{child} message="m">trace</{child}>' if child else "")
        + "</testcase>"
        for name, child in cases)
    return f'<?xml version="1.0" encoding="utf-8"?><testsuites><testsuite name="pytest">{body}</testsuite></testsuites>'


def nid(name):
    return f"s3tests/functional/test_s3.py::{name}"


class ReportTest(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def write(self, name, text):
        path = os.path.join(self.dir.name, name)
        with open(path, "w") as f:
            f.write(text)
        return path

    def run_main(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            status = main(list(argv))
        return status, out.getvalue()

    def test_node_id(self):
        self.assertEqual(node_id(MOD, "test_x"), "s3tests/functional/test_s3.py::test_x")
        self.assertEqual(node_id(MOD, "test_x[a]"), "s3tests/functional/test_s3.py::test_x[a]")

    def test_only_a_case_without_failure_error_or_skipped_passes(self):
        path = self.write("j.xml", junit(("ok", None), ("f", "failure"), ("e", "error"), ("s", "skipped")))
        self.assertEqual(parse_junit(path), {nid("ok"): True, nid("f"): False, nid("e"): False, nid("s"): False})

    def test_a_teardown_error_entry_makes_the_test_not_passed(self):
        for cases in ([("t", None), ("t", "error")], [("t", "error"), ("t", None)]):
            path = self.write("j.xml", junit(*cases))
            self.assertEqual(parse_junit(path), {nid("t"): False}, cases)

    def test_a_failing_or_missing_pass_listed_test_is_a_regression(self):
        results = {nid("a"): True, nid("b"): False}
        report = compare(results, {nid("a"), nid("b"), nid("gone")})
        self.assertEqual(report, Report(passed=1, total=2, regressions=[nid("b"), nid("gone")], newly_passing=[]))
        path = self.write("j.xml", junit(("a", None), ("b", "failure")))
        plist = self.write("pass.txt", f"{nid('a')}\n{nid('b')}\n{nid('gone')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist)
        self.assertEqual(status, 1)
        self.assertIn("regressions: 2", out)
        self.assertIn(nid("gone"), out)

    def test_a_passing_test_not_in_the_pass_list_is_newly_passing(self):
        path = self.write("j.xml", junit(("a", None), ("b", None)))
        plist = self.write("pass.txt", f"{nid('a')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist)
        self.assertEqual(status, 0)
        self.assertIn("regressions: 0", out)
        self.assertIn("newly passing: 1", out)
        self.assertIn(nid("b"), out)
        self.assertIn("run with --update to add them to the pass list", out)

    def test_update_writes_the_sorted_passed_ids(self):
        path = self.write("j.xml", junit(("z", None), ("a", None), ("f", "failure")))
        plist = self.write("pass.txt", "")
        status, _ = self.run_main("--junit", path, "--pass-list", plist, "--update")
        self.assertEqual(status, 0)
        with open(plist) as f:
            self.assertEqual(f.read(), f"{nid('a')}\n{nid('z')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist)
        self.assertEqual(status, 0)
        self.assertIn("regressions: 0", out)
        self.assertIn("newly passing: 0", out)
        self.assertIn("s3-tests: 2 passed of 3 (66.7%)", out)

    def test_a_partial_run_counts_only_the_pass_listed_tests_it_ran(self):
        results = {nid("a"): True, nid("b"): False}
        report = compare(results, {nid("a"), nid("b"), nid("not_run")}, subset=True)
        self.assertEqual(report.regressions, [nid("b")])
        self.assertEqual(report.not_run, 1)
        path = self.write("j.xml", junit(("a", None), ("b", "failure")))
        plist = self.write("pass.txt", f"{nid('a')}\n{nid('b')}\n{nid('not_run')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist, "--subset")
        self.assertEqual(status, 1)
        self.assertIn("regressions: 1", out)
        self.assertIn("partial run: 1 pass-listed tests not run", out)

    def test_update_adds_passing_tests_and_keeps_regressed_and_unrun_ones(self):
        path = self.write("j.xml", junit(("a", None), ("b", "failure"), ("c", None)))
        plist = self.write("pass.txt", f"{nid('a')}\n{nid('b')}\n{nid('not_run')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist, "--update", "--subset")
        self.assertEqual(status, 1)
        self.assertIn("regressions: 1", out)
        with open(plist) as f:
            self.assertEqual(f.read(), "".join(f"{nid(n)}\n" for n in ("a", "b", "c", "not_run")))

    def test_pass_list_comments_and_blank_lines_are_ignored_even_indented(self):
        path = self.write("j.xml", junit(("a", None)))
        plist = self.write("pass.txt", f"# a comment\n   # indented comment\n\n  {nid('a')}  \n")
        status, out = self.run_main("--junit", path, "--pass-list", plist)
        self.assertEqual(status, 0, out)
        self.assertIn("regressions: 0", out)

    def test_an_excepted_failing_test_is_not_a_regression(self):
        path = self.write("j.xml", junit(("a", None), ("b", "failure")))
        plist = self.write("pass.txt", f"{nid('a')}\n{nid('b')}\n")
        exc = self.write("exc.txt", f"{nid('b')}  # known gap\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist, "--exceptions", exc)
        self.assertEqual(status, 0, out)
        self.assertIn("regressions: 0", out)
        self.assertIn("excepted: 1", out)
        self.assertNotIn("excepted but passing", out)

    def test_an_excepted_passing_test_is_listed_and_does_not_fail(self):
        path = self.write("j.xml", junit(("a", None), ("b", None)))
        plist = self.write("pass.txt", f"{nid('a')}\n{nid('b')}\n")
        exc = self.write("exc.txt", f"{nid('b')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist, "--exceptions", exc)
        self.assertEqual(status, 0, out)
        self.assertIn("excepted: 1", out)
        self.assertIn("excepted but passing (the list can shrink)", out)
        self.assertIn("newly passing: 0", out)
        self.assertNotIn("--update", out)
        self.assertIn(nid("b"), out)

    def test_an_exception_not_on_the_pass_list_is_an_error(self):
        path = self.write("j.xml", junit(("a", None)))
        plist = self.write("pass.txt", f"{nid('a')}\n")
        exc = self.write("exc.txt", f"{nid('other')}  # typo\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist, "--exceptions", exc)
        self.assertEqual(status, 2)
        self.assertIn(nid("other"), out)

    def test_a_missing_exceptions_file_is_an_error(self):
        path = self.write("j.xml", junit(("a", None)))
        plist = self.write("pass.txt", f"{nid('a')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist, "--exceptions", "/nonexistent/exc.txt")
        self.assertEqual(status, 2)
        self.assertIn("exc.txt", out)

    def test_exception_comments_and_blank_lines_are_ignored(self):
        path = self.write("j.xml", junit(("a", "failure")))
        plist = self.write("pass.txt", f"{nid('a')}\n")
        exc = self.write("exc.txt", f"# header\n\n   # indented\n  {nid('a')}   # why\n")
        status, out = self.run_main("--junit", path, "--pass-list", plist, "--exceptions", exc)
        self.assertEqual(status, 0, out)
        self.assertIn("excepted: 1", out)

    def test_several_pass_lists_are_one_set(self):
        path = self.write("j.xml", junit(("a", "failure"), ("b", "failure"), ("c", None), ("d", None)))
        one = self.write("one.txt", f"{nid('a')}\n{nid('c')}\n")
        two = self.write("two.txt", f"{nid('b')}\n{nid('d')}\n")
        lists = ("--junit", path, "--pass-list", one, "--pass-list", two)
        status, out = self.run_main(*lists)
        self.assertEqual(status, 1, out)
        self.assertIn(f"regressions: 2\n  {nid('a')}\n  {nid('b')}\n", out)
        self.assertIn("newly passing: 0", out)
        exc = self.write("exc.txt", f"{nid('a')}\n{nid('b')}\n")
        status, out = self.run_main(*lists, "--exceptions", exc)
        self.assertEqual(status, 0, out)
        self.assertIn("excepted: 2", out)

    def test_update_adds_to_the_last_pass_list_only(self):
        path = self.write("j.xml", junit(("a", None), ("b", None), ("c", None)))
        first = f"# phase 1\n{nid('a')}\n"
        one = self.write("one.txt", first)
        two = self.write("two.txt", f"{nid('b')}\n")
        status, out = self.run_main("--junit", path, "--pass-list", one, "--pass-list", two, "--update")
        self.assertEqual(status, 0, out)
        self.assertIn("newly passing: 0", out)
        with open(one) as f:
            self.assertEqual(f.read(), first)
        with open(two) as f:
            self.assertEqual(f.read(), f"{nid('b')}\n{nid('c')}\n")

    def test_an_empty_run_reports_zero_percent(self):
        self.assertTrue(format_report(Report(0, 0, [], [])).startswith("s3-tests: 0 passed of 0 (0.0%)"))


if __name__ == "__main__":
    unittest.main()
