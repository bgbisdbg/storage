import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from greenplum.check_results import (CheckResult, error_result, evaluate_max,
                                     save_results)


class FakeCursor:
    def __init__(self, store):
        self.store = store

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def executemany(self, sql, rows):
        self.store["sql"] = sql
        self.store["rows"] = list(rows)


class FakeConn:
    def __init__(self):
        self.store = {}
        self.commits = 0

    def cursor(self):
        return FakeCursor(self.store)

    def commit(self):
        self.commits += 1


class CheckResultTests(unittest.TestCase):
    def test_bad_status_rejected(self):
        with self.assertRaises(ValueError):
            CheckResult("c", "OK", "WARN")

    def test_bad_severity_rejected(self):
        with self.assertRaises(ValueError):
            CheckResult("c", "PASS", "HIGH")

    def test_evaluate_max_boundary_is_pass(self):
        self.assertEqual(evaluate_max("c", 5, 5).status, "PASS")

    def test_evaluate_max_above_threshold_fails(self):
        r = evaluate_max("c", 6, 5, severity="CRITICAL", object_name="t")
        self.assertEqual((r.status, r.severity, r.object_name), ("FAIL", "CRITICAL", "t"))

    def test_error_result_is_critical_and_truncated(self):
        r = error_result("c", Exception("x" * 1000))
        self.assertEqual((r.status, r.severity, len(r.details)), ("ERROR", "CRITICAL", 500))

    def test_save_results_order_count_and_commit(self):
        conn = FakeConn()
        res = [evaluate_max("a", 1, 2, object_name="t1"), error_result("b", Exception("boom"))]
        n = save_results(conn, "run1", "dq", res)
        self.assertEqual(n, 2)
        self.assertEqual(conn.commits, 1)
        self.assertEqual(conn.store["rows"][0],
                         ("run1", "dq", "a", "t1", "PASS", "WARN", 1, 2, ""))
        self.assertEqual(conn.store["rows"][1][4:6], ("ERROR", "CRITICAL"))


if __name__ == "__main__":
    unittest.main()
