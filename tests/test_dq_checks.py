import os
import sys
import unittest
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from greenplum.dq_checks import (CHECKS, SqlCheck, core_flow_result, grade,
                                 run_sql_checks, weekday_lag)


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql):
        self.conn.executed.append(sql)
        if self.conn.fail_on and self.conn.fail_on in sql:
            raise RuntimeError("relation does not exist")
        self.conn.last = sql

    def fetchone(self):
        return (self.conn.values.get(self.conn.last, 0),)


class FakeConn:
    def __init__(self, values=None, fail_on=None):
        self.values, self.fail_on, self.executed, self.rollbacks, self.last = values or {}, fail_on, [], 0, None

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        self.rollbacks += 1


def chk(**kw):
    base = dict(name="c", object_name="t", sql="SELECT 1", warn=1, crit=4)
    base.update(kw)
    return SqlCheck(**base)


class WeekdayLagTests(unittest.TestCase):
    def test_monday_after_friday_is_zero(self):
        self.assertEqual(weekday_lag(date(2026, 12, 4), date(2026, 12, 7)), 0)

    def test_tuesday_after_monday_is_zero(self):
        self.assertEqual(weekday_lag(date(2026, 12, 7), date(2026, 12, 8)), 0)

    def test_missing_two_weekdays(self):
        self.assertEqual(weekday_lag(date(2026, 12, 1), date(2026, 12, 4)), 2)

    def test_none_returns_none(self):
        self.assertIsNone(weekday_lag(None, date(2026, 12, 4)))


class GradeTests(unittest.TestCase):
    def test_pass_at_warn_boundary(self):
        r = grade(chk(), 1)
        self.assertEqual((r.status, r.severity), ("PASS", "INFO"))

    def test_warn_between(self):
        r = grade(chk(), 3)
        self.assertEqual((r.status, r.severity, r.threshold), ("FAIL", "WARN", 1))

    def test_critical_above_crit(self):
        r = grade(chk(), 5)
        self.assertEqual((r.status, r.severity, r.threshold), ("FAIL", "CRITICAL", 4))

    def test_zero_tolerance(self):
        self.assertEqual(grade(chk(warn=0, crit=0), 1).severity, "CRITICAL")
        self.assertEqual(grade(chk(warn=0, crit=0), 0).status, "PASS")

    def test_lower_is_bad(self):
        c = chk(warn=0.9, crit=0.5, higher_is_bad=False)
        self.assertEqual(grade(c, 0.95).status, "PASS")
        self.assertEqual(grade(c, 0.8).severity, "WARN")
        self.assertEqual(grade(c, 0.3).severity, "CRITICAL")

    def test_none_is_critical(self):
        r = grade(chk(), None)
        self.assertEqual((r.status, r.severity), ("FAIL", "CRITICAL"))


class RunTests(unittest.TestCase):
    def test_error_in_one_check_does_not_stop_others(self):
        checks = [chk(name="a", sql="SELECT bad"), chk(name="b", sql="SELECT ok")]
        conn = FakeConn({"SELECT ok": 0}, fail_on="bad")
        res = run_sql_checks(conn, checks)
        self.assertEqual([(r.check_name, r.status) for r in res], [("a", "ERROR"), ("b", "PASS")])
        self.assertEqual(conn.rollbacks, 2)

    def test_transform_applied_with_today(self):
        c = chk(sql="SELECT d", transform=weekday_lag)
        conn = FakeConn({"SELECT d": date(2026, 12, 1)})
        res = run_sql_checks(conn, [c], today=date(2026, 12, 4))
        self.assertEqual((res[0].value, res[0].status), (2.0, "FAIL"))


class CoreFlowTests(unittest.TestCase):
    def test_states(self):
        self.assertEqual(core_flow_result("success").status, "PASS")
        self.assertEqual(core_flow_result("running").severity, "WARN")
        self.assertEqual(core_flow_result(None).severity, "WARN")
        self.assertEqual(core_flow_result("failed").severity, "CRITICAL")


class CatalogTests(unittest.TestCase):
    def test_names_unique_and_read_only(self):
        names = [c.name for c in CHECKS]
        self.assertEqual(len(names), len(set(names)))
        for c in CHECKS:
            head = c.sql.lstrip().upper()
            self.assertTrue(head.startswith("SELECT"), c.name)
            for bad in ("INSERT ", "UPDATE ", "DELETE ", "TRUNCATE ", "DROP "):
                self.assertNotIn(bad, c.sql.upper(), c.name)


if __name__ == "__main__":
    unittest.main()
