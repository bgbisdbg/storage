import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from greenplum.qa_runner import (core_flow_result, grade, list_sql_files, missing_blocks_results,
                                 replace_results, run_layer, run_sql_file, validate_sql)

SQL_DIR = ROOT / "backend_parsing" / "sql_csripts"


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        if self.conn.fail_on and self.conn.fail_on in sql:
            raise RuntimeError("relation does not exist")

    def executemany(self, sql, rows):
        self.conn.inserted.extend(rows)

    def fetchall(self):
        return self.conn.rows


class FakeConn:
    def __init__(self, rows=None, fail_on=None):
        self.rows, self.fail_on = rows or [], fail_on
        self.executed, self.inserted, self.rollbacks, self.commits = [], [], 0, 0

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        self.rollbacks += 1

    def commit(self):
        self.commits += 1


def write(tmp, rel, text):
    p = Path(tmp) / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding="utf-8")
    return p


class ValidateTests(unittest.TestCase):
    def test_select_and_with_allowed(self):
        validate_sql("SELECT 1;")
        validate_sql("-- c\nWITH a AS (SELECT 1) SELECT * FROM a")

    def test_write_and_multi_statement_rejected(self):
        for bad in ("DELETE FROM t", "SELECT 1; SELECT 2", "WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a",
                    "SELECT 1 FROM t; DROP TABLE t", "", "-- only comment"):
            with self.assertRaises(ValueError, msg=bad):
                validate_sql(bad)

    def test_forbidden_word_in_string_or_comment_is_ok(self):
        validate_sql("SELECT 'update me' AS details -- delete this\n, created_at FROM t")


class GradeTests(unittest.TestCase):
    def test_boundaries_higher_is_bad(self):
        self.assertEqual(grade("c", "t", 1, 1, 4, True).status, "PASS")
        self.assertEqual(grade("c", "t", 3, 1, 4, True).severity, "WARN")
        r = grade("c", "t", 5, 1, 4, True)
        self.assertEqual((r.severity, r.threshold), ("CRITICAL", 4.0))

    def test_zero_tolerance_and_lower_is_bad(self):
        self.assertEqual(grade("c", "t", 1, 0, 0, True).severity, "CRITICAL")
        self.assertEqual(grade("c", "t", 0.95, 0.9, 0.5, False).status, "PASS")
        self.assertEqual(grade("c", "t", 0.8, 0.9, 0.5, False).severity, "WARN")
        self.assertEqual(grade("c", "t", 0.3, 0.9, 0.5, False).severity, "CRITICAL")

    def test_none_is_critical_and_decimal_ok(self):
        self.assertEqual(grade("c", "t", None, 1, 4, True).severity, "CRITICAL")
        from decimal import Decimal
        self.assertEqual(grade("c", "t", Decimal("0.997"), Decimal("0.9"), Decimal("0.5"), False).status, "PASS")


class RunFileTests(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.tmp = tempfile.mkdtemp()

    def test_rows_become_results(self):
        p = write(self.tmp, "a.sql", "SELECT 1")
        conn = FakeConn(rows=[("x", "t", 0, 0, 0, True, "d"), ("y", "t", 2, 0, 1, True, "d")])
        res = run_sql_file(conn, p)
        self.assertEqual([(r.check_name, r.severity) for r in res], [("x", "INFO"), ("y", "CRITICAL")])

    def test_bad_file_is_error_and_does_not_stop_layer(self):
        write(self.tmp, "qa/idl/01_bad.sql", "DELETE FROM t")
        write(self.tmp, "qa/idl/02_ok.sql", "SELECT 1")
        conn = FakeConn(rows=[("ok", "t", 0, 0, 0, True, "")])
        res = run_layer(conn, "idl", base_dir=self.tmp)
        self.assertEqual([(r.check_name, r.status) for r in res], [("01_bad", "ERROR"), ("ok", "PASS")])

    def test_db_error_and_empty_and_wrong_columns(self):
        p = write(self.tmp, "a.sql", "SELECT 1 FROM missing")
        self.assertEqual(run_sql_file(FakeConn(fail_on="missing"), p)[0].status, "ERROR")
        self.assertEqual(run_sql_file(FakeConn(rows=[]), p)[0].status, "ERROR")
        self.assertEqual(run_sql_file(FakeConn(rows=[("x", "t", 1)]), p)[0].status, "ERROR")

    def test_heavy_files_only_on_heavy_day(self):
        write(self.tmp, "qa/rdv/01_a.sql", "SELECT 1")
        write(self.tmp, "qa/rdv/heavy_02_b.sql", "SELECT 1")
        self.assertEqual([f.name for f in list_sql_files("rdv", False, self.tmp)], ["01_a.sql"])
        self.assertEqual(len(list_sql_files("rdv", True, self.tmp)), 2)

    def test_layer_without_tests_is_warning(self):
        res = run_layer(FakeConn(), "nope", base_dir=self.tmp)
        self.assertEqual((res[0].status, res[0].severity), ("FAIL", "WARN"))


class MiscTests(unittest.TestCase):
    def test_core_flow_states(self):
        self.assertEqual(core_flow_result("success").status, "PASS")
        self.assertEqual(core_flow_result("running").severity, "WARN")
        self.assertEqual(core_flow_result(None).severity, "WARN")
        self.assertEqual(core_flow_result("failed").severity, "CRITICAL")

    def test_missing_blocks(self):
        res = missing_blocks_results(["qa_rdv"], ["qa_rdv", "qa_idl"])
        self.assertEqual([(r.check_name, r.severity) for r in res], [("qa_idl_ran", "CRITICAL")])

    def test_replace_results_deletes_then_inserts_and_commits(self):
        conn = FakeConn()
        n = replace_results(conn, "run1", "qa_idl", [grade("c", "t", 0, 0, 0, True, "d")])
        self.assertEqual(n, 1)
        self.assertIn("DELETE FROM ops.check_result", conn.executed[0][0])
        self.assertEqual(conn.executed[0][1], ("run1", "qa_idl"))
        self.assertEqual((len(conn.inserted), conn.commits), (1, 1))


class RepoSqlTests(unittest.TestCase):
    def test_all_repo_qa_files_are_valid_read_only_selects(self):
        files = [f for layer in ("idl", "rdv") for f in list_sql_files(layer, True, SQL_DIR) or []]
        self.assertGreaterEqual(len(files), 5)
        for f in files:
            text = f.read_text(encoding="utf-8")
            validate_sql(text)
            for col in ("check_name", "object_name", "value", "warn", "crit", "higher_is_bad", "details"):
                self.assertIn(col, text, f"{f.name}: нет колонки {col}")


if __name__ == "__main__":
    unittest.main()
