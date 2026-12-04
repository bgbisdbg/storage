import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from greenplum.qa_runner import list_sql_files, validate_sql

SQL_DIR = ROOT / "backend_parsing" / "sql_csripts"
NAME = re.compile(r"SELECT '([a-z0-9_]+)'::text AS check_name")
COLUMNS = ("AS check_name", "AS object_name", "AS value", "AS warn", "AS crit", "AS higher_is_bad", "AS details")


class CatalogTests(unittest.TestCase):
    def test_check_names_unique_within_layer(self):
        for layer in ("idl", "rdv"):
            names = []
            for f in list_sql_files(layer, True, SQL_DIR):
                names += NAME.findall(f.read_text(encoding="utf-8"))
            self.assertEqual(len(names), len(set(names)), f"дубли check_name в слое {layer}")

    def test_every_branch_has_all_columns(self):
        for layer in ("idl", "rdv"):
            for f in list_sql_files(layer, True, SQL_DIR):
                text = f.read_text(encoding="utf-8")
                validate_sql(text)
                counts = {c: text.count(c) for c in COLUMNS}
                self.assertEqual(len(set(counts.values())), 1, f"{f.name}: {counts}")

    def test_rdv_has_light_and_heavy_files(self):
        light = list_sql_files("rdv", False, SQL_DIR)
        every = list_sql_files("rdv", True, SQL_DIR)
        self.assertGreaterEqual(len(light), 8)
        self.assertGreater(len(every), len(light))


if __name__ == "__main__":
    unittest.main()
