import unittest
from datetime import date

from backend_parsing.parser.pars_splits import (
    build_rows, fetch_splits, make_src_rk, parse_splits, raw_row_count)

REAL = {"splits": {"metadata": {"tradedate": {"type": "date", "bytes": 10, "max_size": 0},
                                "secid": {"type": "string", "bytes": 36, "max_size": 0},
                                "before": {"type": "int32"}, "after": {"type": "int32"}},
                   "columns": ["tradedate", "secid", "before", "after"],
                   "data": [["2024-02-08", "GEMA", 1, 10], ["2024-07-15", "VTBR", 5000, 1],
                            ["2021-07-30", "GE-RM", 8, 1], ["2025-08-05", "URKZ", 1, 100]]}}


def payload(rows):
    return {"splits": {"columns": ["tradedate", "secid", "before", "after"], "data": rows}}


class ParseSplitsTest(unittest.TestCase):
    def test_real_iss_shape_is_parsed(self):
        rows = {r['secid']: r for r in parse_splits(REAL)}
        self.assertEqual(rows['GEMA']['tradedate'], date(2024, 2, 8))
        self.assertEqual((rows['GEMA']['shares_before'], rows['GEMA']['shares_after']), (1, 10))
        self.assertEqual((rows['VTBR']['shares_before'], rows['VTBR']['shares_after']), (5000, 1))
        self.assertEqual(raw_row_count(REAL), 4)

    def test_invalid_and_duplicate_rows_are_skipped(self):
        rows = parse_splits(payload([
            ["2024-02-08", "GEMA", 1, 10], ["2024-02-08", "gema", 1, 10],
            ["2024-02-09", "BAD1", 0, 10], ["2024-02-09", "BAD2", 1, None],
            ["bad-date", "BAD3", 1, 10], ["2024-02-09", "SAME", 3, 3], ["2024-02-09", "", 1, 10]]))
        self.assertEqual([r['secid'] for r in rows], ['GEMA'])

    def test_missing_block_raises(self):
        with self.assertRaises(ValueError):
            parse_splits({"other": {"columns": ["a"], "data": []}})


class SrcRkTest(unittest.TestCase):
    def test_format_matches_parser_generate_src_rk(self):
        self.assertEqual(make_src_rk('GEMA', date(2024, 2, 8)), 'ac1af7b9617ffa67')
        self.assertEqual(make_src_rk('URKZ', '2025-08-05'), 'df85f377a162ac0c')

    def test_existing_keys_are_skipped(self):
        rows = parse_splits(REAL)
        existing = {make_src_rk('GEMA', date(2024, 2, 8))}
        new_rows, keys = build_rows(rows, existing)
        self.assertEqual(len(new_rows), 3)
        self.assertEqual(len(keys), 3)
        self.assertNotIn('GEMA', [r[1] for r in new_rows])
        self.assertEqual(new_rows[0][0], keys[0])


class FetchTest(unittest.TestCase):
    def test_pages_use_raw_row_offsets_until_empty(self):
        pages = [payload([["2024-02-08", "GEMA", 1, 10], ["2024-07-15", "VTBR", 5000, 1]]),
                 payload([["2025-08-05", "URKZ", 1, 100]])]
        calls = []

        def get_json(url, params):
            calls.append(params)
            return pages[len(calls) - 1] if len(calls) <= len(pages) else payload([])

        rows = fetch_splits(get_json)
        self.assertEqual([r['secid'] for r in rows], ['GEMA', 'VTBR', 'URKZ'])
        self.assertEqual(calls, [None, {'start': 2}, {'start': 3}])

    def test_repeated_page_stops(self):
        page = payload([["2024-02-08", "GEMA", 1, 10]])
        calls = []

        def get_json(url, params):
            calls.append(params)
            return page

        self.assertEqual(len(fetch_splits(get_json)), 1)
        self.assertEqual(calls, [None, {'start': 1}])


if __name__ == '__main__':
    unittest.main()
