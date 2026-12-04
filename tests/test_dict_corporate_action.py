import unittest
from datetime import date
from decimal import Decimal

from greenplum.dict_corporate_action import classify, fetch_splits, parse_splits


def payload(rows, columns=('tradedate', 'secid', 'before', 'after')):
    return {'splits': {'columns': list(columns), 'data': rows},
            'splits.cursor': {'columns': ['INDEX', 'TOTAL'], 'data': [[0, len(rows)]]}}


class ParseSplitsTest(unittest.TestCase):
    def test_coefficients_follow_after_over_before(self):
        rows = parse_splits(payload([
            ['2024-02-08', 'GEMA', 1, 10],
            ['2024-07-15', 'VTBR', 5000, 1],
            ['2021-07-30', 'GE-RM', 8, 1],
            ['2025-08-05', 'URKZ', 1, 100],
        ]))
        by_secid = {r['secid']: r for r in rows}
        self.assertEqual(by_secid['GEMA']['split_coef'], Decimal('10'))
        self.assertEqual(by_secid['VTBR']['split_coef'], Decimal('0.0002'))
        self.assertEqual(by_secid['GE-RM']['split_coef'], Decimal('0.125'))
        self.assertEqual(by_secid['URKZ']['effective_date'], date(2025, 8, 5))
        self.assertEqual(by_secid['VTBR']['action_type'], 'consolidation')
        self.assertEqual(by_secid['GEMA']['action_type'], 'split')

    def test_columns_are_found_case_insensitively_in_any_order(self):
        rows = parse_splits({'splits': {'columns': ['SECID', 'AFTER', 'BEFORE', 'TRADEDATE'],
                                        'data': [['GMKN', 100, 1, '2024-04-08']]}})
        self.assertEqual(rows[0]['split_coef'], Decimal('100'))

    def test_invalid_rows_and_duplicates_are_skipped(self):
        rows = parse_splits(payload([
            ['2024-02-08', 'GEMA', 1, 10],
            ['2024-02-08', 'GEMA', 1, 10],
            ['2024-02-09', 'BAD1', 0, 10],
            ['2024-02-09', 'BAD2', 1, None],
            ['not-a-date', 'BAD3', 1, 10],
            ['2024-02-09', 'SAME', 3, 3],
            ['2024-02-09', '', 1, 10],
        ]))
        self.assertEqual([r['secid'] for r in rows], ['GEMA'])

    def test_missing_block_raises(self):
        with self.assertRaises(ValueError):
            parse_splits({'other': {'columns': ['a'], 'data': []}})


class ClassifyTest(unittest.TestCase):
    def test_price_consistent_with_split_is_verified(self):
        status, residual = classify(Decimal('10'), 1278, 155.85)
        self.assertEqual(status, 'verified_primary')
        self.assertAlmostEqual(residual, 0.2195, places=3)

    def test_price_not_scaled_needs_review(self):
        status, residual = classify(Decimal('10'), 100, 100)
        self.assertEqual(status, 'detected_needs_review')
        self.assertAlmostEqual(residual, 9.0, places=6)

    def test_consolidation_is_validated_with_fractional_coefficient(self):
        status, _ = classify(Decimal('0.0002'), 0.02, 100)
        self.assertEqual(status, 'verified_primary')

    def test_missing_prices_do_not_verify(self):
        self.assertEqual(classify(Decimal('10'), None, 100), ('loaded_from_moex_iss', None))
        self.assertEqual(classify(Decimal('10'), 100, None), ('loaded_from_moex_iss', None))
        self.assertEqual(classify(Decimal('10'), 0, 100), ('loaded_from_moex_iss', None))


class FakeResponse:
    def __init__(self, data):
        self.data = data

    def raise_for_status(self):
        return None

    def json(self):
        return self.data


class FakeSession:
    def __init__(self, pages):
        self.pages = pages
        self.starts = []

    def get(self, url, params=None, timeout=None):
        self.starts.append(params['start'])
        index = len(self.starts) - 1
        data = self.pages[index] if index < len(self.pages) else payload([])
        return FakeResponse(data)


class FetchSplitsTest(unittest.TestCase):
    def test_pagination_uses_raw_row_offsets_until_empty_page(self):
        session = FakeSession([
            payload([['2024-02-08', 'GEMA', 1, 10], ['2024-07-15', 'VTBR', 5000, 1]]),
            payload([['2025-08-05', 'URKZ', 1, 100]]),
        ])
        rows = fetch_splits(session)
        self.assertEqual([r['secid'] for r in rows], ['GEMA', 'VTBR', 'URKZ'])
        self.assertEqual(session.starts, [0, 2, 3])

    def test_repeated_page_stops_loading(self):
        page = payload([['2024-02-08', 'GEMA', 1, 10]])
        session = FakeSession([page, page, page])
        rows = fetch_splits(session)
        self.assertEqual(len(rows), 1)
        self.assertEqual(session.starts, [0, 1])


if __name__ == '__main__':
    unittest.main()
