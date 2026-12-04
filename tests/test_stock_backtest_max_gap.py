import unittest

import numpy as np
import pandas as pd

from greenplum.stock_backtest_diagnostics import diagnose


def frame():
    def mk(t, dates):
        n = len(dates)
        return pd.DataFrame(dict(hk_ticker=t, secid=t, tradedate=dates,
                                 adj_close=np.linspace(100, 120, n),
                                 sma_50=1.0, sma_200=1.0, macd_hist=1.0, rsi_14=50.0))

    full = pd.bdate_range('2024-01-01', periods=40)
    holed = pd.bdate_range('2024-01-01', periods=20).append(
        pd.bdate_range('2024-04-01', periods=20))
    return pd.concat([mk('A', full), mk('G', holed)], ignore_index=True)


class MaxGapTest(unittest.TestCase):
    def test_default_unchanged(self):
        a = diagnose(frame(), horizons=[5])
        b = diagnose(frame(), horizons=[5], max_gap_extra_days=None)
        self.assertEqual(a['horizons'], b['horizons'])
        self.assertNotIn('gap_filter', a['horizons'][0])

    def test_filter_drops_trades_across_hole(self):
        base = diagnose(frame(), horizons=[5])['horizons'][0]
        r = diagnose(frame(), horizons=[5], max_gap_extra_days=7)['horizons'][0]
        self.assertLess(r['observations'], base['observations'])
        gf = r['gap_filter']
        self.assertEqual(gf['max_calendar_days'], 14)
        self.assertEqual(gf['excluded_observations'], base['observations'] - r['observations'])
        self.assertGreater(gf['excluded_observations'], 0)
        self.assertEqual(gf['excluded_tickers'], 1)
        self.assertLess(r['quality']['calendar_days_max'], 15)

    def test_horizon_scaled_limit(self):
        r = diagnose(frame(), horizons=[5, 20], max_gap_extra_days=7)
        self.assertEqual([b['gap_filter']['max_calendar_days'] for b in r['horizons']], [14, 35])

    def test_large_extra_keeps_everything(self):
        base = diagnose(frame(), horizons=[5])['horizons'][0]['observations']
        r = diagnose(frame(), horizons=[5], max_gap_extra_days=1000)['horizons'][0]
        self.assertEqual(r['observations'], base)
        self.assertEqual(r['gap_filter']['excluded_observations'], 0)

    def test_invalid_value(self):
        for bad in (-1, float('nan'), float('inf'), True, '7'):
            with self.assertRaises(ValueError):
                diagnose(frame(), max_gap_extra_days=bad)


if __name__ == '__main__':
    unittest.main()
