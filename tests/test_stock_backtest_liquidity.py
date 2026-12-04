import unittest

import numpy as np
import pandas as pd

from greenplum.stock_backtest_diagnostics import diagnose, robust_stats


def frame(with_value=True):
    dates = pd.bdate_range('2024-01-01', periods=60)

    def mk(t, prices, value):
        df = pd.DataFrame(dict(hk_ticker=t, secid=t, tradedate=dates, adj_close=prices,
                               sma_50=1.0, sma_200=1.0, macd_hist=1.0, rsi_14=50.0))
        if with_value:
            df['value'] = value
        return df

    thin = np.where(np.arange(60) % 7 == 0, 300.0, 100.0)
    return pd.concat([mk('LIQ', np.linspace(100, 130, 60), 1e9),
                      mk('THIN', thin, 1e5)], ignore_index=True)


class LiquidityTest(unittest.TestCase):
    def test_default_has_no_liquidity_block(self):
        b = diagnose(frame(False), horizons=[5])['horizons'][0]
        self.assertNotIn('liquidity_scenarios', b)
        self.assertIn('robust', b)

    def test_min_median_value_drops_thin_ticker(self):
        base = diagnose(frame(), horizons=[5])['horizons'][0]
        r = diagnose(frame(), horizons=[5], min_median_value=1e6)['horizons'][0]
        self.assertEqual(base['overall']['tickers'], 2)
        self.assertEqual(r['overall']['tickers'], 1)
        self.assertLess(r['observations'], base['observations'])

    def test_scenarios_are_monotonic(self):
        b = diagnose(frame(), horizons=[5], liquidity_scenarios=[0, 1e6, 1e12])['horizons'][0]
        rows = b['liquidity_scenarios']
        self.assertEqual(rows[0]['observations'], b['observations'])
        self.assertLess(rows[1]['observations'], rows[0]['observations'])
        self.assertEqual(rows[2]['observations'], 0)

    def test_robust_fields(self):
        b = diagnose(frame(), horizons=[5])['horizons'][0]
        for k in ('mean_net_pct', 'winsorized_mean_pct', 'trimmed_mean_pct', 'median_net_pct'):
            self.assertIn(k, b['robust']['all'])
        self.assertIn('2024', b['robust']['buy_by_year'])

    def test_robust_resists_outlier(self):
        r = robust_stats(pd.Series([0.01] * 99 + [10.0]))
        self.assertGreater(r['mean_net_pct'], 10)
        self.assertLess(r['winsorized_mean_pct'], 5)
        self.assertAlmostEqual(r['trimmed_mean_pct'], 1.0)

    def test_requires_value_column(self):
        with self.assertRaises(ValueError):
            diagnose(frame(False), min_median_value=1e6)
        with self.assertRaises(ValueError):
            diagnose(frame(False), liquidity_scenarios=[1e6])

    def test_invalid_values(self):
        for bad in (-1, float('nan'), True, '5'):
            with self.assertRaises(ValueError):
                diagnose(frame(), min_median_value=bad)
        for bad in ([], [-1], 'x', list(range(11))):
            with self.assertRaises(ValueError):
                diagnose(frame(), liquidity_scenarios=bad)


if __name__ == '__main__':
    unittest.main()
