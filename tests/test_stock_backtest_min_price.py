import unittest

import numpy as np
import pandas as pd

from greenplum.stock_backtest_diagnostics import diagnose


def frame():
    dates = pd.date_range('2024-01-01', periods=40)

    def mk(t, prices):
        return pd.DataFrame(dict(hk_ticker=t, secid=t, tradedate=dates, adj_close=prices,
                                 sma_50=1.0, sma_200=1.0, macd_hist=1.0, rsi_14=50.0))

    return pd.concat([mk('A', np.linspace(100, 120, 40)), mk('P', [0.02, 0.01] * 20)],
                     ignore_index=True)


class MinPriceTest(unittest.TestCase):
    def test_default_keeps_all_tickers(self):
        r = diagnose(frame(), horizons=[5])
        self.assertEqual(r['horizons'][0]['overall']['tickers'], 2)
        self.assertEqual(r['min_price'], 0.0)

    def test_min_price_drops_penny_ticker(self):
        r = diagnose(frame(), horizons=[5], min_price=1)
        self.assertEqual(r['horizons'][0]['overall']['tickers'], 1)
        base = diagnose(frame(), horizons=[5])['horizons'][0]['observations']
        self.assertLess(r['horizons'][0]['observations'], base)

    def test_zero_matches_previous_behaviour(self):
        a = diagnose(frame(), horizons=[5, 20])
        b = diagnose(frame(), horizons=[5, 20], min_price=0)
        self.assertEqual(a['horizons'], b['horizons'])

    def test_invalid_min_price(self):
        for bad in (-1, float('nan'), float('inf'), True, '1'):
            with self.assertRaises(ValueError):
                diagnose(frame(), min_price=bad)


if __name__ == '__main__':
    unittest.main()
