import json
import unittest

import numpy as np
import pandas as pd

from greenplum.stock_backtest_diagnostics import diagnose


def history(prices, ticker='A', buy=True):
    return pd.DataFrame(dict(hk_ticker=ticker, secid=ticker,
        tradedate=pd.date_range('2025-01-01', periods=len(prices)),
        adj_close=prices, sma_50=1 if buy else 10000,
        sma_200=1 if buy else 10000, macd_hist=1 if buy else -1, rsi_14=50))


class DiagnosticsTests(unittest.TestCase):
    def test_next_close_entry_and_horizon(self):
        b = diagnose(history([100, 200, 300, 400]), [2], 0)['horizons'][0]
        self.assertEqual(b['observations'], 1)
        self.assertAlmostEqual(b['overall']['mean_net_pct'], 100)
        self.assertEqual(b['extremes'][0]['entry_date'], '2025-01-02')
        self.assertEqual(b['extremes'][0]['exit_date'], '2025-01-04')

    def test_costs_and_flat_prices(self):
        b = diagnose(history([100] * 24), [5, 20], 10)
        for row, expected in zip(b['horizons'], [18, 3]):
            self.assertEqual(row['observations'], expected)
            self.assertAlmostEqual(row['overall']['mean_net_pct'], (.999 / 1.001 - 1) * 100)
            self.assertEqual(row['quality']['unchanged_price_pct'], 100)
        json.dumps(b, allow_nan=False)

    def test_tickers_do_not_mix(self):
        d = pd.concat([history([10] * 5, 'A'), history([1000] * 5, 'B')])
        b = diagnose(d.sample(frac=1, random_state=1), [2], 0)['horizons'][0]
        self.assertEqual(b['observations'], 4)
        self.assertEqual(b['overall']['mean_net_pct'], 0)

    def test_duplicate_dates_rejected(self):
        d = history([100] * 5)
        with self.assertRaises(ValueError):
            diagnose(pd.concat([d, d.iloc[:1]]))

    def test_invalid_signal_and_future_price(self):
        d = history([100] * 6)
        d.loc[0, 'rsi_14'] = np.nan
        d.loc[3, 'adj_close'] = np.inf
        b = diagnose(d, [1], 0)
        self.assertEqual(b['invalid_signal_rows'], 2)
        self.assertEqual(b['horizons'][0]['observations'], 0)

    def test_same_date_comparison(self):
        d = pd.concat([history([100, 100, 110], 'A'), history([100, 100, 100], 'B', False)])
        b = diagnose(d, [1], 0)['horizons'][0]['same_date_buy_minus_other']
        self.assertEqual(b['paired_dates'], 1)
        self.assertAlmostEqual(b['mean_daily_excess_pp'], 10)

    def test_empty_and_short_history(self):
        self.assertEqual(diagnose(history([100]), [5])['horizons'][0]['observations'], 0)
        self.assertEqual(diagnose(history([]), [5])['rows'], 0)

    def test_validation(self):
        for horizons in [[], [0], [True], [253]]:
            with self.assertRaises(ValueError):
                diagnose(history([100]), horizons)
        for fee in [-1, 1000, float('nan')]:
            with self.assertRaises(ValueError):
                diagnose(history([100]), [5], fee)


if __name__ == '__main__':
    unittest.main()
