from common.config import env

# Фонды денежного рынка и БПИФ: не акции, в анализ не берём
EXCLUDE = env("BDM_EXCLUDE_TICKERS", "AKMM,LQDT,SBMM,SBFR,SAFE,FIXR,LSRC").split(",")

TRADEDATE = "SELECT tradedate FROM bdm.v_last_trade_date"

SIGNALS = """
    SELECT secid, instrument_type, signal_code, direction_txt,
           round(strength::numeric, 2) AS strength, details
    FROM bdm.v_signals_latest
    WHERE secid <> ALL(%(excl)s)
    ORDER BY instrument_type, secid LIMIT 40
"""

STOCKS = """
    SELECT secid, close, round(return_1d::numeric, 4) AS ret_1d,
           round(rsi_14::numeric, 1) AS rsi,
           round(macd_hist::numeric, 4) AS macd_hist,
           round(dist_high_52w_pct::numeric, 1) AS dist_high_52w,
           above_sma200_flg AS above_sma200
    FROM bdm.v_stock_snapshot
    WHERE liquid_flg AND secid <> ALL(%(excl)s)
    ORDER BY avg_value_20d DESC NULLS LAST LIMIT 25
"""

BONDS = """
    SELECT secid, bond_class, round(yield_eff::numeric, 2) AS ytm,
           round(g_spread_bp::numeric) AS g_spread_bp,
           round(g_spread_chg_5d::numeric) AS chg_5d_bp
    FROM bdm.v_bond_snapshot
    WHERE liquid_flg AND g_spread_chg_5d IS NOT NULL
    ORDER BY abs(g_spread_chg_5d) DESC LIMIT 15
"""

ONE_STOCK = """
    SELECT secid, tradedate, close, round(return_1d::numeric, 4) AS ret_1d,
           round(rsi_14::numeric, 1) AS rsi,
           round(macd_hist::numeric, 4) AS macd_hist,
           round(dist_high_52w_pct::numeric, 1) AS dist_high_52w,
           above_sma200_flg AS above_sma200, liquid_flg AS liquid
    FROM bdm.v_stock_snapshot
    WHERE secid = %(secid)s
"""

REPORT_SECTIONS = {"signals": SIGNALS, "stocks": STOCKS, "bonds": BONDS}
