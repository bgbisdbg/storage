import json
import logging
import os
from datetime import datetime

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from greenplum.stock_backtest_diagnostics import diagnose

SQL = """
SELECT f.hk_ticker, f.secid, f.tradedate, f.adj_close, f.sma_50, f.sma_200,
       f.macd_hist, f.rsi_14, d.value
FROM idl.stock_features f
LEFT JOIN idl.stock_daily d
       ON d.hk_ticker = f.hk_ticker AND d.tradedate = f.tradedate
ORDER BY f.hk_ticker, f.tradedate
"""

DEFAULT_LIQUIDITY_SCENARIOS = [0, 1000000, 10000000, 50000000, 100000000]


def run(**context):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    conf = context['dag_run'].conf or {}
    horizons = conf.get('horizons', [5, 20])
    cost_bps = float(conf.get('cost_bps_per_side', 10))
    top_n = conf.get('top_n', 10)
    # 0 = без фильтра; например {"min_price": 1} убирает копеечные бумаги
    min_price = conf.get('min_price', 0)
    # None = без фильтра; например {"max_gap_extra_days": 7} отсекает сделки через дыры в данных
    max_gap_extra_days = conf.get('max_gap_extra_days')
    # None = без фильтра; например {"min_median_value": 10000000} = медиана оборота за 20 сессий не ниже 10 млн руб.
    min_median_value = conf.get('min_median_value')
    liquidity_scenarios = conf.get('liquidity_scenarios', DEFAULT_LIQUIDITY_SCENARIOS)
    # Validate configuration before reading the database.
    empty = pd.DataFrame(columns=['hk_ticker', 'secid', 'tradedate', 'adj_close',
                                  'sma_50', 'sma_200', 'macd_hist', 'rsi_14', 'value'])
    if not isinstance(horizons, list):
        raise ValueError('horizons must be a list')
    diagnose(empty, horizons, cost_bps, top_n, min_price, max_gap_extra_days,
             min_median_value, liquidity_scenarios)
    conn = PostgresHook(postgres_conn_id='greenplum').get_conn()
    try:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute(SQL)
            df = pd.DataFrame.from_records(cur.fetchall(), columns=[c[0] for c in cur.description])
    finally:
        conn.close()
    excluded = set(os.environ.get('BDM_EXCLUDE_TICKERS',
        'AKMM,LQDT,SBMM,SBFR,SAFE,FIXR,LSRC').replace(' ', '').split(','))
    df = df.loc[~df.secid.isin(excluded)].copy()
    if df.empty:
        raise ValueError('No IDL stock history')
    report = diagnose(df, horizons, cost_bps, top_n, min_price, max_gap_extra_days,
                      min_median_value, liquidity_scenarios)
    summary = []
    for block in report['horizons']:
        horizon = block['horizon_sessions']
        if not block['observations']:
            summary.append(dict(horizon_sessions=horizon, observations=0))
            continue
        groups = [dict(verdict='ALL_ELIGIBLE', **block['overall'])] + block['by_verdict']
        fee = cost_bps / 10000
        for g in groups:
            summary.append(dict(horizon_sessions=horizon, **g,
                mean_gross_pct=((1 + g['mean_net_pct'] / 100) * (1 + fee) / (1 - fee) - 1) * 100))
        for section, value in block.items():
            logging.info('Stock backtest diagnostic horizon=%s section=%s:\n%s',
                         horizon, section, json.dumps(value, ensure_ascii=False, allow_nan=False))
    result = dict(source='idl.stock_features', first_date=str(df.tradedate.min()),
        last_date=str(df.tradedate.max()), cost_bps_per_side=cost_bps,
        min_price=report['min_price'], max_gap_extra_days=report['max_gap_extra_days'],
        min_median_value=report['min_median_value'],
        rows=report['rows'], invalid_signal_rows=report['invalid_signal_rows'], summary=summary,
        limitations=[
            'Overlapping observations, not independent trades or portfolio returns.',
            'Sessions are available rows per ticker, not a common market calendar.',
            'Signals are unchanged SMA/MACD/RSI rules; report-bot parity is not established.',
            'Corporate adjustments include heuristic split detection; not point-in-time audited.',
            'Liquidity is an optional turnover filter and report; no order-book depth, slippage model, taxes or formal significance tests.',
            'Ticker extremes rank ticker/verdict groups without a minimum sample size.',
            'Same-date comparison equally weights paired dates; it is not portfolio PnL.',
            'Period groups use signal date; outcomes may extend beyond the period.',
            'Gap filter uses the future exit date (look-ahead); real halts would trap a position, see gap_filter section.',
            'Detailed diagnostics are in task logs, not XCom. No tables are modified.',
            'Results are exploratory, not out-of-sample evidence of profitability.'
        ])
    logging.info('Stock signal backtest:\n%s', json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return result


with DAG(
    dag_id='wf_idl_stock_backtest', start_date=datetime(2026, 10, 1),
    schedule=None, catchup=False, max_active_runs=1, tags=['idl', 'backtest', 'stocks'],
) as dag:
    PythonOperator(task_id='evaluate_signals', python_callable=run)
