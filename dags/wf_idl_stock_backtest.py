import json
import logging
import os
from datetime import datetime

import numpy as np
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

SQL = """
SELECT hk_ticker, secid, tradedate, adj_close, sma_50, sma_200, macd_hist, rsi_14
FROM idl.stock_features
ORDER BY hk_ticker, tradedate
"""


def evaluate(df, horizons, cost):
    df = df.sort_values(['hk_ticker', 'tradedate']).copy()
    if df.duplicated(['hk_ticker', 'tradedate']).any():
        raise ValueError('Duplicate ticker/date rows in IDL')
    cols = ['adj_close', 'sma_50', 'sma_200', 'macd_hist', 'rsi_14']
    for col in cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')
    df[cols] = df[cols].replace([np.inf, -np.inf], np.nan)
    valid = df[cols].notna().all(axis=1) & (df['adj_close'] > 0)
    score = (np.where(df.adj_close > df.sma_200, 1, -1)
             + np.where(df.adj_close > df.sma_50, 1, -1)
             + np.where(df.macd_hist > 0, 1, -1)
             + np.where(df.rsi_14 < 35, 1, np.where(df.rsi_14 > 70, -1, 0)))
    df['verdict'] = np.select([score >= 3, score >= 1, score >= -1],
                              ['BUY', 'HOLD', 'WAIT'], default='CAUTION')
    prices = df.groupby('hk_ticker', sort=False)['adj_close']
    entry = prices.shift(-1)
    results = []
    for horizon in horizons:
        exit_price = prices.shift(-(horizon + 1))
        mask = valid & (entry > 0) & (exit_price > 0)
        sample = df.loc[mask, ['hk_ticker', 'verdict']].copy()
        sample['gross'] = exit_price[mask] / entry[mask] - 1
        sample['net'] = exit_price[mask] * (1 - cost) / (entry[mask] * (1 + cost)) - 1
        groups = [('ALL_ELIGIBLE', sample)] + list(sample.groupby('verdict'))
        for name, group in groups:
            if group.empty:
                continue
            results.append(dict(horizon_sessions=horizon, verdict=name,
                observations=len(group), tickers=int(group.hk_ticker.nunique()),
                positive_pct=round(float((group.net > 0).mean() * 100), 3),
                mean_gross_pct=round(float(group.gross.mean() * 100), 3),
                mean_net_pct=round(float(group.net.mean() * 100), 3),
                median_net_pct=round(float(group.net.median() * 100), 3)))
    return results


def run(**context):
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    conf = context['dag_run'].conf or {}
    horizons = conf.get('horizons', [5, 20])
    if (not isinstance(horizons, list) or not horizons
            or any(type(h) is not int or not 1 <= h <= 252 for h in horizons)):
        raise ValueError('horizons must be a nonempty list of integers from 1 to 252')
    cost = float(conf.get('cost_bps_per_side', 10)) / 10000
    if not np.isfinite(cost) or not 0 <= cost < 0.1:
        raise ValueError('cost_bps_per_side must be from 0 to less than 1000')
    conn = PostgresHook(postgres_conn_id='greenplum').get_conn()
    try:
        conn.set_session(readonly=True)
        df = pd.read_sql_query(SQL, conn)
    finally:
        conn.close()
    exclude = set(os.environ.get('BDM_EXCLUDE_TICKERS',
        'AKMM,LQDT,SBMM,SBFR,SAFE,FIXR,LSRC').replace(' ', '').split(','))
    df = df[~df.secid.isin(exclude)]
    if df.empty:
        raise ValueError('No IDL stock history')
    result = dict(source='idl.stock_features',
        first_date=str(df.tradedate.min()), last_date=str(df.tradedate.max()),
        cost_bps_per_side=cost * 10000,
        summary=evaluate(df, sorted(set(horizons)), cost),
        limitations=[
            'Overlapping observations: not portfolio returns; no compounding or drawdown.',
            'Entry at next available session close; missing sessions may span long calendar gaps.',
            'Adjusted prices depend on correctness of IDL corporate-action adjustments.',
            'No historical liquidity filter, taxes, cash yield or executable-volume simulation.',
            'ALL_ELIGIBLE is a same-sample baseline, not a market index.',
            'Rules are unvalidated; this is not out-of-sample evidence of profitability.'
        ])
    logging.info('Stock signal backtest:\n%s', json.dumps(result, ensure_ascii=False, indent=2))
    return result


with DAG(
    dag_id='wf_idl_stock_backtest', start_date=datetime(2026, 10, 1),
    schedule=None, catchup=False, max_active_runs=1,
    tags=['idl', 'backtest', 'stocks'],
) as dag:
    PythonOperator(task_id='evaluate_signals', python_callable=run)
