"""Read-only signal diagnostics. No database or Airflow imports."""
import math

import numpy as np
import pandas as pd


def stats(g):
    q = g.net.quantile([.05, .25, .5, .75, .95])
    return dict(observations=len(g), tickers=int(g.hk_ticker.nunique()),
                positive_pct=float(g.net.gt(0).mean() * 100),
                mean_net_pct=float(g.net.mean() * 100),
                median_net_pct=float(g.net.median() * 100),
                quantiles_net_pct={str(k): float(v * 100) for k, v in q.items()})


def _mean_pct(s):
    return float(s.mean() * 100) if len(s) else None


def robust_stats(net):
    """Outlier-resistant view of net returns (fractions); values in percent."""
    n = len(net)
    if n == 0:
        return None
    lo, hi = net.quantile([.01, .99])
    k = int(n * 0.01)
    ordered = net.sort_values()
    core = ordered.iloc[k:n - k] if n - 2 * k > 0 else ordered
    top = ordered.iloc[n - max(k, 1):]
    total = float(net.sum())
    return dict(observations=n,
                mean_net_pct=float(net.mean() * 100),
                median_net_pct=float(net.median() * 100),
                winsorized_mean_pct=float(net.clip(lo, hi).mean() * 100),
                trimmed_mean_pct=float(core.mean() * 100),
                top1pct_observations=int(len(top)),
                top1pct_share_of_total_net_pct=float(top.sum() / total * 100) if total > 0 else None)


def liquidity_report(x, thresholds):
    """Results by minimum trailing-20-session median turnover (RUB) known at signal date."""
    rows = []
    for thr in sorted(set(float(t) for t in thresholds)):
        sub = x if thr == 0 else x.loc[x.liq20.ge(thr)]
        buy = sub.loc[sub.verdict.eq('BUY')]
        rows.append(dict(min_median_value=thr, observations=len(sub),
                         tickers=int(sub.hk_ticker.nunique()),
                         all_mean_net_pct=_mean_pct(sub.net),
                         buy_observations=len(buy),
                         buy_tickers=int(buy.hk_ticker.nunique()),
                         buy_mean_net_pct=_mean_pct(buy.net),
                         buy_median_net_pct=float(buy.net.median() * 100) if len(buy) else None,
                         buy_winsorized_mean_pct=(robust_stats(buy.net) or {}).get('winsorized_mean_pct')))
    return rows


def gap_report(x, ok, allowed_days):
    """Compare trades kept and excluded by the calendar-gap filter."""
    out = x.loc[~ok]
    buy = out.verdict.eq('BUY')
    return dict(max_calendar_days=int(allowed_days), total_observations=len(x),
                excluded_observations=len(out),
                excluded_pct=float(len(out) / len(x) * 100) if len(x) else 0.0,
                excluded_tickers=int(out.hk_ticker.nunique()),
                excluded_mean_net_pct=_mean_pct(out.net),
                excluded_median_net_pct=float(out.net.median() * 100) if len(out) else None,
                excluded_buy_observations=int(buy.sum()),
                excluded_buy_mean_net_pct=_mean_pct(out.net[buy]),
                kept_mean_net_pct=_mean_pct(x.net[ok]),
                kept_buy_mean_net_pct=_mean_pct(x.net[ok & x.verdict.eq('BUY')]),
                all_buy_mean_net_pct=_mean_pct(x.net[x.verdict.eq('BUY')]))


def _check_nonneg(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) \
            or not np.isfinite(value) or value < 0:
        raise ValueError(f'Invalid {name}')


def diagnose(source, horizons=(5, 20), cost_bps=10, top_n=10, min_price=0,
             max_gap_extra_days=None, min_median_value=None, liquidity_scenarios=None):
    if not 0 <= cost_bps < 1000 or not np.isfinite(cost_bps):
        raise ValueError('Invalid cost_bps')
    if not horizons or any(type(h) is not int or not 1 <= h <= 252 for h in horizons):
        raise ValueError('Invalid horizons')
    if type(top_n) is not int or not 1 <= top_n <= 50:
        raise ValueError('Invalid top_n')
    _check_nonneg(min_price, 'min_price')
    if max_gap_extra_days is not None:
        _check_nonneg(max_gap_extra_days, 'max_gap_extra_days')
    if min_median_value is not None:
        _check_nonneg(min_median_value, 'min_median_value')
    if liquidity_scenarios is not None:
        if not isinstance(liquidity_scenarios, (list, tuple)) or not 1 <= len(liquidity_scenarios) <= 10:
            raise ValueError('Invalid liquidity_scenarios')
        for t in liquidity_scenarios:
            _check_nonneg(t, 'liquidity_scenarios')
    if (min_median_value is not None or liquidity_scenarios is not None) \
            and 'value' not in source.columns:
        raise ValueError('Column value is required for liquidity options')
    d = source.sort_values(['hk_ticker', 'tradedate']).reset_index(drop=True).copy()
    d['tradedate'] = pd.to_datetime(d.tradedate, errors='raise')
    if d[['hk_ticker', 'tradedate']].isna().any().any():
        raise ValueError('Missing ticker/date')
    if d.duplicated(['hk_ticker', 'tradedate']).any():
        raise ValueError('Duplicate ticker/date')
    cols = ['adj_close', 'sma_50', 'sma_200', 'macd_hist', 'rsi_14']
    for c in cols:
        d[c] = pd.to_numeric(d[c], errors='coerce').replace([np.inf, -np.inf], np.nan)
    valid = d[cols].notna().all(axis=1) & d.adj_close.gt(0)
    if 'value' in d.columns:
        d['value'] = pd.to_numeric(d['value'], errors='coerce')
        d['liq20'] = d.groupby('hk_ticker', sort=False)['value'].transform(
            lambda s: s.rolling(20, min_periods=10).median())
    else:
        d['liq20'] = np.nan
    score = (np.where(d.adj_close > d.sma_200, 1, -1)
             + np.where(d.adj_close > d.sma_50, 1, -1)
             + np.where(d.macd_hist > 0, 1, -1)
             + np.where(d.rsi_14 < 35, 1, np.where(d.rsi_14 > 70, -1, 0)))
    d['verdict'] = np.select([score >= 3, score >= 1, score >= -1],
                              ['BUY', 'HOLD', 'WAIT'], default='CAUTION')
    grouped = d.groupby('hk_ticker', sort=False)
    d['entry_price'] = grouped.adj_close.shift(-1)
    d['entry_date'] = grouped.tradedate.shift(-1)
    result = dict(rows=len(d), invalid_signal_rows=int((~valid).sum()),
                  min_price=float(min_price),
                  max_gap_extra_days=None if max_gap_extra_days is None else float(max_gap_extra_days),
                  min_median_value=None if min_median_value is None else float(min_median_value),
                  horizons=[])
    for h in sorted(set(horizons)):
        x = d.copy()
        x['exit_price'] = grouped.adj_close.shift(-(h + 1))
        x['exit_date'] = grouped.tradedate.shift(-(h + 1))
        mask = valid & x.entry_price.gt(0) & x.exit_price.gt(0)
        # min_price: drop trades with entry/exit price below threshold (penny tick noise)
        mask &= x.entry_price.ge(min_price) & x.exit_price.ge(min_price)
        if min_median_value is not None:
            # Pre-trade liquidity: trailing median turnover known at the signal date.
            mask &= x.liq20.ge(min_median_value)
        x = x.loc[mask].copy()
        if x.empty:
            result['horizons'].append(dict(horizon_sessions=h, observations=0))
            continue
        x['gross'] = x.exit_price / x.entry_price - 1
        cost = cost_bps / 10000
        x['net'] = (1 + x.gross) * (1 - cost) / (1 + cost) - 1
        x['calendar_days'] = (x.exit_date - x.entry_date).dt.days
        gap = None
        if max_gap_extra_days is not None:
            # Data-hole filter. Uses the future exit date (look-ahead): real trading halts
            # would trap the position, so the report compares kept vs excluded trades.
            allowed = math.ceil(h * 7 / 5) + max_gap_extra_days
            ok = x.calendar_days.le(allowed)
            gap = gap_report(x, ok, allowed)
            x = x.loc[ok].copy()
            if x.empty:
                result['horizons'].append(dict(horizon_sessions=h, observations=0, gap_filter=gap))
                continue
        periods = []
        for label, key in [('year', x.tradedate.dt.year.astype(str)),
                           ('quarter', x.tradedate.dt.to_period('Q').astype(str))]:
            for (period, verdict), g in x.groupby([key, 'verdict']):
                periods.append(dict(period_type=label, period=period, verdict=verdict, **stats(g)))
        tickers = [dict(hk_ticker=str(t), secid=str(g.secid.iloc[-1]), verdict=v, **stats(g))
                   for (t, v), g in x.groupby(['hk_ticker', 'verdict'])]
        extremes = []
        fields = ['secid', 'verdict', 'tradedate', 'entry_date', 'exit_date', 'gross', 'net', 'calendar_days']
        for side, g in [('worst', x.nsmallest(top_n, 'net')), ('best', x.nlargest(top_n, 'net'))]:
            for row in g[fields].to_dict('records'):
                for c in ['tradedate', 'entry_date', 'exit_date']:
                    row[c] = row[c].date().isoformat()
                extremes.append(dict(side=side, **row))
        daily = x.assign(is_buy=x.verdict.eq('BUY')).groupby(['tradedate', 'is_buy']).net.mean().unstack('is_buy')
        excess = (daily[True] - daily[False]).dropna() if True in daily and False in daily else pd.Series(dtype=float)
        stress = []
        for bps in sorted(set([float(cost_bps), 10., 20., 30.])):
            fee = bps / 10000
            for verdict, g in x.groupby('verdict'):
                n = (1 + g.gross) * (1 - fee) / (1 + fee) - 1
                stress.append(dict(cost_bps_per_side=bps, verdict=verdict, observations=len(g),
                                   mean_net_pct=float(n.mean() * 100), median_net_pct=float(n.median() * 100)))
        ranked = sorted(tickers, key=lambda r: r['mean_net_pct'])
        quality = dict(unchanged_price_pct=float(x.exit_price.eq(x.entry_price).mean() * 100),
                       calendar_days_median=float(x.calendar_days.median()),
                       calendar_days_p95=float(x.calendar_days.quantile(.95)),
                       calendar_days_max=int(x.calendar_days.max()),
                       mean_entry_delay_days=float((x.entry_date - x.tradedate).dt.days.mean()))
        block = dict(horizon_sessions=h, observations=len(x),
            overall=stats(x), by_verdict=[dict(verdict=v, **stats(g)) for v, g in x.groupby('verdict')],
            by_period=periods, ticker_extremes=ranked[:top_n] + ranked[-top_n:],
            quality=quality, extremes=extremes, cost_scenarios=stress,
            same_date_buy_minus_other=dict(paired_dates=len(excess),
                mean_daily_excess_pp=float(excess.mean() * 100) if len(excess) else None,
                median_daily_excess_pp=float(excess.median() * 100) if len(excess) else None))
        buy_all = x.loc[x.verdict.eq('BUY')]
        block['robust'] = dict(
            all=robust_stats(x.net), buy=robust_stats(buy_all.net),
            buy_by_year={str(y): robust_stats(g.net) for y, g in buy_all.groupby(buy_all.tradedate.dt.year)})
        if liquidity_scenarios is not None:
            block['liquidity_scenarios'] = liquidity_report(x, liquidity_scenarios)
        if gap is not None:
            block['gap_filter'] = gap
        result['horizons'].append(block)
    return result
