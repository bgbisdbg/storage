"""
IDL: расчёт индикаторов теханализа по акциям -> idl.stock_features

Источник: idl.stock_daily (только дни со сделками, цены с поправкой на
дивиденды и сплиты: adj_open/adj_high/adj_low/adj_close, adj_volume).
Запись: полная пересборка (TRUNCATE + COPY в одной транзакции).

Формулы совпадают с классическими (TA-Lib / терминалы):
  EMA  — старт со средней SMA(n) первых n значений, затем alpha = 2/(n+1);
  RSI, ATR, ADX — сглаживание Уайлдера (alpha = 1/n), старт со средней первых n;
  Bollinger — SMA20 ± 2 * стандартное отклонение генеральной совокупности (ddof=0).
Пока окно не набрано — NULL.

Запуск вне Airflow (отладка):  python idl_stock_features.py
"""
import io
import math

import numpy as np
import pandas as pd

IDL_CALC_VERSION = 1
TARGET_TABLE = 'idl.stock_features'

OUTPUT_COLUMNS = [
    'hk_ticker', 'tradedate', 'secid', 'close', 'adj_close',
    'sma_10', 'sma_20', 'sma_50', 'sma_200',
    'ema_10', 'ema_20', 'ema_50', 'ema_200',
    'macd', 'macd_signal', 'macd_hist',
    'adx_14', 'plus_di_14', 'minus_di_14',
    'rsi_14', 'stoch_k_14', 'stoch_d_3', 'roc_10', 'roc_20',
    'atr_14', 'atr_14_pct',
    'bb_mid_20', 'bb_upper_20', 'bb_lower_20', 'bb_width_20', 'bb_pct_b_20',
    'hv_20',
    'obv', 'volume_ratio_20',
    'high_52w', 'low_52w', 'dist_high_52w_pct',
    'donchian_high_20', 'donchian_low_20',
    'calc_version', 'idl_load_ts',
]

SOURCE_QUERY = """
    SELECT hk_ticker, tradedate, secid, close,
           adj_open, adj_high, adj_low, adj_close, adj_volume
    FROM idl.stock_daily
    WHERE traded_flg AND adj_close IS NOT NULL
    ORDER BY hk_ticker, tradedate
"""


# ---------------------------------------------------------------------
# Базовые функции (на numpy-массивах одной бумаги)
# ---------------------------------------------------------------------

def _seeded_ewm(values: np.ndarray, n: int, alpha: float) -> np.ndarray:
    """Экспоненциальное сглаживание со стартом от средней первых n
    непустых значений. До старта — NaN. NaN внутри ряда не допускаются
    (первые NaN пропускаются: так считаются MACD-signal и ADX)."""
    out = np.full(len(values), np.nan)
    valid = np.flatnonzero(~np.isnan(values))
    if len(valid) < n:
        return out
    start = valid[0]
    seed_end = start + n - 1
    if np.isnan(values[start:seed_end + 1]).any():
        return out
    prev = values[start:seed_end + 1].mean()
    out[seed_end] = prev
    for i in range(seed_end + 1, len(values)):
        prev = prev + alpha * (values[i] - prev)
        out[i] = prev
    return out


def ema(values: np.ndarray, n: int) -> np.ndarray:
    return _seeded_ewm(values, n, 2.0 / (n + 1))


def wilder(values: np.ndarray, n: int) -> np.ndarray:
    return _seeded_ewm(values, n, 1.0 / n)


def calc_ticker(g: pd.DataFrame) -> pd.DataFrame:
    """Все индикаторы для одной бумаги. g отсортирован по tradedate."""
    c = g['adj_close'].to_numpy(dtype=float)
    h = g['adj_high'].to_numpy(dtype=float)
    l = g['adj_low'].to_numpy(dtype=float)
    v = g['adj_volume'].to_numpy(dtype=float)

    # у части дней MOEX отдаёт пустые high/low — подставляем close
    h = np.where(np.isnan(h), c, h)
    l = np.where(np.isnan(l), c, l)

    close_s = pd.Series(c)
    high_s = pd.Series(h)
    low_s = pd.Series(l)
    vol_s = pd.Series(v)
    res = {}

    # --- тренд: SMA / EMA
    for n in (10, 20, 50, 200):
        res[f'sma_{n}'] = close_s.rolling(n, min_periods=n).mean().to_numpy()
        res[f'ema_{n}'] = ema(c, n)

    # --- MACD (12, 26, 9)
    ema12, ema26 = ema(c, 12), ema(c, 26)
    macd = ema12 - ema26
    macd_signal = ema(macd, 9)
    res['macd'] = macd
    res['macd_signal'] = macd_signal
    res['macd_hist'] = macd - macd_signal

    # --- True Range и ATR14 (Уайлдер). TR считается со второго дня.
    prev_c = np.concatenate([[np.nan], c[:-1]])
    tr = np.nanmax(np.vstack([h - l, np.abs(h - prev_c), np.abs(l - prev_c)]), axis=0)
    tr[0] = np.nan
    atr = wilder(tr, 14)
    res['atr_14'] = atr
    res['atr_14_pct'] = atr / c * 100

    # --- ADX14, +DI, -DI
    up = h - np.concatenate([[np.nan], h[:-1]])
    down = np.concatenate([[np.nan], l[:-1]]) - l
    plus_dm = np.where((up > down) & (up > 0), up, 0.0)
    minus_dm = np.where((down > up) & (down > 0), down, 0.0)
    plus_dm[0] = minus_dm[0] = np.nan
    sm_plus, sm_minus = wilder(plus_dm, 14), wilder(minus_dm, 14)
    with np.errstate(divide='ignore', invalid='ignore'):
        plus_di = 100 * sm_plus / atr
        minus_di = 100 * sm_minus / atr
        di_sum = plus_di + minus_di
        dx = np.where(di_sum > 0, 100 * np.abs(plus_di - minus_di) / di_sum, 0.0)
    dx[np.isnan(plus_di)] = np.nan
    res['plus_di_14'] = plus_di
    res['minus_di_14'] = minus_di
    res['adx_14'] = wilder(dx, 14)

    # --- RSI14 (Уайлдер)
    delta = c - prev_c
    gain = np.where(delta > 0, delta, 0.0)
    loss = np.where(delta < 0, -delta, 0.0)
    gain[0] = loss[0] = np.nan
    avg_gain, avg_loss = wilder(gain, 14), wilder(loss, 14)
    with np.errstate(divide='ignore', invalid='ignore'):
        rsi = np.where(avg_loss == 0,
                       np.where(avg_gain == 0, 50.0, 100.0),
                       100 - 100 / (1 + avg_gain / avg_loss))
    rsi[np.isnan(avg_gain)] = np.nan
    res['rsi_14'] = rsi

    # --- стохастик (14, 3)
    ll14 = low_s.rolling(14, min_periods=14).min()
    hh14 = high_s.rolling(14, min_periods=14).max()
    rng = (hh14 - ll14).replace(0, np.nan)
    stoch_k = 100 * (close_s - ll14) / rng
    res['stoch_k_14'] = stoch_k.to_numpy()
    res['stoch_d_3'] = stoch_k.rolling(3, min_periods=3).mean().to_numpy()

    # --- ROC
    for n in (10, 20):
        res[f'roc_{n}'] = ((close_s / close_s.shift(n) - 1) * 100).to_numpy()

    # --- полосы Боллинджера (20, 2)
    mid = close_s.rolling(20, min_periods=20).mean()
    sd = close_s.rolling(20, min_periods=20).std(ddof=0)
    upper, lower = mid + 2 * sd, mid - 2 * sd
    res['bb_mid_20'] = mid.to_numpy()
    res['bb_upper_20'] = upper.to_numpy()
    res['bb_lower_20'] = lower.to_numpy()
    res['bb_width_20'] = ((upper - lower) / mid).to_numpy()
    res['bb_pct_b_20'] = ((close_s - lower) / (upper - lower).replace(0, np.nan)).to_numpy()

    # --- историческая волатильность 20д, годовая, %
    log_ret = np.log(close_s / close_s.shift(1))
    res['hv_20'] = (log_ret.rolling(20, min_periods=20).std(ddof=1) * math.sqrt(252) * 100).to_numpy()

    # --- объём
    direction = np.sign(np.nan_to_num(delta, nan=0.0))
    res['obv'] = np.cumsum(direction * np.nan_to_num(v, nan=0.0))
    vol_sma20 = vol_s.rolling(20, min_periods=20).mean().replace(0, np.nan)
    res['volume_ratio_20'] = (vol_s / vol_sma20).to_numpy()

    # --- уровни: 52 недели = 252 торговых дня, канал Дончиана 20
    high_52w = high_s.rolling(252, min_periods=252).max()
    res['high_52w'] = high_52w.to_numpy()
    res['low_52w'] = low_s.rolling(252, min_periods=252).min().to_numpy()
    res['dist_high_52w_pct'] = ((close_s / high_52w - 1) * 100).to_numpy()
    res['donchian_high_20'] = high_s.rolling(20, min_periods=20).max().to_numpy()
    res['donchian_low_20'] = low_s.rolling(20, min_periods=20).min().to_numpy()

    out = pd.DataFrame(res, index=g.index)
    out.insert(0, 'adj_close', c)
    out.insert(0, 'close', g['close'].to_numpy(dtype=float))
    out.insert(0, 'secid', g['secid'].to_numpy())
    out.insert(0, 'tradedate', g['tradedate'].to_numpy())
    out.insert(0, 'hk_ticker', g['hk_ticker'].to_numpy())
    return out


def compute_features(src: pd.DataFrame) -> pd.DataFrame:
    """src — строки idl.stock_daily (traded_flg = true)."""
    src = src.sort_values(['hk_ticker', 'tradedate']).reset_index(drop=True)
    parts = [calc_ticker(g) for _, g in src.groupby('hk_ticker', sort=False)]
    df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=OUTPUT_COLUMNS)
    df['calc_version'] = IDL_CALC_VERSION
    df['idl_load_ts'] = pd.Timestamp.now().floor('s')
    return df[OUTPUT_COLUMNS]


# ---------------------------------------------------------------------
# Чтение / запись в Greenplum
# ---------------------------------------------------------------------

def _to_copy_buffer(df: pd.DataFrame) -> io.StringIO:
    out = df.copy()
    num_cols = out.select_dtypes(include=[np.floating]).columns
    out[num_cols] = out[num_cols].replace([np.inf, -np.inf], np.nan).round(8)
    buf = io.StringIO()
    out.to_csv(buf, sep='\t', header=False, index=False, na_rep='\\N')
    buf.seek(0)
    return buf


def run(conn) -> int:
    """Полный пересчёт idl.stock_features на переданном соединении (psycopg2)."""
    src = pd.read_sql_query(SOURCE_QUERY, conn)
    for col in ('close', 'adj_open', 'adj_high', 'adj_low', 'adj_close', 'adj_volume'):
        src[col] = pd.to_numeric(src[col], errors='coerce')
    print(f"Прочитано из idl.stock_daily: {len(src)} строк, бумаг: {src['hk_ticker'].nunique()}")

    df = compute_features(src)
    buf = _to_copy_buffer(df)

    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE TABLE {TARGET_TABLE}")
        cur.copy_expert(
            f"COPY {TARGET_TABLE} ({', '.join(OUTPUT_COLUMNS)}) FROM STDIN WITH (FORMAT text, NULL '\\N')",
            buf,
        )
        cur.execute(f"ANALYZE {TARGET_TABLE}")
    conn.commit()
    print(f"✅ Записано в {TARGET_TABLE}: {len(df)} строк")
    return len(df)


def load_stock_features(**context) -> int:
    """Точка входа для Airflow PythonOperator."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conn = PostgresHook(postgres_conn_id='greenplum').get_conn()
    try:
        return run(conn)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == '__main__':
    import psycopg2

    conn = psycopg2.connect(dbname='airflow', user='airflow', password='airflow',
                            host='localhost', port=5435)
    try:
        run(conn)
    finally:
        conn.close()
