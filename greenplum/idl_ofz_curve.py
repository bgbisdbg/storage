"""
IDL: кривая доходности ОФЗ -> idl.ofz_curve_params, idl.ofz_curve

Источник: idl.bond_daily + idl.bond_ref, только ОФЗ-ПД (bond_class = 'ofz_pd')
с фиксированным купоном, в дни со сделками, с доходностью и дюрацией MOEX.
Кривая — модель Нельсона — Сигеля по точкам (дюрация в годах, доходность %):

    y(t) = b0 + b1 * L1(t) + b2 * L2(t),
    L1(t) = (1 - e^(-t/tau)) / (t/tau),   L2(t) = L1(t) - e^(-t/tau)

Для каждого дня перебирается tau по сетке 0.5..10 лет, b0..b2 находятся МНК,
берётся tau с минимальной ошибкой. Затем выпуски с отклонением больше
max(3 * медианного отклонения, 50 б.п.) отсеиваются, и кривая считается заново.
За пределами диапазона дюраций выпусков этого дня модель не используется:
доходность берётся плоской от крайней точки (extrapolated_flg = true).
Для g-спреда (этап 3) использовать ofz_yield_at(): та же логика.
Полная пересборка (TRUNCATE + COPY в одной транзакции).

Запуск вне Airflow (отладка):  python idl_ofz_curve.py
"""
import io

import numpy as np
import pandas as pd

IDL_CALC_VERSION = 1
METHOD = 'nelson_siegel'
TENORS = [0.5, 1, 2, 3, 5, 7, 10, 15]
TAU_GRID = np.round(np.geomspace(0.5, 10.0, 40), 4)
MIN_BONDS = 6               # меньше выпусков — кривую в этот день не строим
MIN_NUMTRADES = 10          # отсекаем случайные одиночные сделки
MIN_DURATION_YEARS = 0.25   # совсем короткие выпуски сильно шумят
OUTLIER_FLOOR_PP = 0.5      # 50 б.п.

PARAMS_TABLE = 'idl.ofz_curve_params'
CURVE_TABLE = 'idl.ofz_curve'
PARAMS_COLUMNS = ['tradedate', 'beta0', 'beta1', 'beta2', 'tau', 'n_bonds', 'n_dropped',
                  'rmse_bp', 'min_duration', 'max_duration', 'method', 'calc_version', 'idl_load_ts']
CURVE_COLUMNS = ['tradedate', 'tenor_years', 'yield', 'extrapolated_flg', 'n_bonds',
                 'method', 'calc_version', 'idl_load_ts']

SOURCE_QUERY = f"""
    SELECT b.tradedate, b.secid, b.duration_years, b.ytm
    FROM idl.bond_daily b
    JOIN idl.bond_ref r ON r.hk_bond = b.hk_bond
    WHERE r.bond_class = 'ofz_pd'
      AND b.traded_flg
      AND b.numtrades >= {MIN_NUMTRADES}
      AND b.ytm IS NOT NULL AND b.ytm > 0
      AND b.duration_years >= {MIN_DURATION_YEARS}
    ORDER BY b.tradedate
"""


def ns_loadings(t: np.ndarray, tau: float) -> np.ndarray:
    x = t / tau
    ex = np.exp(-x)
    l1 = (1 - ex) / x
    return np.column_stack([np.ones_like(t), l1, l1 - ex])


def ns_yield(t, b0, b1, b2, tau):
    t = np.asarray(t, dtype=float)
    return ns_loadings(t, tau) @ np.array([b0, b1, b2])


def curve_yield(t, p: dict):
    """Доходность кривой дня p на сроках t: модель внутри диапазона дюраций,
    плоско за его пределами."""
    t = np.clip(np.asarray(t, dtype=float), p['min_duration'], p['max_duration'])
    return ns_yield(t, p['beta0'], p['beta1'], p['beta2'], p['tau'])


def _fit_once(t: np.ndarray, y: np.ndarray):
    best = None
    for tau in TAU_GRID:
        x = ns_loadings(t, tau)
        beta, *_ = np.linalg.lstsq(x, y, rcond=None)
        sse = float(np.sum((x @ beta - y) ** 2))
        if best is None or sse < best[0]:
            best = (sse, beta, float(tau))
    return best


def fit_day(t: np.ndarray, y: np.ndarray):
    """Подгонка за один день. Возвращает dict параметров или None."""
    if len(t) < MIN_BONDS:
        return None
    _, beta, tau = _fit_once(t, y)
    resid = np.abs(ns_yield(t, *beta, tau) - y)
    limit = max(3 * float(np.median(resid)), OUTLIER_FLOOR_PP)
    keep = resid <= limit
    n_dropped = int((~keep).sum())
    if n_dropped and keep.sum() >= MIN_BONDS:
        t, y = t[keep], y[keep]
        _, beta, tau = _fit_once(t, y)
    else:
        n_dropped = 0
    rmse_bp = float(np.sqrt(np.mean((ns_yield(t, *beta, tau) - y) ** 2)) * 100)
    return dict(beta0=beta[0], beta1=beta[1], beta2=beta[2], tau=tau,
                n_bonds=len(t), n_dropped=n_dropped, rmse_bp=rmse_bp,
                min_duration=float(t.min()), max_duration=float(t.max()))


def compute_curve(src: pd.DataFrame):
    params, curve = [], []
    load_ts = pd.Timestamp.now().floor('s')
    for d, g in src.groupby('tradedate', sort=True):
        p = fit_day(g['duration_years'].to_numpy(float), g['ytm'].to_numpy(float))
        if p is None:
            continue
        params.append(dict(tradedate=d, **p, method=METHOD,
                           calc_version=IDL_CALC_VERSION, idl_load_ts=load_ts))
        ys = curve_yield(TENORS, p)
        for tenor, yv in zip(TENORS, ys):
            curve.append(dict(tradedate=d, tenor_years=tenor, **{'yield': float(yv)},
                              extrapolated_flg=bool(tenor < p['min_duration'] or tenor > p['max_duration']),
                              n_bonds=p['n_bonds'], method=METHOD,
                              calc_version=IDL_CALC_VERSION, idl_load_ts=load_ts))
    return (pd.DataFrame(params, columns=PARAMS_COLUMNS),
            pd.DataFrame(curve, columns=CURVE_COLUMNS))


def _to_copy_buffer(df: pd.DataFrame) -> io.StringIO:
    out = df.copy()
    num_cols = out.select_dtypes(include=[np.floating]).columns
    out[num_cols] = out[num_cols].replace([np.inf, -np.inf], np.nan).round(8)
    for col in out.select_dtypes(include=['bool']).columns:
        out[col] = out[col].map({True: 't', False: 'f'})
    buf = io.StringIO()
    out.to_csv(buf, sep='\t', header=False, index=False, na_rep='\\N')
    buf.seek(0)
    return buf


def run(conn) -> int:
    src = pd.read_sql_query(SOURCE_QUERY, conn)
    for col in ('duration_years', 'ytm'):
        src[col] = pd.to_numeric(src[col], errors='coerce')
    print(f"Точек ОФЗ-ПД: {len(src)}, дней: {src['tradedate'].nunique()}")

    params, curve = compute_curve(src)
    with conn.cursor() as cur:
        for table, df, cols in ((PARAMS_TABLE, params, PARAMS_COLUMNS), (CURVE_TABLE, curve, CURVE_COLUMNS)):
            cur.execute(f"TRUNCATE TABLE {table}")
            cur.copy_expert(f"COPY {table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT text, NULL '\\N')",
                            _to_copy_buffer(df))
            cur.execute(f"ANALYZE {table}")
    conn.commit()
    print(f"✅ {PARAMS_TABLE}: {len(params)} дней, {CURVE_TABLE}: {len(curve)} строк, "
          f"средняя ошибка {params['rmse_bp'].mean():.1f} б.п.")
    return len(params)


def load_ofz_curve(**context) -> int:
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
