-- Manual diagnostic script. Execute on Greenplum; never called by master DAG.
-- Calendar below is inferred from observed stock history, not an official exchange calendar.
BEGIN TRANSACTION READ ONLY;

-- Event windows: compare raw and adjusted prices, and adjacent adjustment factors.
WITH windows(secid, date_from, date_to) AS (
    VALUES ('URKZ', DATE '2025-06-01', DATE '2025-09-15'),
           ('BELU', DATE '2024-07-01', DATE '2024-09-30'),
           ('GEMA', DATE '2023-12-01', DATE '2024-03-01'),
           ('GTRK', DATE '2023-07-01', DATE '2023-10-01')
), history AS (
    SELECT d.*,
        lag(close) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_close,
        lag(adj_close) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_adj_close,
        lag(adj_factor) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_adj_factor
    FROM idl.stock_daily d
    WHERE secid IN ('URKZ', 'BELU', 'GEMA', 'GTRK')
)
SELECT d.secid, d.hk_ticker, d.tradedate, d.boardid, d.traded_flg,
       d.close, d.adj_close, d.volume, d.value,
       d.dividend_value, d.ex_div_flg, d.split_coef, d.adj_factor,
       d.prev_close, d.prev_adj_close, d.prev_adj_factor,
       d.close / nullif(d.prev_close, 0) - 1 AS raw_return,
       d.adj_close / nullif(d.prev_adj_close, 0) - 1 AS adjusted_return,
       d.adj_factor / nullif(d.prev_adj_factor, 0) AS factor_ratio
FROM history d
JOIN windows w ON w.secid = d.secid AND d.tradedate BETWEEN w.date_from AND w.date_to
ORDER BY d.secid, d.hk_ticker, d.tradedate;

-- Mutually exclusive primary exclusion reasons; indicator warm-up uses the feature row count.
-- Warm-up is only a likely explanation, not proof of the source of NULL indicators.
WITH ordered AS (
    SELECT f.*, row_number() OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS rn
    FROM idl.stock_features f
), classified AS (
    SELECT CASE
        WHEN adj_close IS NULL OR adj_close <= 0 THEN 'missing_or_nonpositive_price'
        WHEN sma_50 IS NULL OR sma_200 IS NULL OR macd_hist IS NULL OR rsi_14 IS NULL
            THEN CASE WHEN rn < 200 THEN 'missing_indicator_during_likely_warmup'
                      ELSE 'missing_indicator_after_200_rows' END
        ELSE 'eligible_by_sql_null_checks'
    END AS reason
    FROM ordered
)
SELECT reason, count(*) AS rows FROM classified GROUP BY reason ORDER BY reason;
-- SQL classification does not replace Python's finite-value checks or ticker exclusions.

-- Missing/zero/negative volume and turnover are different states. No automatic filtering.
SELECT extract(year FROM tradedate)::int AS year, count(*) AS feature_rows,
       sum(CASE WHEN d.hk_ticker IS NULL THEN 1 ELSE 0 END) AS missing_daily_rows,
       sum(CASE WHEN d.volume IS NULL THEN 1 ELSE 0 END) AS null_volume_rows,
       sum(CASE WHEN d.volume = 0 THEN 1 ELSE 0 END) AS zero_volume_rows,
       sum(CASE WHEN d.volume < 0 THEN 1 ELSE 0 END) AS negative_volume_rows,
       sum(CASE WHEN d.value IS NULL THEN 1 ELSE 0 END) AS null_turnover_rows,
       sum(CASE WHEN d.value = 0 THEN 1 ELSE 0 END) AS zero_turnover_rows
FROM idl.stock_features f
LEFT JOIN (SELECT hk_ticker, tradedate AS daily_date, volume, value FROM idl.stock_daily) d
  ON d.hk_ticker = f.hk_ticker AND d.daily_date = f.tradedate
GROUP BY extract(year FROM tradedate)::int ORDER BY year;

-- Check join cardinality before interpreting joined quality counts.
SELECT 'stock_daily' AS source, hk_ticker, tradedate, count(*) AS rows
FROM idl.stock_daily GROUP BY hk_ticker, tradedate HAVING count(*) > 1
UNION ALL
SELECT 'stock_features', hk_ticker, tradedate, count(*)
FROM idl.stock_features GROUP BY hk_ticker, tradedate HAVING count(*) > 1;

-- Largest gaps between available feature observations on inferred market dates.
WITH calendar AS (
    SELECT tradedate, row_number() OVER (ORDER BY tradedate) AS session_no
    FROM (SELECT DISTINCT tradedate FROM idl.stock_daily WHERE traded_flg AND close > 0) days
), gaps AS (
    SELECT f.hk_ticker, f.secid, f.tradedate,
        lag(f.tradedate) OVER (PARTITION BY f.hk_ticker ORDER BY f.tradedate) AS previous_date,
        c.session_no - lag(c.session_no) OVER (PARTITION BY f.hk_ticker ORDER BY f.tradedate) - 1 AS missing_observed_market_sessions
    FROM idl.stock_features f JOIN calendar c ON c.tradedate = f.tradedate
)
SELECT *, tradedate - previous_date AS calendar_days
FROM gaps WHERE missing_observed_market_sessions > 0
ORDER BY missing_observed_market_sessions DESC, secid, tradedate LIMIT 100;

ROLLBACK;
