-- =====================================================================
-- idl.targets — полная пересборка. Будущие данные, только для бэктестов / ML.
-- Акции: сделка возможна только на следующий день -> вход по adj_open t+1,
--   выход по adj_close t+k (k = 1, 5, 20 дней со сделками).
--   Просадка / рост за 20 дней — по adj_low / adj_high относительно входа.
-- Облигации: накопленная полная доходность (total_return_1d) за следующие
--   k дней со сделками от close t; просадка / рост — по чистой цене.
-- =====================================================================

TRUNCATE TABLE idl.targets;

INSERT INTO idl.targets (instrument_hk, tradedate, instrument_type, secid,
                         fwd_return_1d, fwd_return_5d, fwd_return_20d,
                         fwd_max_drawdown_20d, fwd_max_runup_20d, fwd_spread_chg_20d_bp,
                         calc_version, idl_load_ts)
WITH st AS (
    SELECT hk_ticker, tradedate, secid,
           lead(adj_open, 1)   OVER w AS entry,
           lead(adj_close, 1)  OVER w AS c1,
           lead(adj_close, 5)  OVER w AS c5,
           lead(adj_close, 20) OVER w AS c20,
           min(adj_low)  OVER f20 AS lo20,
           max(adj_high) OVER f20 AS hi20
    FROM idl.stock_daily
    WHERE traded_flg AND adj_close > 0
    WINDOW w   AS (PARTITION BY hk_ticker ORDER BY tradedate),
           f20 AS (PARTITION BY hk_ticker ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 20 FOLLOWING)
),
bd AS (
    SELECT d.hk_bond, d.tradedate, d.secid, d.clean_price_pct,
           ln(1 + d.total_return_1d) AS lr
    FROM idl.bond_daily d
    WHERE d.traded_flg AND d.clean_price_pct > 0
),
bw AS (
    SELECT bd.*,
           sum(lr) OVER (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING)  AS lr1,
           sum(lr) OVER (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING)  AS lr5,
           sum(lr) OVER (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 20 FOLLOWING) AS lr20,
           count(lr) OVER (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING)  AS n5,
           count(lr) OVER (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 20 FOLLOWING) AS n20,
           min(clean_price_pct) OVER (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 20 FOLLOWING) AS lo20,
           max(clean_price_pct) OVER (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 1 FOLLOWING AND 20 FOLLOWING) AS hi20
    FROM bd
),
bs AS (
    SELECT hk_bond, tradedate,
           lead(g_spread_bp, 20) OVER (PARTITION BY hk_bond ORDER BY tradedate) - g_spread_bp AS sp20
    FROM idl.bond_features
)
SELECT hk_ticker, tradedate, 'stock', secid,
       round(c1 / entry - 1, 10), round(c5 / entry - 1, 10), round(c20 / entry - 1, 10),
       CASE WHEN c20 IS NOT NULL THEN round(lo20 / entry - 1, 10) END,
       CASE WHEN c20 IS NOT NULL THEN round(hi20 / entry - 1, 10) END,
       NULL::NUMERIC, 1, now()
FROM st
WHERE entry > 0
UNION ALL
SELECT bw.hk_bond, bw.tradedate, 'bond', bw.secid,
       round(exp(lr1) - 1, 10),
       CASE WHEN n5 = 5   THEN round(exp(lr5) - 1, 10) END,
       CASE WHEN n20 = 20 THEN round(exp(lr20) - 1, 10) END,
       CASE WHEN n20 = 20 THEN round(lo20 / clean_price_pct - 1, 10) END,
       CASE WHEN n20 = 20 THEN round(hi20 / clean_price_pct - 1, 10) END,
       round(bs.sp20, 2), 1, now()
FROM bw
LEFT JOIN bs ON bs.hk_bond = bw.hk_bond AND bs.tradedate = bw.tradedate;

ANALYZE idl.targets;
