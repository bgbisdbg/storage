-- Manual read-only diagnostic. Does not change idl tables and is not called by DAGs.
-- Finds large price changes between consecutive TRADED rows (close > 0) that have no split_coef.
-- A round-number candidate is only a hint for manual verification against issuer/exchange sources.
BEGIN TRANSACTION READ ONLY;

WITH traded AS (
    SELECT hk_ticker, secid, tradedate, close, split_coef,
           lag(tradedate) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_tradedate,
           lag(close) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_close
    FROM idl.stock_daily
    WHERE traded_flg AND close > 0
), jumps AS (
    SELECT *, close / prev_close - 1 AS raw_change,
           prev_close / close AS price_ratio,
           tradedate - prev_tradedate AS calendar_days
    FROM traded
    WHERE prev_close > 0
      AND split_coef IS NULL
      AND abs(close / prev_close - 1) > 0.40
), candidates AS (
    SELECT k::NUMERIC AS k FROM (VALUES (2),(3),(4),(5),(8),(10),(20),(25),(50),(100),(1000),(5000)) v(k)
    UNION ALL
    SELECT 1 / k::NUMERIC FROM (VALUES (2),(3),(4),(5),(8),(10),(20),(25),(50),(100),(1000),(5000)) v(k)
), scored AS (
    SELECT j.*, c.k AS candidate_split_coef,
           j.close * c.k / j.prev_close - 1 AS residual_change_after_candidate,
           row_number() OVER (PARTITION BY j.hk_ticker, j.tradedate
                              ORDER BY abs(ln(j.close * c.k / j.prev_close))) AS candidate_rank
    FROM jumps j CROSS JOIN candidates c
)
SELECT secid, hk_ticker, prev_tradedate, tradedate, calendar_days,
       prev_close, close, raw_change, price_ratio,
       candidate_split_coef, residual_change_after_candidate,
       CASE WHEN abs(residual_change_after_candidate) <= 0.15 THEN 'inside_current_15pct_tolerance'
            ELSE 'outside_current_15pct_tolerance' END AS current_rule_hint
FROM scored
WHERE candidate_rank = 1
ORDER BY abs(raw_change) DESC, secid, tradedate;
-- Large genuine market moves and data errors can also appear here; review source documents first.

ROLLBACK;
