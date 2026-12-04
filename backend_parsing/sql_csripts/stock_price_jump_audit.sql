-- Manual read-only diagnostic. Does not change idl tables and is not called by DAGs.
-- Finds large price changes between consecutive TRADED rows (close > 0) that have no split_coef.
-- Candidate coefficients are hints only. candidate_in_current_rule_list tells whether idl_stock_daily.sql
-- could ever detect this coefficient; residual_within_15pct tells whether the move after scaling is small.
BEGIN TRANSACTION READ ONLY;

WITH traded AS (
    SELECT hk_ticker, secid, tradedate, close, volume, split_coef,
           lag(tradedate) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_tradedate,
           lag(close) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_close,
           lag(volume) OVER (PARTITION BY hk_ticker ORDER BY tradedate) AS prev_volume
    FROM idl.stock_daily
    WHERE traded_flg AND close > 0
), jumps AS (
    SELECT *, close / prev_close - 1 AS raw_change,
           prev_close / close AS price_ratio,
           tradedate - prev_tradedate AS calendar_days,
           greatest(close, prev_close) <= 0.5 AS low_price_flag
    FROM traded
    WHERE prev_close > 0
      AND split_coef IS NULL
      AND abs(close / prev_close - 1) > 0.40
), candidates AS (
    SELECT k::NUMERIC AS k, (k IN (5,10,20,25,50,100,1000,5000)) AS in_rule
    FROM (VALUES (2),(3),(4),(5),(8),(10),(20),(25),(50),(100),(1000),(5000)) v(k)
    UNION ALL
    SELECT 1 / k::NUMERIC, (k IN (5,10,20,25,50,100,1000,5000))
    FROM (VALUES (2),(3),(4),(5),(8),(10),(20),(25),(50),(100),(1000),(5000)) v(k)
), scored AS (
    SELECT j.*, c.k AS candidate_split_coef, c.in_rule AS candidate_in_current_rule_list,
           j.close * c.k / j.prev_close - 1 AS residual_change_after_candidate,
           row_number() OVER (PARTITION BY j.hk_ticker, j.tradedate
                              ORDER BY abs(ln(j.close * c.k / j.prev_close))) AS candidate_rank
    FROM jumps j CROSS JOIN candidates c
)
SELECT secid, hk_ticker, prev_tradedate, tradedate, calendar_days,
       prev_close, close, raw_change, price_ratio,
       prev_volume, volume,
       low_price_flag,
       candidate_split_coef, candidate_in_current_rule_list,
       residual_change_after_candidate,
       abs(residual_change_after_candidate) <= 0.15 AS residual_within_15pct
FROM scored
WHERE candidate_rank = 1
ORDER BY low_price_flag, abs(raw_change) DESC, secid, tradedate;
-- Market moves, rounding of very low prices and data errors can also appear; review sources first.

ROLLBACK;
