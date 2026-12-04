-- Manual read-only check of dict.corporate_action application. Not called by DAGs.
BEGIN TRANSACTION READ ONLY;

-- 1. Verified actions and the first traded day on which each one is applied.
SELECT o.secid, o.hk_ticker, o.effective_date, o.split_coef, o.verification_status,
       min(d.tradedate) AS applied_tradedate
FROM dict.corporate_action o
LEFT JOIN idl.stock_daily d
       ON d.hk_ticker = o.hk_ticker AND d.traded_flg AND d.tradedate >= o.effective_date
GROUP BY o.secid, o.hk_ticker, o.effective_date, o.split_coef, o.verification_status
ORDER BY o.secid, o.effective_date;

-- 2. Rows where stock_daily shows split_coef and the one-day return it produced.
SELECT o.secid, d.tradedate, d.split_coef, d.close, d.return_1d, d.adj_close
FROM dict.corporate_action o
JOIN idl.stock_daily d ON d.hk_ticker = o.hk_ticker AND d.tradedate >= o.effective_date
WHERE o.verification_status = 'verified_primary' AND d.split_coef IS NOT NULL
ORDER BY o.secid, d.tradedate;

-- 3. Verified actions that were not applied (no traded day on or after effective_date).
SELECT o.*
FROM dict.corporate_action o
WHERE o.verification_status = 'verified_primary'
  AND NOT EXISTS (
      SELECT 1 FROM idl.stock_daily d
      WHERE d.hk_ticker = o.hk_ticker AND d.traded_flg AND d.tradedate >= o.effective_date AND d.split_coef IS NOT NULL);

ROLLBACK;
