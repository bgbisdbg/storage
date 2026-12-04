-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
SELECT 'stock_daily_duplicates'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.stock_daily GROUP BY hk_ticker, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_ticker, tradedate)'::text AS details
UNION ALL
SELECT 'stock_daily_null_close_traded'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND (close IS NULL OR adj_close IS NULL))::numeric AS value, 0::numeric AS warn, 10::numeric AS crit,
       true AS higher_is_bad, 'торговых дней без close или adj_close'::text AS details
UNION ALL
SELECT 'stock_daily_nonpositive_price'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND close <= 0)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'торговых дней с ценой <= 0'::text AS details
UNION ALL
SELECT 'stock_daily_rows_ratio_last_vs_prev'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT round(a.n::numeric / nullif(b.n, 0), 3) FROM
          (SELECT count(*) AS n FROM idl.stock_daily WHERE traded_flg AND tradedate = (SELECT max(tradedate) FROM idl.stock_daily)) a,
          (SELECT count(*) AS n FROM idl.stock_daily WHERE traded_flg AND tradedate =
              (SELECT max(tradedate) FROM idl.stock_daily WHERE tradedate < (SELECT max(tradedate) FROM idl.stock_daily))) b)::numeric AS value, 0.9::numeric AS warn, 0.5::numeric AS crit,
       false AS higher_is_bad, 'торговых строк в последний день / в предыдущий'::text AS details
