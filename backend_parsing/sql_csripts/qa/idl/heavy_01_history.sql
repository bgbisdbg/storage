-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Тяжёлые проверки по всей истории: запускаются только по субботам или с conf {"heavy": true}.
SELECT 'stock_features_duplicates_all'::text AS check_name, 'idl.stock_features'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.stock_features GROUP BY hk_ticker, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_ticker, tradedate) за всю историю'::text AS details
UNION ALL
SELECT 'bond_features_duplicates_all'::text AS check_name, 'idl.bond_features'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.bond_features GROUP BY hk_bond, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_bond, tradedate) за всю историю'::text AS details
UNION ALL
SELECT 'issuer_daily_duplicates_all'::text AS check_name, 'idl.issuer_daily'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.issuer_daily GROUP BY issuer_hk, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (issuer_hk, tradedate) за всю историю'::text AS details
UNION ALL
SELECT 'instrument_daily_duplicates_all'::text AS check_name, 'idl.instrument_daily'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.instrument_daily GROUP BY instrument_hk, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (instrument_hk, tradedate) за всю историю'::text AS details
UNION ALL
SELECT 'targets_duplicates_all'::text AS check_name, 'idl.targets'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.targets GROUP BY instrument_hk, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (instrument_hk, tradedate) за всю историю'::text AS details
UNION ALL
SELECT 'stock_daily_high_lt_low_all'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND high < low)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'торговых строк с high меньше low за всю историю'::text AS details
UNION ALL
SELECT 'bond_daily_nonpositive_price_all'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily WHERE traded_flg AND clean_price_pct <= 0)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'торговых строк с чистой ценой не больше 0 за всю историю'::text AS details
UNION ALL
SELECT 'ofz_curve_duplicates_all'::text AS check_name, 'idl.ofz_curve'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.ofz_curve GROUP BY tradedate, tenor_years HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (tradedate, tenor_years) за всю историю'::text AS details
