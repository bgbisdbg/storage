-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
SELECT 'stock_features_lag_days'::text AS check_name, 'idl.stock_features'::text AS object_name,
       ((SELECT max(tradedate) FROM idl.stock_daily) - (SELECT max(tradedate) FROM idl.stock_features))::numeric AS value, 3::numeric AS warn, 7::numeric AS crit,
       true AS higher_is_bad, 'отставание признаков от цен, дней'::text AS details
