-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'targets_future_leakage'::text AS check_name, 'idl.targets'::text AS object_name,
       (SELECT count(*) FROM idl.targets t WHERE (t.instrument_type = 'stock' AND ((t.tradedate >= (SELECT max(tradedate) FROM idl.stock_daily) AND t.fwd_return_1d IS NOT NULL) OR (t.tradedate > (SELECT max(tradedate) FROM idl.stock_daily) - 5 AND t.fwd_return_5d IS NOT NULL) OR (t.tradedate > (SELECT max(tradedate) FROM idl.stock_daily) - 20 AND t.fwd_return_20d IS NOT NULL))) OR (t.instrument_type = 'bond' AND ((t.tradedate >= (SELECT max(tradedate) FROM idl.bond_daily) AND t.fwd_return_1d IS NOT NULL) OR (t.tradedate > (SELECT max(tradedate) FROM idl.bond_daily) - 5 AND t.fwd_return_5d IS NOT NULL) OR (t.tradedate > (SELECT max(tradedate) FROM idl.bond_daily) - 20 AND t.fwd_return_20d IS NOT NULL))))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк, где будущая доходность известна раньше, чем наступил горизонт (утечка в targets)'::text AS details
UNION ALL
SELECT 'targets_duplicates_90d'::text AS check_name, 'idl.targets'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.targets WHERE tradedate >= current_date - 90 GROUP BY instrument_hk, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (instrument_hk, tradedate) за 90 дней'::text AS details
UNION ALL
SELECT 'targets_lag_days'::text AS check_name, 'idl.targets'::text AS object_name,
       ((SELECT max(tradedate) FROM idl.instrument_daily) - (SELECT max(tradedate) FROM idl.targets))::numeric AS value, 3::numeric AS warn, 7::numeric AS crit,
       true AS higher_is_bad, 'отставание targets от instrument_daily, дней'::text AS details
UNION ALL
SELECT 'signals_bad_direction'::text AS check_name, 'idl.signals'::text AS object_name,
       (SELECT count(*) FROM idl.signals WHERE direction NOT IN (-1, 0, 1))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'сигналов с направлением не из -1, 0, 1'::text AS details
UNION ALL
SELECT 'signals_duplicates_90d'::text AS check_name, 'idl.signals'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.signals WHERE tradedate >= current_date - 90 GROUP BY instrument_hk, tradedate, signal_code HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'дублей по (instrument_hk, tradedate, signal_code) за 90 дней'::text AS details
UNION ALL
SELECT 'signals_without_instrument_30d'::text AS check_name, 'idl.signals'::text AS object_name,
       (SELECT count(*) FROM idl.signals s WHERE s.tradedate >= current_date - 30 AND s.instrument_type IN ('stock', 'bond') AND NOT EXISTS (SELECT 1 FROM idl.instrument_daily i WHERE i.instrument_hk = s.instrument_hk))::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'сигналов акций и облигаций без записи в instrument_daily за 30 дней'::text AS details
UNION ALL
SELECT 'signals_lag_days'::text AS check_name, 'idl.signals'::text AS object_name,
       ((SELECT max(tradedate) FROM idl.stock_daily) - (SELECT max(tradedate) FROM idl.signals))::numeric AS value, 7::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'отставание последнего сигнала от цен, дней'::text AS details
