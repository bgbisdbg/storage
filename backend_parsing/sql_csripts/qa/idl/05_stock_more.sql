-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'stock_daily_high_lt_low_30d'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND tradedate >= current_date - 30 AND high < low)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'торговых строк с high меньше low за 30 дней'::text AS details
UNION ALL
SELECT 'stock_daily_negative_volume_30d'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND tradedate >= current_date - 30 AND (volume < 0 OR value < 0))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'торговых строк с отрицательным объёмом или оборотом за 30 дней'::text AS details
UNION ALL
SELECT 'stock_daily_without_hub_30d'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily s WHERE s.tradedate >= current_date - 30 AND NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = s.hk_ticker))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк за 30 дней без хаба'::text AS details
UNION ALL
SELECT 'stock_daily_extreme_return_30d'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND tradedate >= current_date - 30 AND abs(return_1d) > 0.5)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'дней с доходностью больше 50% по модулю за 30 дней (возможен неучтённый сплит)'::text AS details
UNION ALL
SELECT 'stock_daily_adj_factor_null_30d'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily WHERE traded_flg AND tradedate >= current_date - 30 AND adj_factor IS NULL)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'торговых строк без adj_factor за 30 дней'::text AS details
UNION ALL
SELECT 'stock_features_duplicates_30d'::text AS check_name, 'idl.stock_features'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.stock_features WHERE tradedate >= current_date - 30 GROUP BY hk_ticker, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_ticker, tradedate) за 30 дней'::text AS details
UNION ALL
SELECT 'stock_features_rsi_out_of_range_30d'::text AS check_name, 'idl.stock_features'::text AS object_name,
       (SELECT count(*) FROM idl.stock_features WHERE tradedate >= current_date - 30 AND (rsi_14 < 0 OR rsi_14 > 100))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с rsi_14 вне диапазона 0-100 за 30 дней'::text AS details
UNION ALL
SELECT 'stock_features_coverage_last_day'::text AS check_name, 'idl.stock_features'::text AS object_name,
       (SELECT round(a.n::numeric / nullif(b.n, 0), 3) FROM (SELECT count(*) AS n FROM idl.stock_features WHERE tradedate = (SELECT max(tradedate) FROM idl.stock_features)) a, (SELECT count(*) AS n FROM idl.stock_daily WHERE traded_flg AND tradedate = (SELECT max(tradedate) FROM idl.stock_features)) b)::numeric AS value, 0.9::numeric AS warn, 0.5::numeric AS crit,
       false AS higher_is_bad, 'строк признаков в последний день / торговых строк stock_daily в тот же день'::text AS details
UNION ALL
SELECT 'instrument_daily_duplicates_30d'::text AS check_name, 'idl.instrument_daily'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.instrument_daily WHERE tradedate >= current_date - 30 GROUP BY instrument_hk, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (instrument_hk, tradedate) за 30 дней'::text AS details
UNION ALL
SELECT 'instrument_daily_bad_type_30d'::text AS check_name, 'idl.instrument_daily'::text AS object_name,
       (SELECT count(*) FROM idl.instrument_daily WHERE tradedate >= current_date - 30 AND instrument_type NOT IN ('stock', 'bond'))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с типом не stock и не bond за 30 дней'::text AS details
