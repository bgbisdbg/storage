-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.
SELECT 'sat_stock_price_without_hub_30d'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_stock_price s WHERE s.tradedate >= current_date - 30 AND NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = s.hk_ticker))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей за 30 дней без хаба'::text AS details
UNION ALL
SELECT 'sat_bond_price_without_hub_30d'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_price s WHERE s.tradedate >= current_date - 30 AND NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = s.hk_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей за 30 дней без хаба'::text AS details
UNION ALL
SELECT 'sat_ticker_dividend_without_hub'::text AS check_name, 'rdv.sat_ticker_dividend'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_ticker_dividend s WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = s.hk_ticker))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей без хаба'::text AS details
UNION ALL
SELECT 'sat_stock_price_high_lt_low_30d'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_stock_price WHERE tradedate >= current_date - 30 AND high < low)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с high меньше low за 30 дней'::text AS details
UNION ALL
SELECT 'sat_stock_price_nonpositive_30d'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_stock_price WHERE tradedate >= current_date - 30 AND (open <= 0 OR high <= 0 OR low <= 0 OR close <= 0))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с ценой не больше 0 за 30 дней'::text AS details
UNION ALL
SELECT 'sat_stock_price_negative_volume_30d'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_stock_price WHERE tradedate >= current_date - 30 AND (volume < 0 OR value < 0))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с отрицательным объёмом или оборотом за 30 дней'::text AS details
UNION ALL
SELECT 'sat_stock_price_close_outside_range_30d'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_stock_price WHERE tradedate >= current_date - 30 AND (close > high OR close < low))::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'строк с close вне диапазона low-high за 30 дней'::text AS details
UNION ALL
SELECT 'sat_stock_price_same_hashdiff_30d'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_ticker, tradedate ORDER BY load_ts) AS prev FROM rdv.sat_stock_price WHERE tradedate >= current_date - 30) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'повторных версий с тем же hashdiff за 30 дней'::text AS details
UNION ALL
SELECT 'sat_bond_price_high_lt_low_30d'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_price WHERE tradedate >= current_date - 30 AND high < low)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с high меньше low за 30 дней'::text AS details
UNION ALL
SELECT 'sat_bond_price_nonpositive_30d'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_price WHERE tradedate >= current_date - 30 AND close <= 0)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с close не больше 0 за 30 дней'::text AS details
UNION ALL
SELECT 'sat_bond_price_negative_trades_30d'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_price WHERE tradedate >= current_date - 30 AND (numtrades < 0 OR value < 0 OR volume < 0))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с отрицательным числом сделок, оборотом или объёмом за 30 дней'::text AS details
UNION ALL
SELECT 'sat_bond_price_same_hashdiff_30d'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_bond, tradedate ORDER BY load_ts) AS prev FROM rdv.sat_bond_price WHERE tradedate >= current_date - 30) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'повторных версий с тем же hashdiff за 30 дней'::text AS details
UNION ALL
SELECT 'sat_ticker_dividend_nonpositive'::text AS check_name, 'rdv.sat_ticker_dividend'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_ticker_dividend WHERE value <= 0)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'дивидендов со значением не больше 0'::text AS details
UNION ALL
SELECT 'sat_ticker_dividend_same_hashdiff'::text AS check_name, 'rdv.sat_ticker_dividend'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_ticker, registryclosedate ORDER BY load_ts) AS prev FROM rdv.sat_ticker_dividend ) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'повторных версий с тем же hashdiff'::text AS details
