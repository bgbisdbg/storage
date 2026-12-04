-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'bond_daily_nonpositive_price_30d'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily WHERE traded_flg AND tradedate >= current_date - 30 AND clean_price_pct <= 0)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'торговых строк с чистой ценой не больше 0 за 30 дней'::text AS details
UNION ALL
SELECT 'bond_daily_without_ref_30d'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily s WHERE s.tradedate >= current_date - 30 AND NOT EXISTS (SELECT 1 FROM idl.bond_ref r WHERE r.hk_bond = s.hk_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк за 30 дней без записи в bond_ref'::text AS details
UNION ALL
SELECT 'bond_daily_negative_trades_30d'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily WHERE tradedate >= current_date - 30 AND (numtrades < 0 OR value_rub < 0))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с отрицательным числом сделок или оборотом за 30 дней'::text AS details
UNION ALL
SELECT 'bond_daily_ytm_outlier_30d'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily WHERE traded_flg AND tradedate >= current_date - 30 AND ytm IS NOT NULL AND (ytm < -5 OR ytm > 100))::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'торговых строк с доходностью вне диапазона от -5 до 100 процентов за 30 дней'::text AS details
UNION ALL
SELECT 'bond_daily_negative_maturity_30d'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily WHERE traded_flg AND tradedate >= current_date - 30 AND days_to_maturity < 0)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'торговых строк после даты погашения за 30 дней'::text AS details
UNION ALL
SELECT 'bond_daily_dirty_price_null_rub_30d'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily WHERE traded_flg AND tradedate >= current_date - 30 AND faceunit = 'SUR' AND dirty_price IS NULL)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'рублёвых торговых строк без dirty_price за 30 дней'::text AS details
UNION ALL
SELECT 'bond_daily_unknown_class_share_last_day'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT round(100.0 * sum(CASE WHEN bond_class = 'unknown' THEN 1 ELSE 0 END) / nullif(count(*), 0), 1) FROM idl.bond_daily WHERE tradedate = (SELECT max(tradedate) FROM idl.bond_daily))::numeric AS value, 25::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'доля unknown в bond_class за последний день, проценты'::text AS details
UNION ALL
SELECT 'bond_daily_rows_ratio_last_vs_prev'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT round(a.n::numeric / nullif(b.n, 0), 3) FROM (SELECT count(*) AS n FROM idl.bond_daily WHERE traded_flg AND tradedate = (SELECT max(tradedate) FROM idl.bond_daily)) a, (SELECT count(*) AS n FROM idl.bond_daily WHERE traded_flg AND tradedate = (SELECT max(tradedate) FROM idl.bond_daily WHERE tradedate < (SELECT max(tradedate) FROM idl.bond_daily))) b)::numeric AS value, 0.7::numeric AS warn, 0.4::numeric AS crit,
       false AS higher_is_bad, 'торговых строк облигаций в последний день / в предыдущий'::text AS details
