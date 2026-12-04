-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'bond_features_duplicates_30d'::text AS check_name, 'idl.bond_features'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.bond_features WHERE tradedate >= current_date - 30 GROUP BY hk_bond, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_bond, tradedate) за 30 дней'::text AS details
UNION ALL
SELECT 'bond_features_lag_days'::text AS check_name, 'idl.bond_features'::text AS object_name,
       ((SELECT max(tradedate) FROM idl.bond_daily) - (SELECT max(tradedate) FROM idl.bond_features))::numeric AS value, 3::numeric AS warn, 7::numeric AS crit,
       true AS higher_is_bad, 'отставание признаков облигаций от цен, дней'::text AS details
UNION ALL
SELECT 'bond_features_ofz_yield_null_share_30d'::text AS check_name, 'idl.bond_features'::text AS object_name,
       (SELECT round(100.0 * sum(CASE WHEN ofz_yield IS NULL THEN 1 ELSE 0 END) / nullif(count(*), 0), 1) FROM idl.bond_features WHERE tradedate >= current_date - 30 AND bond_class = 'corp_fixed')::numeric AS value, 20::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'доля corp_fixed без доходности кривой ОФЗ за 30 дней, проценты'::text AS details
UNION ALL
SELECT 'issuer_daily_duplicates_30d'::text AS check_name, 'idl.issuer_daily'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.issuer_daily WHERE tradedate >= current_date - 30 GROUP BY issuer_hk, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (issuer_hk, tradedate) за 30 дней'::text AS details
UNION ALL
SELECT 'issuer_daily_traded_gt_bonds_30d'::text AS check_name, 'idl.issuer_daily'::text AS object_name,
       (SELECT count(*) FROM idl.issuer_daily WHERE tradedate >= current_date - 30 AND n_bonds_traded > n_bonds)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк, где торговавшихся выпусков больше выпусков в обращении, за 30 дней'::text AS details
UNION ALL
SELECT 'issuer_daily_lag_days'::text AS check_name, 'idl.issuer_daily'::text AS object_name,
       ((SELECT max(tradedate) FROM idl.stock_daily) - (SELECT max(tradedate) FROM idl.issuer_daily))::numeric AS value, 3::numeric AS warn, 7::numeric AS crit,
       true AS higher_is_bad, 'отставание эмитентов от цен акций, дней'::text AS details
