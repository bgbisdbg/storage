-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Тяжёлые проверки по всей истории: запускаются только по субботам или с conf {"heavy": true}.
SELECT 'sat_stock_price_without_hub_all'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_stock_price s WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = s.hk_ticker))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей без хаба за всю историю'::text AS details
UNION ALL
SELECT 'sat_bond_price_without_hub_all'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_price s WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = s.hk_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей без хаба за всю историю'::text AS details
UNION ALL
SELECT 'bridge_stock_vs_sat_all'::text AS check_name, 'rdv.bridge_stock'::text AS object_name,
       abs((SELECT count(*) FROM (SELECT DISTINCT s.hk_ticker, s.tradedate FROM rdv.sat_stock_price s JOIN rdv.hub_ticker h ON h.hk_ticker = s.hk_ticker WHERE 1 = 1) t) - (SELECT count(*) FROM rdv.bridge_stock))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'расхождение числа строк bridge и сателлита'::text AS details
UNION ALL
SELECT 'bridge_bond_vs_sat_all'::text AS check_name, 'rdv.bridge_bond'::text AS object_name,
       abs((SELECT count(*) FROM (SELECT DISTINCT s.hk_bond, s.tradedate FROM rdv.sat_bond_price s JOIN rdv.hub_bond h ON h.hk_bond = s.hk_bond WHERE 1 = 1) t) - (SELECT count(*) FROM rdv.bridge_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'расхождение числа строк bridge и сателлита'::text AS details
UNION ALL
SELECT 'sat_stock_price_high_lt_low_all'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_stock_price WHERE high < low)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с high меньше low за всю историю'::text AS details
UNION ALL
SELECT 'sat_bond_price_high_lt_low_all'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_price WHERE high < low)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'строк с high меньше low за всю историю'::text AS details
UNION ALL
SELECT 'sat_stock_price_same_hashdiff_all'::text AS check_name, 'rdv.sat_stock_price'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_ticker, tradedate ORDER BY load_ts) AS prev FROM rdv.sat_stock_price ) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'повторных версий с тем же hashdiff за всю историю'::text AS details
UNION ALL
SELECT 'sat_bond_price_same_hashdiff_all'::text AS check_name, 'rdv.sat_bond_price'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_bond, tradedate ORDER BY load_ts) AS prev FROM rdv.sat_bond_price ) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'повторных версий с тем же hashdiff за всю историю'::text AS details
