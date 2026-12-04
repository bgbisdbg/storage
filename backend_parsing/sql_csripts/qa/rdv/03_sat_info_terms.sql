-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.
SELECT 'sat_ticker_info_without_hub'::text AS check_name, 'rdv.sat_ticker_info'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_ticker_info s WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = s.hk_ticker))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей без хаба'::text AS details
UNION ALL
SELECT 'sat_bond_info_without_hub'::text AS check_name, 'rdv.sat_bond_info'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_info s WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = s.hk_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей без хаба'::text AS details
UNION ALL
SELECT 'sat_bond_terms_without_hub'::text AS check_name, 'rdv.sat_bond_terms'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_bond_terms s WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = s.hk_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей без хаба'::text AS details
UNION ALL
SELECT 'hub_ticker_without_info'::text AS check_name, 'rdv.sat_ticker_info'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_ticker h WHERE NOT EXISTS (SELECT 1 FROM rdv.sat_ticker_info s WHERE s.hk_ticker = h.hk_ticker))::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'эмитентов без названия в сателлите'::text AS details
UNION ALL
SELECT 'hub_bond_without_info'::text AS check_name, 'rdv.sat_bond_info'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_bond h WHERE NOT EXISTS (SELECT 1 FROM rdv.sat_bond_info s WHERE s.hk_bond = h.hk_bond))::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'облигаций без названия в сателлите'::text AS details
UNION ALL
SELECT 'hub_bond_without_terms'::text AS check_name, 'rdv.sat_bond_terms'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_bond h WHERE NOT EXISTS (SELECT 1 FROM rdv.sat_bond_terms s WHERE s.hk_bond = h.hk_bond))::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'облигаций без параметров выпуска'::text AS details
UNION ALL
SELECT 'sat_ticker_info_same_hashdiff_in_row'::text AS check_name, 'rdv.sat_ticker_info'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_ticker ORDER BY load_ts) AS prev FROM rdv.sat_ticker_info ) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'подряд идущих версий с одинаковым hashdiff'::text AS details
UNION ALL
SELECT 'sat_bond_info_same_hashdiff_in_row'::text AS check_name, 'rdv.sat_bond_info'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_bond ORDER BY load_ts) AS prev FROM rdv.sat_bond_info ) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'подряд идущих версий с одинаковым hashdiff'::text AS details
UNION ALL
SELECT 'sat_bond_terms_same_hashdiff_in_row'::text AS check_name, 'rdv.sat_bond_terms'::text AS object_name,
       (SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_bond ORDER BY valid_from, load_ts) AS prev FROM rdv.sat_bond_terms ) x WHERE x.hashdiff = x.prev)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'подряд идущих версий с одинаковым hashdiff'::text AS details
