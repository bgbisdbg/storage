-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'bond_ref_duplicates'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT count(*) - count(DISTINCT hk_bond) FROM idl.bond_ref)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей hk_bond'::text AS details
UNION ALL
SELECT 'bond_ref_last_before_first'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT count(*) FROM idl.bond_ref WHERE last_tradedate < first_tradedate)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'выпусков, где последняя дата торгов раньше первой'::text AS details
UNION ALL
SELECT 'bond_ref_matdate_null'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT count(*) FROM idl.bond_ref WHERE matdate IS NULL)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'выпусков без даты погашения'::text AS details
UNION ALL
SELECT 'bond_ref_unknown_class_share'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT round(100.0 * sum(CASE WHEN bond_class = 'unknown' THEN 1 ELSE 0 END) / nullif(count(*), 0), 1) FROM idl.bond_ref)::numeric AS value, 25::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'доля unknown в bond_class, проценты'::text AS details
UNION ALL
SELECT 'bond_ref_issuer_null_share'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT round(100.0 * sum(CASE WHEN issuer_hk IS NULL THEN 1 ELSE 0 END) / nullif(count(*), 0), 1) FROM idl.bond_ref)::numeric AS value, 30::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'доля выпусков без эмитента, проценты'::text AS details
