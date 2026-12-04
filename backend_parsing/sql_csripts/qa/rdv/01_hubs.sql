-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
SELECT 'hub_ticker_rows'::text AS check_name, 'rdv.hub_ticker'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_ticker)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в хабе (0 = пустой хаб)'::text AS details
UNION ALL
SELECT 'hub_ticker_duplicate_hk'::text AS check_name, 'rdv.hub_ticker'::text AS object_name,
       (SELECT count(*) - count(DISTINCT hk_ticker) FROM rdv.hub_ticker)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей хеш-ключа'::text AS details
UNION ALL
SELECT 'hub_ticker_hk_mismatch'::text AS check_name, 'rdv.hub_ticker'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_ticker WHERE hk_ticker <> md5(upper(trim(ticker_code))))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'хеш-ключ не равен md5(upper(trim(бизнес-ключ)))'::text AS details
UNION ALL
SELECT 'hub_ticker_empty_bk'::text AS check_name, 'rdv.hub_ticker'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_ticker WHERE ticker_code IS NULL OR trim(ticker_code) = '')::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'пустых бизнес-ключей'::text AS details
UNION ALL
SELECT 'hub_bond_rows'::text AS check_name, 'rdv.hub_bond'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_bond)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в хабе (0 = пустой хаб)'::text AS details
UNION ALL
SELECT 'hub_bond_duplicate_hk'::text AS check_name, 'rdv.hub_bond'::text AS object_name,
       (SELECT count(*) - count(DISTINCT hk_bond) FROM rdv.hub_bond)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей хеш-ключа'::text AS details
UNION ALL
SELECT 'hub_bond_hk_mismatch'::text AS check_name, 'rdv.hub_bond'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_bond WHERE hk_bond <> md5(upper(trim(bond_code))))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'хеш-ключ не равен md5(upper(trim(бизнес-ключ)))'::text AS details
UNION ALL
SELECT 'hub_bond_empty_bk'::text AS check_name, 'rdv.hub_bond'::text AS object_name,
       (SELECT count(*) FROM rdv.hub_bond WHERE bond_code IS NULL OR trim(bond_code) = '')::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'пустых бизнес-ключей'::text AS details
