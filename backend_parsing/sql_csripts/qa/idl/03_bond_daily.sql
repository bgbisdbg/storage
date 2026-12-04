-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
SELECT 'bond_daily_duplicates'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.bond_daily GROUP BY hk_bond, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_bond, tradedate)'::text AS details
