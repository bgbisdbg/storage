-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
SELECT 'link_ticker_bond_rows'::text AS check_name, 'rdv.link_ticker_bond'::text AS object_name,
       (SELECT count(*) FROM rdv.link_ticker_bond)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'связей эмитент-облигация (0 = пустой линк)'::text AS details
UNION ALL
SELECT 'link_ticker_bond_duplicate_hk'::text AS check_name, 'rdv.link_ticker_bond'::text AS object_name,
       (SELECT count(*) - count(DISTINCT hk_ticker_bond) FROM rdv.link_ticker_bond)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей хеш-ключа линка'::text AS details
UNION ALL
SELECT 'link_ticker_bond_without_hub'::text AS check_name, 'rdv.link_ticker_bond'::text AS object_name,
       (SELECT count(*) FROM rdv.link_ticker_bond l WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = l.hk_ticker) OR NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = l.hk_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'связей без хаба эмитента или облигации'::text AS details
UNION ALL
SELECT 'link_ticker_bond_without_eff'::text AS check_name, 'rdv.link_ticker_bond'::text AS object_name,
       (SELECT count(*) FROM rdv.link_ticker_bond l WHERE NOT EXISTS (SELECT 1 FROM rdv.sat_link_ticker_bond_eff e WHERE e.hk_ticker_bond = l.hk_ticker_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'связей без записи эффективности'::text AS details
UNION ALL
SELECT 'sat_link_eff_without_link'::text AS check_name, 'rdv.sat_link_ticker_bond_eff'::text AS object_name,
       (SELECT count(*) FROM rdv.sat_link_ticker_bond_eff e WHERE NOT EXISTS (SELECT 1 FROM rdv.link_ticker_bond l WHERE l.hk_ticker_bond = e.hk_ticker_bond))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'записей эффективности без связи'::text AS details
UNION ALL
SELECT 'sat_link_eff_active_links'::text AS check_name, 'rdv.sat_link_ticker_bond_eff'::text AS object_name,
       (SELECT count(*) FROM (SELECT is_active, row_number() OVER (PARTITION BY hk_ticker_bond ORDER BY load_ts DESC) AS rn FROM rdv.sat_link_ticker_bond_eff) e WHERE e.rn = 1 AND e.is_active)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'активных связей по последней записи эффективности'::text AS details
