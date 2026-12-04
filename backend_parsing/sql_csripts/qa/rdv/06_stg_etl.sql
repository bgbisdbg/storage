-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- stg: WARN при остатках; возраст версий: ежедневные DAG предупреждение 36 ч, критично 72 ч; недельные 8 и 15 дней.
SELECT 'moex_stocks_raw_left_rows'::text AS check_name, 'stg.moex_stocks_raw'::text AS object_name,
       (SELECT count(*) FROM stg.moex_stocks_raw)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'строк в stg после загрузки (должно быть 0: stg чистится в конце загрузки)'::text AS details
UNION ALL
SELECT 'moex_bonds_raw_left_rows'::text AS check_name, 'stg.moex_bonds_raw'::text AS object_name,
       (SELECT count(*) FROM stg.moex_bonds_raw)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'строк в stg после загрузки (должно быть 0: stg чистится в конце загрузки)'::text AS details
UNION ALL
SELECT 'moex_ticker_raw_left_rows'::text AS check_name, 'stg.moex_ticker_raw'::text AS object_name,
       (SELECT count(*) FROM stg.moex_ticker_raw)::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'строк в stg после загрузки (должно быть 0: stg чистится в конце загрузки)'::text AS details
UNION ALL
SELECT 'etl_dag_versions_age_stocks'::text AS check_name, 'etl.dag_versions'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(load_ts)) / 3600 FROM etl.dag_versions WHERE dag_id = 'wf_kafka_gp_hub_sat_stocks')::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней записи версии wf_kafka_gp_hub_sat_stocks'::text AS details
UNION ALL
SELECT 'etl_dag_versions_age_bonds'::text AS check_name, 'etl.dag_versions'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(load_ts)) / 3600 FROM etl.dag_versions WHERE dag_id = 'wf_kafka_gp_hub_sat_bonds')::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней записи версии wf_kafka_gp_hub_sat_bonds'::text AS details
UNION ALL
SELECT 'etl_dag_versions_age_dividend'::text AS check_name, 'etl.dag_versions'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(load_ts)) / 3600 FROM etl.dag_versions WHERE dag_id = 'wf_kafka_gp_hub_sat_dividend')::numeric AS value, 192::numeric AS warn, 360::numeric AS crit,
       true AS higher_is_bad, 'часов с последней записи версии wf_kafka_gp_hub_sat_dividend'::text AS details
UNION ALL
SELECT 'etl_dag_versions_age_tikers'::text AS check_name, 'etl.dag_versions'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(load_ts)) / 3600 FROM etl.dag_versions WHERE dag_id = 'wf_kafka_gp_hub_sat_tikers')::numeric AS value, 192::numeric AS warn, 360::numeric AS crit,
       true AS higher_is_bad, 'часов с последней записи версии wf_kafka_gp_hub_sat_tikers'::text AS details
