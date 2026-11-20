-- =====================================================================
-- Миграция Greenplum на модель RDV v3 (одноразовая, 2026-11-16).
-- УДАЛЯЕТ все данные слоёв stg / rdv / idl / projection и версии DAG.
-- Данные заново загружаются из Kafka (moex.stocks, moex.bonds,
-- moex.dividends, ticker_bonds) DAG'ами wf_kafka_gp_hub_sat_*.
-- После этого скрипта выполнить create_rdv_gp.sql.
-- =====================================================================

DROP SCHEMA IF EXISTS rdv CASCADE;
DROP SCHEMA IF EXISTS stg CASCADE;
DROP SCHEMA IF EXISTS idl CASCADE;
DROP SCHEMA IF EXISTS projection CASCADE;   -- пустой, не использовался

-- счётчик версий начинается заново (стартовые строки с 0 вставит create_rdv_gp.sql)
DROP TABLE IF EXISTS etl.dag_versions;
