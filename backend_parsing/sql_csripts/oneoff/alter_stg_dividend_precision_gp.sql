-- ОДНОРАЗОВО. Greenplum (порт 5435), база airflow.
-- stg.moex_dividend_info.value был NUMERIC(15,2) и округлял дивиденды до копеек.
-- Для нового развёртывания замени строку в create_rdv_gp.sql:
--     value              NUMERIC(15,2),   ->   value              NUMERIC(15,6),
-- (в таблице stg.moex_dividend_info).
--
-- Запуск: psql -h localhost -p 5435 -U airflow -d airflow -v ON_ERROR_STOP=1 -f alter_stg_dividend_precision_gp.sql

ALTER TABLE stg.moex_dividend_info
    ALTER COLUMN value TYPE NUMERIC(15,6);
