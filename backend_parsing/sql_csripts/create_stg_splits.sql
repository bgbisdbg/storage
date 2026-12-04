-- Greenplum: приёмник топика moex.splits и стартовая версия для wf_kafka_gp_dict_corporate_action.
-- Идемпотентный скрипт; запускается задачей create_stg_splits до get_load_id.
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS stg.moex_splits_raw (
    src_rk         TEXT,
    version_id     BIGINT,
    secid          TEXT,
    tradedate      DATE,
    shares_before  INTEGER,
    shares_after   INTEGER,
    load_ts        TIMESTAMP DEFAULT now()
)
DISTRIBUTED BY (secid)  -- gp
;

INSERT INTO etl.dag_versions (dag_id, version_id)
SELECT 'wf_kafka_gp_dict_corporate_action', 0
WHERE NOT EXISTS (
    SELECT 1 FROM etl.dag_versions WHERE dag_id = 'wf_kafka_gp_dict_corporate_action'
);
