-- Greenplum (5435). Результаты проверок блоков 2, 3, 4 (единый формат).
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.check_result (
    check_run_id  text        NOT NULL,   -- один запуск мастера
    block         text        NOT NULL,   -- dq | audit | monitor
    check_name    text        NOT NULL,
    object_name   text,                   -- таблица, тикер, топик
    status        text        NOT NULL,   -- PASS | FAIL | ERROR
    severity      text        NOT NULL,   -- INFO | WARN | CRITICAL
    value         numeric,
    threshold     numeric,
    details       text,
    checked_at    timestamp   NOT NULL DEFAULT now(),
    CONSTRAINT ck_check_status   CHECK (status   IN ('PASS','FAIL','ERROR')),
    CONSTRAINT ck_check_severity CHECK (severity IN ('INFO','WARN','CRITICAL'))
) DISTRIBUTED RANDOMLY;

-- Последний запуск каждого блока (проверки одного запуска укладываются в окно 1 час)
CREATE OR REPLACE VIEW ops.v_last_check_run AS
SELECT r.*
FROM ops.check_result r
JOIN (
    SELECT block, max(checked_at) AS last_at
    FROM ops.check_result
    GROUP BY block
) m ON m.block = r.block
   AND r.checked_at >= m.last_at - interval '1 hour';
