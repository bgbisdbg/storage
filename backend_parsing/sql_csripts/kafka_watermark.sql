-- Postgres (5434). Отметка «что уже отправлено в Kafka» для send_new_rows().
-- last_created_at = max(rdv.<table>.created_at) последней успешной отправки.
CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS etl.kafka_watermark (
    topic            text PRIMARY KEY,
    source_table     text        NOT NULL,
    last_created_at  timestamp,
    rows_sent        bigint      NOT NULL DEFAULT 0,
    updated_at       timestamp   NOT NULL DEFAULT now()
);

-- дельта выбирается по created_at — индекс, чтобы не сканировать всю таблицу каждый день
CREATE INDEX IF NOT EXISTS idx_bonds_created_at  ON rdv.bonds (created_at);
CREATE INDEX IF NOT EXISTS idx_stocks_created_at ON rdv.stocks (created_at);

-- Переотправить всё заново:      DELETE FROM etl.kafka_watermark WHERE topic = 'moex.bonds';
-- Переотправить с момента:       UPDATE etl.kafka_watermark SET last_created_at = '2026-11-16 00:00' WHERE topic = 'moex.bonds';
