-- Backend (Postgres, conn postgres-db): дробления и консолидации MOEX ISS.
-- Идемпотентный скрипт; запускается первой задачей wf_loading_splits_kafka_dag.
-- shares_before -> shares_after: 1 -> 10 означает дробление 1:10, 5000 -> 1 консолидацию.
CREATE TABLE IF NOT EXISTS rdv.splits (
    src_rk        VARCHAR(16) NOT NULL REFERENCES rdv.src(src_rk),
    secid         VARCHAR(36) NOT NULL,
    tradedate     DATE        NOT NULL,
    shares_before INTEGER     NOT NULL CHECK (shares_before > 0),
    shares_after  INTEGER     NOT NULL CHECK (shares_after > 0),
    created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (secid, tradedate)
);

CREATE INDEX IF NOT EXISTS idx_src_rk_splits ON rdv.splits(src_rk);
