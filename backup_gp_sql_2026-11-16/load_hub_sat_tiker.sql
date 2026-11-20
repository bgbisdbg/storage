
CREATE TABLE IF NOT EXISTS stg.moex_ticker_raw (
    version_id      BIGINT,
    tickers_name    TEXT,
    ticker_long_name TEXT,
    tickers_bonds   TEXT,
    bonds_long_name TEXT,
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
DISTRIBUTED BY (bonds_long_name);

CREATE TABLE IF NOT EXISTS stg.kill_duble_ticker (
    hub_ticker_id   TEXT NOT NULL,
    version_id      BIGINT NOT NULL,
    secid           TEXT,
    isin            TEXT,
    long_name       TEXT,
    tickers_name    TEXT,
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_ticker_id, version_id)
)
DISTRIBUTED BY (hub_ticker_id);

CREATE TABLE IF NOT EXISTS stg.chek_hub_ticker (
    hub_ticker_id   TEXT NOT NULL,
    version_id      BIGINT NOT NULL,
    secid           TEXT,
    isin            TEXT,
    record_source   TEXT DEFAULT 'MOEX',
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_ticker_id, isin)
)
DISTRIBUTED BY (hub_ticker_id);

CREATE TABLE IF NOT EXISTS stg.chek_ticker_src (
    hub_ticker_id  TEXT NOT NULL,
    version_id     BIGINT NOT NULL,
    long_name      TEXT,
    tickers_name   TEXT,
    isin           TEXT,
    load_ts        TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    prev_load_ts   TIMESTAMP,
    PRIMARY KEY (hub_ticker_id, version_id)
)
DISTRIBUTED BY (hub_ticker_id);


INSERT INTO stg.kill_duble_ticker (
    hub_ticker_id,
    version_id,
    secid,
    isin,
    long_name,
    tickers_name
)
SELECT
    tickers_bonds AS hub_ticker_id,
    version_id,
    COALESCE(tickers_name, tickers_bonds) AS secid,  -- ← если нет tickers_name, берём tickers_bonds
    tickers_bonds AS isin,
    bonds_long_name AS long_name,
    ticker_long_name AS tickers_name
FROM (
    SELECT
        version_id,
        tickers_name,
        ticker_long_name,
        tickers_bonds,
        bonds_long_name,
        load_ts,
        ROW_NUMBER() OVER (
            PARTITION BY tickers_bonds
            ORDER BY load_ts DESC
        ) AS row_n
    FROM stg.moex_ticker_raw
    WHERE tickers_bonds IS NOT NULL
) t1
WHERE t1.row_n = 1;


INSERT INTO stg.chek_hub_ticker (
    hub_ticker_id,
    version_id,
    secid,
    isin
)
SELECT
    k.hub_ticker_id,
    k.version_id,
    k.secid,
    k.isin
FROM stg.kill_duble_ticker k
WHERE NOT EXISTS (
    SELECT 1
    FROM rdv.hub_ticker h
    WHERE h.hub_ticker_id = k.hub_ticker_id
);


INSERT INTO rdv.hub_ticker (
    hub_ticker_id,
    version_id,
    secid,
    isin
)
SELECT
    hub_ticker_id,
    version_id,
    secid,
    isin
FROM stg.chek_hub_ticker;


INSERT INTO stg.chek_ticker_src (
    hub_ticker_id,
    version_id,
    long_name,
    tickers_name,
    isin
)
SELECT
    k.hub_ticker_id,
    k.version_id,
    k.long_name,
    k.tickers_name,
    k.isin
FROM stg.kill_duble_ticker k
WHERE EXISTS (
    SELECT 1
    FROM rdv.hub_ticker h
    WHERE h.hub_ticker_id = k.hub_ticker_id
)
AND NOT EXISTS (
    SELECT 1
    FROM rdv.sat_ticker_src s
    WHERE s.hub_ticker_id = k.hub_ticker_id
);


INSERT INTO rdv.sat_ticker_src (
    hub_ticker_id,
    version_id,
    long_name,
    tickers_name,
    isin
)
SELECT
    c.hub_ticker_id,
    c.version_id,
    c.long_name,
    c.tickers_name,
    c.isin
FROM stg.chek_ticker_src c;


TRUNCATE TABLE stg.moex_ticker_raw;
DROP TABLE stg.kill_duble_ticker;
DROP TABLE stg.chek_hub_ticker;
DROP TABLE stg.chek_ticker_src;