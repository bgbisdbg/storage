
CREATE TABLE IF NOT EXISTS stg.moex_dividend_info (
    src_rk            TEXT NOT NULL,
    version_id        BIGINT,
    secid             VARCHAR(10) NOT NULL,
    registryclosedate DATE NOT NULL,
    value             NUMERIC(15,2),
    created_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
DISTRIBUTED BY (src_rk, registryclosedate);



CREATE TABLE IF NOT EXISTS stg.kill_duble_dividend (
    hub_dividend_id   TEXT NOT NULL,
    version_id        BIGINT NOT NULL,
    secid             VARCHAR(10) NOT NULL,
    registryclosedate DATE NOT NULL,
    value             NUMERIC(15,2),
    load_ts           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_dividend_id, version_id)
)
DISTRIBUTED BY (hub_dividend_id);


CREATE TABLE IF NOT EXISTS stg.chek_hub_dividend (
    hub_dividend_id   TEXT NOT NULL,
    version_id        BIGINT NOT NULL,
    secid             VARCHAR(10) NOT NULL,
    registryclosedate DATE NOT NULL,
    record_source     VARCHAR(20) DEFAULT 'MOEX',
    load_ts           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_dividend_id)
)
DISTRIBUTED BY (hub_dividend_id);


CREATE TABLE IF NOT EXISTS stg.chek_sat_dividend (
    hub_dividend_id   TEXT NOT NULL,
    version_id        BIGINT NOT NULL,
    value             NUMERIC(15,2),
    registryclosedate DATE NOT NULL,
    load_ts           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    prev_load_ts      TIMESTAMP,
    PRIMARY KEY (hub_dividend_id, version_id)
)
DISTRIBUTED BY (hub_dividend_id);


INSERT INTO stg.kill_duble_dividend (
    hub_dividend_id,
    version_id,
    secid,
    registryclosedate,
    value
)
SELECT
    src_rk AS hub_dividend_id,
    version_id,
    secid,
    registryclosedate,
    value
FROM (
    SELECT
        src_rk,
        version_id,
        secid,
        registryclosedate,
        value,
        ROW_NUMBER() OVER (
            PARTITION BY src_rk
            ORDER BY registryclosedate DESC
        ) AS row_n
    FROM stg.moex_dividend_info
) t1
WHERE t1.row_n = 1;


INSERT INTO stg.chek_hub_dividend (
    hub_dividend_id,
    version_id,
    secid,
    registryclosedate
)
SELECT
    k.hub_dividend_id,
    k.version_id,
    k.secid,
    k.registryclosedate
FROM stg.kill_duble_dividend k
WHERE NOT EXISTS (
    SELECT 1
    FROM rdv.hub_dividend h
    WHERE h.hub_dividend_id = k.hub_dividend_id
);

-- 3. Вставка новых дивидендов в хаб
INSERT INTO rdv.hub_dividend (
    hub_dividend_id,
    version_id,
    secid,
    registryclosedate
)
SELECT
    hub_dividend_id,
    version_id,
    secid,
    registryclosedate
FROM stg.chek_hub_dividend;


INSERT INTO stg.chek_sat_dividend (
    hub_dividend_id,
    version_id,
    value,
    registryclosedate
)
SELECT
    k.hub_dividend_id,
    k.version_id,
    k.value,
    k.registryclosedate
FROM stg.kill_duble_dividend k
WHERE EXISTS (
    SELECT 1
    FROM rdv.hub_dividend h
    WHERE h.hub_dividend_id = k.hub_dividend_id
)
AND NOT EXISTS (
    SELECT 1
    FROM rdv.sat_dividend_src s
    WHERE s.hub_dividend_id = k.hub_dividend_id
);


INSERT INTO rdv.sat_dividend_src (
    hub_dividend_id,
    version_id,
    value,
    registryclosedate
)
SELECT
    c.hub_dividend_id,
    c.version_id,
    c.value,
    c.registryclosedate
FROM stg.chek_sat_dividend c;


TRUNCATE TABLE stg.moex_dividend_info;
DROP TABLE stg.kill_duble_dividend;
DROP TABLE stg.chek_hub_dividend;
DROP TABLE stg.chek_sat_dividend;