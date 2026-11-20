-- =====================================================================
-- Greenplum 6: слои STG -> RDV (Raw Data Vault) -> IDL, служебная схема ETL
--
-- Модель RDV (v3):
--   хабы      : hub_ticker (эмитент/акция, BK = тикер MOEX: SBER, MINFIN, RZD)
--               hub_bond   (облигация,     BK = secid/ISIN: RU000A..., SU26238RMFS4)
--   линк      : link_ticker_bond (эмитент <-> облигация, M:N)
--               + эффективность связи sat_link_ticker_bond_eff
--   сателлиты : sat_ticker_info, sat_ticker_dividend, sat_stock_price   (на hub_ticker)
--               sat_bond_info,   sat_bond_terms,      sat_bond_price    (на hub_bond)
--   bridge    : bridge_stock / bridge_bond / bridge_dividend — плоские витрины
--               «последняя версия на дату», полностью пересобираются
--
-- Ключи:
--   hk_*     = md5(upper(trim(<бизнес-ключ>)))
--   hashdiff = md5 от атрибутов сателлита: новая строка в сателлите
--              появляется ТОЛЬКО если hashdiff изменился.
--   version_id — номер запуска DAG (etl.dag_versions), это атрибут загрузки,
--              а не часть ключа.
--
-- Скрипт идемпотентный (IF NOT EXISTS). Строки с пометкой «-- gp» —
-- синтаксис Greenplum (распределение, хранение, партиции).
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS rdv;
CREATE SCHEMA IF NOT EXISTS idl;
CREATE SCHEMA IF NOT EXISTS etl;


-- =====================================================================
-- ETL
-- =====================================================================

CREATE TABLE IF NOT EXISTS etl.dag_versions (
    dag_id      TEXT      NOT NULL,
    version_id  BIGINT    NOT NULL,
    load_ts     TIMESTAMP NOT NULL DEFAULT now(),
    CONSTRAINT dag_versions_dag_id_version_id_key UNIQUE (dag_id, version_id)
)
DISTRIBUTED BY (dag_id)  -- gp
;

-- стартовые версии: первый запуск каждого DAG получит version_id = 1
INSERT INTO etl.dag_versions (dag_id, version_id)
SELECT s.dag_id, 0
FROM (
    SELECT 'wf_kafka_gp_hub_sat_stocks'::text AS dag_id
    UNION ALL SELECT 'wf_kafka_gp_hub_sat_bonds'
    UNION ALL SELECT 'wf_kafka_gp_hub_sat_dividend'
    UNION ALL SELECT 'wf_kafka_gp_hub_sat_tikers'
) s
WHERE NOT EXISTS (SELECT 1 FROM etl.dag_versions d WHERE d.dag_id = s.dag_id);


-- =====================================================================
-- STG — приёмник из Kafka. Имена колонок = поля сообщений Kafka.
-- Чистится (TRUNCATE) в конце load_hub_sat_*.sql в той же транзакции.
-- Числа без ограничения точности: в stg ничего не округляем.
-- =====================================================================

-- топик ticker_bonds (полный снимок rdv.tickers_bonds + rdv.tickers из Postgres)
CREATE TABLE IF NOT EXISTS stg.moex_ticker_raw (
    version_id        BIGINT,
    tickers_name      TEXT,
    ticker_long_name  TEXT,
    tickers_bonds     TEXT,
    bonds_long_name   TEXT,
    load_ts           TIMESTAMP DEFAULT now()
)
DISTRIBUTED BY (tickers_bonds)  -- gp
;

-- топик moex.stocks
CREATE TABLE IF NOT EXISTS stg.moex_stocks_raw (
    src_rk      TEXT,
    version_id  BIGINT,
    secid       TEXT,
    boardid     TEXT,
    tradedate   DATE,
    open        NUMERIC,
    high        NUMERIC,
    low         NUMERIC,
    close       NUMERIC,
    volume      BIGINT,
    value       NUMERIC,
    load_ts     TIMESTAMP DEFAULT now()
)
DISTRIBUTED BY (secid)  -- gp
;

-- топик moex.bonds
CREATE TABLE IF NOT EXISTS stg.moex_bonds_raw (
    src_rk                  TEXT,
    version_id              BIGINT,
    tradedate               DATE,
    boardid                 TEXT,
    shortname               TEXT,
    secid                   TEXT,
    numtrades               BIGINT,
    value                   NUMERIC,
    low                     NUMERIC,
    high                    NUMERIC,
    close                   NUMERIC,
    legalcloseprice         NUMERIC,
    accint                  NUMERIC,
    waprice                 NUMERIC,
    yieldclose              NUMERIC,
    open                    NUMERIC,
    volume                  NUMERIC,
    marketprice2            NUMERIC,
    marketprice3            NUMERIC,
    admittedquote           NUMERIC,
    mp2valtrd               NUMERIC,
    marketprice3tradesvalue NUMERIC,
    admittedvalue           NUMERIC,
    matdate                 DATE,
    duration                NUMERIC,
    yieldatwap              NUMERIC,
    iricpiclose             NUMERIC,
    beiclose                NUMERIC,
    couponpercent           NUMERIC,
    couponvalue             NUMERIC,
    buybackdate             DATE,
    lasttradedate           DATE,
    facevalue               NUMERIC,
    currencyid              TEXT,
    cbrclose                NUMERIC,
    yieldtooffer            NUMERIC,
    yieldlastcoupon         NUMERIC,
    offerdate               DATE,
    faceunit                TEXT,
    tradingsession          NUMERIC,
    calloptiondate          DATE,
    calloptionyield         NUMERIC,
    calloptionduration      NUMERIC,
    putoptiondate           DATE,
    dateyieldfromissuer     DATE,
    trade_session_date      DATE,
    zspread                 NUMERIC,
    zspreadatwaprice        NUMERIC,
    bondtype                TEXT,
    bondsubtype             TEXT,
    load_ts                 TIMESTAMP DEFAULT now()
)
DISTRIBUTED BY (secid)  -- gp
;

-- топик moex.dividends (структура не менялась: её заполняет старый механизм Sql_gp.insert)
CREATE TABLE IF NOT EXISTS stg.moex_dividend_info (
    src_rk             TEXT NOT NULL,
    version_id         BIGINT,
    secid              VARCHAR(10) NOT NULL,
    registryclosedate  DATE NOT NULL,
    value              NUMERIC(15,2),
    created_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
DISTRIBUTED BY (src_rk)  -- gp
;



-- =====================================================================
-- RDV: ХАБЫ (маленькие справочники — REPLICATED, копия на каждом сегменте,
-- джойны с сателлитами идут без перераспределения)
-- =====================================================================

CREATE TABLE IF NOT EXISTS rdv.hub_ticker (
    hk_ticker      VARCHAR(32) NOT NULL,   -- md5(upper(trim(ticker_code)))
    ticker_code    TEXT        NOT NULL,   -- BK: тикер MOEX (SBER, GAZP, MINFIN, RZD)
    version_id     BIGINT      NOT NULL,
    record_source  VARCHAR(50) NOT NULL,
    load_ts        TIMESTAMP   NOT NULL DEFAULT now(),
    CONSTRAINT pk_hub_ticker PRIMARY KEY (hk_ticker)
)
DISTRIBUTED REPLICATED  -- gp
;

CREATE TABLE IF NOT EXISTS rdv.hub_bond (
    hk_bond        VARCHAR(32) NOT NULL,   -- md5(upper(trim(bond_code)))
    bond_code      TEXT        NOT NULL,   -- BK: secid облигации MOEX (ISIN / SU...)
    version_id     BIGINT      NOT NULL,
    record_source  VARCHAR(50) NOT NULL,
    load_ts        TIMESTAMP   NOT NULL DEFAULT now(),
    CONSTRAINT pk_hub_bond PRIMARY KEY (hk_bond)
)
DISTRIBUTED REPLICATED  -- gp
;


-- =====================================================================
-- RDV: ЛИНК эмитент <-> облигация
-- (правило связи — в Postgres: tickers_bonds.long_name LIKE '%'||tickers.long_name||'%')
-- =====================================================================

CREATE TABLE IF NOT EXISTS rdv.link_ticker_bond (
    hk_ticker_bond VARCHAR(32) NOT NULL,   -- md5(ticker_code || '|' || bond_code)
    hk_ticker      VARCHAR(32) NOT NULL,
    hk_bond        VARCHAR(32) NOT NULL,
    version_id     BIGINT      NOT NULL,
    record_source  VARCHAR(50) NOT NULL,
    load_ts        TIMESTAMP   NOT NULL DEFAULT now(),
    CONSTRAINT pk_link_ticker_bond PRIMARY KEY (hk_ticker_bond)
)
DISTRIBUTED REPLICATED  -- gp
;

-- эффективность связи: топик ticker_bonds — полный снимок, поэтому
-- связь, которой нет в очередном снимке, помечается is_active = false
CREATE TABLE IF NOT EXISTS rdv.sat_link_ticker_bond_eff (
    hk_ticker_bond VARCHAR(32) NOT NULL,
    load_ts        TIMESTAMP   NOT NULL,
    is_active      BOOLEAN     NOT NULL,
    version_id     BIGINT      NOT NULL,
    record_source  VARCHAR(50) NOT NULL,
    CONSTRAINT pk_sat_link_ticker_bond_eff PRIMARY KEY (hk_ticker_bond, load_ts)
)
DISTRIBUTED REPLICATED  -- gp
;


-- =====================================================================
-- RDV: САТЕЛЛИТЫ hub_ticker
-- =====================================================================

-- название эмитента (rdv.tickers.long_name)
CREATE TABLE IF NOT EXISTS rdv.sat_ticker_info (
    hk_ticker      VARCHAR(32) NOT NULL,
    load_ts        TIMESTAMP   NOT NULL,
    hashdiff       VARCHAR(32) NOT NULL,
    long_name      TEXT,
    version_id     BIGINT      NOT NULL,
    record_source  VARCHAR(50) NOT NULL,
    CONSTRAINT pk_sat_ticker_info PRIMARY KEY (hk_ticker, load_ts)
)
DISTRIBUTED BY (hk_ticker)  -- gp
;

-- дневные цены акций (multi-active: ключ = тикер + дата торгов)
CREATE TABLE IF NOT EXISTS rdv.sat_stock_price (
    hk_ticker      VARCHAR(32) NOT NULL,
    tradedate      DATE        NOT NULL,
    load_ts        TIMESTAMP   NOT NULL,
    hashdiff       VARCHAR(32) NOT NULL,
    src_rk         TEXT,
    boardid        TEXT,
    open           NUMERIC,
    high           NUMERIC,
    low            NUMERIC,
    close          NUMERIC,
    volume         BIGINT,
    value          NUMERIC,
    version_id     BIGINT      NOT NULL,
    record_source  VARCHAR(50) NOT NULL,
    CONSTRAINT pk_sat_stock_price PRIMARY KEY (hk_ticker, tradedate, load_ts)
)
DISTRIBUTED BY (hk_ticker)  -- gp
;

-- дивиденды (multi-active: ключ = тикер + дата закрытия реестра)
CREATE TABLE IF NOT EXISTS rdv.sat_ticker_dividend (
    hk_ticker          VARCHAR(32) NOT NULL,
    registryclosedate  DATE        NOT NULL,
    load_ts            TIMESTAMP   NOT NULL,
    hashdiff           VARCHAR(32) NOT NULL,
    src_rk             TEXT,
    value              NUMERIC,
    version_id         BIGINT      NOT NULL,
    record_source      VARCHAR(50) NOT NULL,
    CONSTRAINT pk_sat_ticker_dividend PRIMARY KEY (hk_ticker, registryclosedate, load_ts)
)
DISTRIBUTED BY (hk_ticker)  -- gp
;


-- =====================================================================
-- RDV: САТЕЛЛИТЫ hub_bond
-- =====================================================================

-- полное название облигации (rdv.tickers_bonds.long_name)
CREATE TABLE IF NOT EXISTS rdv.sat_bond_info (
    hk_bond        VARCHAR(32) NOT NULL,
    load_ts        TIMESTAMP   NOT NULL,
    hashdiff       VARCHAR(32) NOT NULL,
    long_name      TEXT,
    version_id     BIGINT      NOT NULL,
    record_source  VARCHAR(50) NOT NULL,
    CONSTRAINT pk_sat_bond_info PRIMARY KEY (hk_bond, load_ts)
)
DISTRIBUTED BY (hk_bond)  -- gp
;

-- параметры выпуска: меняются редко, строка появляется только при изменении.
-- valid_from = первая дата торгов с этими параметрами.
CREATE TABLE IF NOT EXISTS rdv.sat_bond_terms (
    hk_bond         VARCHAR(32) NOT NULL,
    valid_from      DATE        NOT NULL,
    load_ts         TIMESTAMP   NOT NULL,
    hashdiff        VARCHAR(32) NOT NULL,
    shortname       TEXT,
    matdate         DATE,
    facevalue       NUMERIC,
    faceunit        TEXT,
    currencyid      TEXT,
    couponpercent   NUMERIC,
    couponvalue     NUMERIC,
    buybackdate     DATE,
    offerdate       DATE,
    calloptiondate  DATE,
    putoptiondate   DATE,
    bondtype        TEXT,
    bondsubtype     TEXT,
    version_id      BIGINT      NOT NULL,
    record_source   VARCHAR(50) NOT NULL,
    CONSTRAINT pk_sat_bond_terms PRIMARY KEY (hk_bond, valid_from)
)
DISTRIBUTED BY (hk_bond)  -- gp
;

-- дневные торговые данные облигаций (multi-active: облигация + дата торгов)
CREATE TABLE IF NOT EXISTS rdv.sat_bond_price (
    hk_bond                 VARCHAR(32) NOT NULL,
    tradedate               DATE        NOT NULL,
    load_ts                 TIMESTAMP   NOT NULL,
    hashdiff                VARCHAR(32) NOT NULL,
    src_rk                  TEXT,
    boardid                 TEXT,
    numtrades               BIGINT,
    value                   NUMERIC,
    volume                  NUMERIC,
    open                    NUMERIC,
    low                     NUMERIC,
    high                    NUMERIC,
    close                   NUMERIC,
    legalcloseprice         NUMERIC,
    waprice                 NUMERIC,
    accint                  NUMERIC,
    yieldclose              NUMERIC,
    yieldatwap              NUMERIC,
    yieldtooffer            NUMERIC,
    yieldlastcoupon         NUMERIC,
    duration                NUMERIC,
    marketprice2            NUMERIC,
    marketprice3            NUMERIC,
    admittedquote           NUMERIC,
    mp2valtrd               NUMERIC,
    marketprice3tradesvalue NUMERIC,
    admittedvalue           NUMERIC,
    iricpiclose             NUMERIC,
    beiclose                NUMERIC,
    cbrclose                NUMERIC,
    calloptionyield         NUMERIC,
    calloptionduration      NUMERIC,
    zspread                 NUMERIC,
    zspreadatwaprice        NUMERIC,
    tradingsession          NUMERIC,
    lasttradedate           DATE,
    dateyieldfromissuer     DATE,
    trade_session_date      DATE,
    version_id              BIGINT      NOT NULL,
    record_source           VARCHAR(50) NOT NULL,
    CONSTRAINT pk_sat_bond_price PRIMARY KEY (hk_bond, tradedate, load_ts)
)
DISTRIBUTED BY (hk_bond)  -- gp
;


-- =====================================================================
-- RDV: BRIDGE — плоские таблицы для запросов («последняя версия на дату»).
-- Полностью пересобираются в bridge_*.sql, поэтому append-optimized + колонки.
-- =====================================================================

CREATE TABLE IF NOT EXISTS rdv.bridge_stock (
    hk_ticker       VARCHAR(32),
    secid           TEXT,
    long_name       TEXT,
    boardid         TEXT,
    tradedate       DATE,
    open_price      NUMERIC,
    high_price      NUMERIC,
    low_price       NUMERIC,
    close_price     NUMERIC,
    volume          BIGINT,
    value           NUMERIC,
    record_source   VARCHAR(50),
    version_id      BIGINT,
    rdv_load_ts     TIMESTAMP,
    bridge_load_ts  TIMESTAMP,
    deleted_flg     BOOLEAN      -- true = в этот день не было сделок (open is null)
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (hk_ticker)  -- gp
PARTITION BY RANGE (tradedate)  -- gp
(START (date '2020-01-01') INCLUSIVE END (date '2031-01-01') EXCLUSIVE EVERY (INTERVAL '1 year'), DEFAULT PARTITION other)  -- gp
;

CREATE TABLE IF NOT EXISTS rdv.bridge_bond (
    hk_bond                 VARCHAR(32),
    secid                   TEXT,
    bond_long_name          TEXT,
    issuer_tickers          TEXT,       -- активные тикеры эмитента через запятую
    tradedate               DATE,
    boardid                 TEXT,
    shortname               TEXT,
    matdate                 DATE,
    facevalue               NUMERIC,
    faceunit                TEXT,
    currencyid              TEXT,
    couponpercent           NUMERIC,
    couponvalue             NUMERIC,
    buybackdate             DATE,
    offerdate               DATE,
    calloptiondate          DATE,
    putoptiondate           DATE,
    bondtype                TEXT,
    bondsubtype             TEXT,
    numtrades               BIGINT,
    value                   NUMERIC,
    volume                  NUMERIC,
    open                    NUMERIC,
    low                     NUMERIC,
    high                    NUMERIC,
    close                   NUMERIC,
    legalcloseprice         NUMERIC,
    waprice                 NUMERIC,
    accint                  NUMERIC,
    yieldclose              NUMERIC,
    yieldatwap              NUMERIC,
    yieldtooffer            NUMERIC,
    yieldlastcoupon         NUMERIC,
    duration                NUMERIC,
    marketprice2            NUMERIC,
    marketprice3            NUMERIC,
    admittedquote           NUMERIC,
    mp2valtrd               NUMERIC,
    marketprice3tradesvalue NUMERIC,
    admittedvalue           NUMERIC,
    iricpiclose             NUMERIC,
    beiclose                NUMERIC,
    cbrclose                NUMERIC,
    calloptionyield         NUMERIC,
    calloptionduration      NUMERIC,
    zspread                 NUMERIC,
    zspreadatwaprice        NUMERIC,
    tradingsession          NUMERIC,
    lasttradedate           DATE,
    dateyieldfromissuer     DATE,
    trade_session_date      DATE,
    record_source           VARCHAR(50),
    version_id              BIGINT,
    rdv_load_ts             TIMESTAMP,
    bridge_load_ts          TIMESTAMP,
    deleted_flg             BOOLEAN      -- true = нет lasttradedate (не торговалась)
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (hk_bond)  -- gp
PARTITION BY RANGE (tradedate)  -- gp
(START (date '2020-01-01') INCLUSIVE END (date '2031-01-01') EXCLUSIVE EVERY (INTERVAL '1 year'), DEFAULT PARTITION other)  -- gp
;

CREATE TABLE IF NOT EXISTS rdv.bridge_dividend (
    hk_ticker          VARCHAR(32),
    secid              TEXT,
    long_name          TEXT,
    registryclosedate  DATE,
    value              NUMERIC,
    record_source      VARCHAR(50),
    version_id         BIGINT,
    rdv_load_ts        TIMESTAMP,
    bridge_load_ts     TIMESTAMP
)
DISTRIBUTED BY (hk_ticker)  -- gp
;


-- =====================================================================
-- IDL: таблицы слоя создаются отдельным скриптом idl_create.sql
-- (задача create_idl в wf_update_link_bbridge_dag)
-- =====================================================================
