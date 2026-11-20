-- ============================================
-- СХЕМА RDV (Raw Data Vault)
-- ============================================

CREATE SCHEMA IF NOT EXISTS rdv;
CREATE SCHEMA IF NOT EXISTS projection;
CREATE SCHEMA IF NOT EXISTS etl;

-- ============================================
-- ХАБЫ (Hubs)
-- ============================================

CREATE TABLE IF NOT EXISTS rdv.hub_ticker (
    hub_ticker_id   TEXT NOT NULL,
    version_id      BIGINT NOT NULL,
    secid           VARCHAR(10) NOT NULL,
    isin            TEXT NOT NULL,
    record_source   VARCHAR(20) DEFAULT 'MOEX',
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_ticker_id)
)
DISTRIBUTED BY (hub_ticker_id);


CREATE TABLE IF NOT EXISTS rdv.hub_stock (
    hub_stock_id    TEXT NOT NULL,
    version_id      BIGINT NOT NULL,
    boardid         VARCHAR(10) NOT NULL,
    secid           VARCHAR(10) NOT NULL,
    tradedate       DATE NOT NULL,
    record_source   VARCHAR(20) DEFAULT 'MOEX',
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_stock_id)
)
DISTRIBUTED BY (hub_stock_id);




CREATE TABLE IF NOT EXISTS rdv.hub_bond (
    hub_bond_id     TEXT NOT NULL,
    version_id      BIGINT NOT NULL,
    secid           VARCHAR(12) NOT NULL,
    tradedate       DATE NOT NULL,
    record_source   VARCHAR(20) DEFAULT 'MOEX',
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_bond_id)
)
DISTRIBUTED BY (hub_bond_id);




CREATE TABLE IF NOT EXISTS rdv.hub_dividend (
    hub_dividend_id   TEXT NOT NULL,
    version_id        BIGINT NOT NULL,
    secid             VARCHAR(10) NOT NULL,
    registryclosedate DATE NOT NULL,
    record_source     VARCHAR(20) DEFAULT 'MOEX',
    load_ts           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_dividend_id)
)
DISTRIBUTED BY (hub_dividend_id);


-- ============================================
-- ЛИНКИ (Links)
-- ============================================

CREATE TABLE IF NOT EXISTS rdv.link_ticker_stock (
    link_id         BIGINT NOT NULL,
    version_id      BIGINT NOT NULL,
    hub_ticker_id   TEXT NOT NULL,
    hub_stock_id    TEXT NOT NULL,
    secid           VARCHAR(10) NOT NULL,
    record_source   VARCHAR(20) DEFAULT 'MOEX',
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (link_id)
)
DISTRIBUTED BY (link_id);



CREATE TABLE IF NOT EXISTS rdv.link_ticker_bond (
    link_id         BIGINT NOT NULL,
    version_id      BIGINT NOT NULL,
    hub_ticker_id   TEXT NOT NULL,
    hub_bond_id     TEXT NOT NULL,
    secid           VARCHAR(10) NOT NULL,
    record_source   VARCHAR(20) DEFAULT 'MOEX',
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (link_id)
)
DISTRIBUTED BY (link_id);


CREATE TABLE IF NOT EXISTS rdv.link_ticker_dividend (
    link_id           BIGINT NOT NULL,
    version_id        BIGINT NOT NULL,
    hub_ticker_id     TEXT NOT NULL,
    hub_dividend_id   TEXT NOT NULL,
    secid             VARCHAR(10) NOT NULL,
    record_source     VARCHAR(20) DEFAULT 'MOEX',
    load_ts           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (link_id)
)
DISTRIBUTED BY (link_id);



-- ============================================
-- СПУТНИКИ (Satellites)
-- ============================================

CREATE TABLE IF NOT EXISTS rdv.sat_ticker_src (
    hub_ticker_id  TEXT NOT NULL,
    version_id     BIGINT NOT NULL,
    long_name      VARCHAR(255),
    tickers_name   VARCHAR(20),
    isin           TEXT NOT NULL,
    load_ts        TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    prev_load_ts   TIMESTAMP,
    PRIMARY KEY (hub_ticker_id, version_id)
)
DISTRIBUTED BY (hub_ticker_id);



CREATE TABLE IF NOT EXISTS rdv.sat_stock_prices (
    hub_stock_id   TEXT NOT NULL,
    version_id     BIGINT NOT NULL,
    open           NUMERIC(15,4),
    high           NUMERIC(15,4),
    low            NUMERIC(15,4),
    close          NUMERIC(15,4),
    volume         BIGINT,
    value          NUMERIC(20,4),
    numtrades      BIGINT,
    load_ts        TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    prev_load_ts   TIMESTAMP,
    PRIMARY KEY (hub_stock_id, version_id)
)
DISTRIBUTED BY (hub_stock_id);




CREATE TABLE IF NOT EXISTS rdv.sat_bond_prices (
    hub_bond_id      TEXT NOT NULL,
    version_id       BIGINT NOT NULL,
    open             NUMERIC(15,4),
    high             NUMERIC(15,4),
    low              NUMERIC(15,4),
    close            NUMERIC(15,4),
    volume           NUMERIC(20,0),
    value            NUMERIC(20,4),
    accint           NUMERIC(15,4),
    waprice          NUMERIC(15,4),
    yieldclose       NUMERIC(15,4),
    legalcloseprice  NUMERIC(15,4),
    numtrades        BIGINT,
    load_ts          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    prev_load_ts     TIMESTAMP,
    PRIMARY KEY (hub_bond_id, version_id)
)
DISTRIBUTED BY (hub_bond_id);




CREATE TABLE IF NOT EXISTS rdv.sat_dividend_src (
    hub_dividend_id   TEXT NOT NULL,
    version_id        BIGINT NOT NULL,
    value             NUMERIC(15,2),
    registryclosedate DATE NOT NULL,
    load_ts           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    prev_load_ts      TIMESTAMP,
    PRIMARY KEY (hub_dividend_id, version_id)
)
DISTRIBUTED BY (hub_dividend_id);



-- ============================================
-- ПРОЕКЦИОННЫЙ СЛОЙ (Projection)
-- ============================================

CREATE TABLE IF NOT EXISTS projection.stock_daily (
    secid        VARCHAR(10) NOT NULL,
    boardid      VARCHAR(10) NOT NULL,
    tradedate    DATE NOT NULL,
    long_name    VARCHAR(255),
    open         NUMERIC(15,4),
    high         NUMERIC(15,4),
    low          NUMERIC(15,4),
    close        NUMERIC(15,4),
    volume       BIGINT,
    value        NUMERIC(20,4),
    numtrades    BIGINT,
    version_id   BIGINT NOT NULL,
    load_ts      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (secid, boardid, tradedate, version_id)
)
DISTRIBUTED BY (secid, boardid, tradedate);



CREATE TABLE IF NOT EXISTS projection.bond_daily (
    secid            VARCHAR(12) NOT NULL,
    tradedate        DATE NOT NULL,
    long_name        VARCHAR(255),
    open             NUMERIC(15,4),
    high             NUMERIC(15,4),
    low              NUMERIC(15,4),
    close            NUMERIC(15,4),
    volume           NUMERIC(20,0),
    value            NUMERIC(20,4),
    accint           NUMERIC(15,4),
    waprice          NUMERIC(15,4),
    yieldclose       NUMERIC(15,4),
    legalcloseprice  NUMERIC(15,4),
    numtrades        BIGINT,
    version_id       BIGINT NOT NULL,
    load_ts          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (secid, tradedate, version_id)
)
DISTRIBUTED BY (secid, tradedate);


CREATE TABLE IF NOT EXISTS projection.dividend_daily (
    secid               VARCHAR(10) NOT NULL,
    registryclosedate    DATE NOT NULL,
    long_name            VARCHAR(255),
    value                NUMERIC(15,2),
    version_id           BIGINT NOT NULL,
    load_ts              TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (secid, registryclosedate, version_id)
)
DISTRIBUTED BY (secid, registryclosedate);


CREATE TABLE etl.dag_versions (
	dag_id text NOT NULL,
	version_id int8 NOT NULL,
	load_ts timestamp DEFAULT now() NOT NULL,
	CONSTRAINT dag_versions_dag_id_version_id_key UNIQUE (dag_id, version_id)
)
DISTRIBUTED BY (dag_id, version_id);