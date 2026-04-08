-- ✅ FIXED create_table_bd_back.sql (БЕЗ CONCURRENTLY)
-- Создание схемы
CREATE SCHEMA IF NOT EXISTS rdv;

-- Хаб источников
CREATE TABLE IF NOT EXISTS rdv.src (
    src_rk VARCHAR(16) PRIMARY KEY,
    source_name VARCHAR(10) NOT NULL DEFAULT 'MOEX',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Справочник тикеров
CREATE TABLE IF NOT EXISTS rdv.tickers (
    tickers_name VARCHAR(20) PRIMARY KEY,
    long_name VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Справочник торговых платформ
CREATE TABLE IF NOT EXISTS rdv.trading_platform (
    platform_id INTEGER,
    platform_name VARCHAR(10) PRIMARY KEY,
    long_name VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Цены акций (OHLCV)
CREATE TABLE IF NOT EXISTS rdv.prices_raw (
    src_rk VARCHAR(16) NOT NULL REFERENCES rdv.src(src_rk),
    BOARDID VARCHAR(10) REFERENCES rdv.trading_platform(platform_name),
    SECID VARCHAR(10) NOT NULL,
    TRADEDATE DATE NOT NULL,
    OPEN NUMERIC(15,2),
    HIGH NUMERIC(15,2),
    LOW NUMERIC(15,2),
    CLOSE NUMERIC(15,2),
    VOLUME BIGINT,
    VALUE NUMERIC(20,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (SECID, TRADEDATE)
);

-- Дивиденды
CREATE TABLE IF NOT EXISTS rdv.dividends (
    src_rk VARCHAR(16) NOT NULL REFERENCES rdv.src(src_rk),
    SECID VARCHAR(10) NOT NULL,
    registryclosedate DATE NOT NULL,
    value NUMERIC(15,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (SECID, registryclosedate)
);

-- Облигации
CREATE TABLE IF NOT EXISTS rdv.bonds (
    src_rk VARCHAR(16) NOT NULL REFERENCES rdv.src(src_rk),
    SECID VARCHAR(10) NOT NULL,
    MATDATE DATE,
    INITIALFACEVALUE NUMERIC(15,2),
    COUPONFREQUENCY INTEGER,
    COUPONDATE DATE,
    COUPONPERCENT NUMERIC(6,4),
    COUPONVALUE NUMERIC(15,2),
    DAYSTOREDEMPTION VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (SECID, MATDATE)
);


CREATE INDEX IF NOT EXISTS idx_src_rk_prices ON rdv.prices_raw(src_rk);
CREATE INDEX IF NOT EXISTS idx_boardid_date ON rdv.prices_raw(BOARDID, TRADEDATE);
CREATE INDEX IF NOT EXISTS idx_secid_date_prices ON rdv.prices_raw(SECID, TRADEDATE);
CREATE INDEX IF NOT EXISTS idx_trade_date ON rdv.prices_raw(TRADEDATE);
CREATE INDEX IF NOT EXISTS idx_src_rk_div ON rdv.dividends(src_rk);
CREATE INDEX IF NOT EXISTS idx_secid_date_div ON rdv.dividends(SECID, registryclosedate);
CREATE INDEX IF NOT EXISTS idx_src_rk_bonds ON rdv.bonds(src_rk);
CREATE INDEX IF NOT EXISTS idx_secid_date_bonds ON rdv.bonds(SECID, MATDATE);