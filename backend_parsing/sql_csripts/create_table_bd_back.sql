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

--Тикеры для облиг
CREATE TABLE IF NOT EXISTS rdv.tickers_bonds (
    tickers_id     SERIAL PRIMARY KEY,
    tickers_bonds  VARCHAR(12) NOT NULL UNIQUE,
    long_name      VARCHAR(255),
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
-- Цены у MOEX бывают с 3-4 знаками после запятой (например UPRO ~1.1xxx, CBOM ~10.6xx),
-- поэтому OHLC хранятся с точностью 6 знаков (раньше NUMERIC(15,2) округлял до копеек).
CREATE TABLE IF NOT EXISTS rdv.stocks (
    src_rk VARCHAR(16) NOT NULL REFERENCES rdv.src(src_rk),
    BOARDID VARCHAR(10) REFERENCES rdv.trading_platform(platform_name),
    SECID VARCHAR(10) NOT NULL,
    TRADEDATE DATE NOT NULL,
    OPEN NUMERIC(18,6),
    HIGH NUMERIC(18,6),
    LOW NUMERIC(18,6),
    CLOSE NUMERIC(18,6),
    VOLUME BIGINT,
    VALUE NUMERIC(20,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (SECID, TRADEDATE)
);

-- Дивиденды (значение на акцию тоже бывает с более чем 2 знаками)
CREATE TABLE IF NOT EXISTS rdv.dividends (
    src_rk VARCHAR(16) NOT NULL REFERENCES rdv.src(src_rk),
    SECID VARCHAR(10) NOT NULL,
    registryclosedate DATE NOT NULL,
    value NUMERIC(15,6),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (SECID, registryclosedate)
);

CREATE TABLE IF NOT EXISTS rdv.bonds (
    src_rk                VARCHAR(16) NOT NULL,
    tradedate             DATE,
    boardid               VARCHAR(10),
    shortname             TEXT,
    secid                 VARCHAR(12),
    numtrades             BIGINT,
    value                 NUMERIC(20,4),
    low                   NUMERIC(15,4),
    high                  NUMERIC(15,4),
    close                 NUMERIC(15,4),
    legalcloseprice       NUMERIC(15,4),
    accint                NUMERIC(15,4),
    waprice               NUMERIC(15,4),
    yieldclose            NUMERIC(15,4),
    open                  NUMERIC(15,4),
    volume                NUMERIC(20,0),
    marketprice2          NUMERIC(15,4),
    marketprice3          NUMERIC(15,4),
    admittedquote         NUMERIC(15,4),
    mp2valtrd             NUMERIC(20,2),
    marketprice3tradesvalue NUMERIC(20,2),
    admittedvalue         NUMERIC(20,2),
    matdate               DATE,
    duration              NUMERIC(10,0),
    yieldatwap            NUMERIC(15,4),
    iricpiclose           NUMERIC(15,4),
    beiclose              NUMERIC(15,4),
    couponpercent         NUMERIC(10,4),
    couponvalue           NUMERIC(15,4),
    buybackdate           DATE,
    lasttradedate         DATE,
    facevalue             NUMERIC(15,2),
    currencyid            VARCHAR(3),
    cbrclose              NUMERIC(15,4),
    yieldtooffer          NUMERIC(15,4),
    yieldlastcoupon       NUMERIC(15,4),
    offerdate             DATE,
    faceunit              VARCHAR(10),
    tradingsession        NUMERIC(5,0),
    calloptiondate        DATE,
    calloptionyield       NUMERIC(15,4),
    calloptionduration    NUMERIC(10,0),
    putoptiondate         DATE,
    dateyieldfromissuer   DATE,
    trade_session_date    DATE,
    zspread               NUMERIC(10,4),
    zspreadatwaprice      NUMERIC(10,4),
    bondtype              TEXT,
    bondsubtype           TEXT,
    created_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (secid, tradedate),
    CONSTRAINT fk_bonds_src FOREIGN KEY (src_rk) REFERENCES rdv.src(src_rk),
    CONSTRAINT fk_bonds_platform FOREIGN KEY (boardid) REFERENCES rdv.trading_platform(platform_name),
    CONSTRAINT fk_bonds_ticker FOREIGN KEY (secid) REFERENCES rdv.tickers_bonds(tickers_bonds) ON DELETE CASCADE
);


CREATE INDEX IF NOT EXISTS idx_src_rk_prices ON rdv.stocks(src_rk);
CREATE INDEX IF NOT EXISTS idx_boardid_date ON rdv.stocks(BOARDID, TRADEDATE);
CREATE INDEX IF NOT EXISTS idx_secid_date_prices ON rdv.stocks(SECID, TRADEDATE);
CREATE INDEX IF NOT EXISTS idx_trade_date ON rdv.stocks(TRADEDATE);
CREATE INDEX IF NOT EXISTS idx_src_rk_div ON rdv.dividends(src_rk);
CREATE INDEX IF NOT EXISTS idx_secid_date_div ON rdv.dividends(SECID, registryclosedate);
CREATE INDEX IF NOT EXISTS idx_src_rk_bonds ON rdv.bonds(src_rk);
CREATE INDEX IF NOT EXISTS idx_secid_date_bonds ON rdv.bonds(SECID, MATDATE);
