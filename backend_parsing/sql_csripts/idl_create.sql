-- =====================================================================
-- IDL: DDL слоя (этап 1: акции, этап 2: облигации и кривая ОФЗ)
--
-- Скрипт идемпотентный: запускается в начале каждого прогона idl
-- (задача create_idl в wf_update_link_bbridge_dag).
-- Все таблицы idl полностью пересчитываются (TRUNCATE + INSERT/COPY).
-- calc_version — версия формул; при изменении расчёта поднять
--                константу IDL_CALC_VERSION в greenplum/idl_stock_features.py
--                и в SQL-скриптах idl_*.sql.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS idl;

-- старая версия idl (заменена на stock_daily + stock_features)
DROP TABLE IF EXISTS idl.stock_price_features;
DROP TABLE IF EXISTS stg.accrual_bridge_stock;


-- ---------------------------------------------------------------------
-- idl.stock_daily — дневные цены акций + поправка на дивиденды
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS idl.stock_daily (
    hk_ticker       VARCHAR(32) NOT NULL,
    tradedate       DATE        NOT NULL,
    secid           TEXT,
    boardid         TEXT,
    open            NUMERIC,
    high            NUMERIC,
    low             NUMERIC,
    close           NUMERIC,
    volume          BIGINT,
    value           NUMERIC,
    traded_flg      BOOLEAN,     -- false = день без сделок (deleted_flg в bridge)
    dividend_value  NUMERIC,     -- дивиденд, если tradedate — первый день без дивиденда
    ex_div_flg      BOOLEAN,
    split_coef      NUMERIC,     -- сплит в этот день: 10 = 1 акция -> 10, 0.0002 = консолидация 5000 -> 1
    adj_factor      NUMERIC,     -- накопленный коэффициент поправки на будущие дивиденды и сплиты
    adj_open        NUMERIC,
    adj_high        NUMERIC,
    adj_low         NUMERIC,
    adj_close       NUMERIC,
    adj_volume      BIGINT,      -- объём в масштабе последнего сплита
    return_1d       NUMERIC,     -- доходность за день с учётом дивиденда
    log_return_1d   NUMERIC,
    calc_version    INT,
    idl_load_ts     TIMESTAMP
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (hk_ticker)  -- gp
;


-- ---------------------------------------------------------------------
-- idl.instrument_daily — общий список инструментов + ликвидность
-- (этап 1 — только акции, облигации добавятся на этапе 2)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS idl.instrument_daily (
    instrument_hk   VARCHAR(32) NOT NULL,   -- hk_ticker / hk_bond
    tradedate       DATE        NOT NULL,
    instrument_type VARCHAR(10) NOT NULL,   -- stock | bond
    secid           TEXT,
    boardid         TEXT,
    issuer_hk       VARCHAR(32),            -- для акции = сама акция
    close           NUMERIC,                -- акция: руб., облигация: % номинала
    value_rub       NUMERIC,
    numtrades       BIGINT,
    traded_flg      BOOLEAN,
    return_1d       NUMERIC,
    traded_days_20  INT,                    -- дней со сделками из последних 20 торговых
    avg_value_20d   NUMERIC,                -- средний оборот за 20 торговых дней (0 в дни без сделок)
    liquid_flg      BOOLEAN,                -- traded_days_20 >= 18 и avg_value_20d >= порог
    calc_version    INT,
    idl_load_ts     TIMESTAMP
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (instrument_hk)  -- gp
;


-- ---------------------------------------------------------------------
-- idl.stock_features — индикаторы теханализа (считает Python-задача
-- greenplum/idl_stock_features.py по скорректированным ценам stock_daily,
-- только по дням со сделками). NULL, пока не набралась длина окна.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS idl.stock_features (
    hk_ticker          VARCHAR(32) NOT NULL,
    tradedate          DATE        NOT NULL,
    secid              TEXT,
    close              NUMERIC,     -- фактическая цена закрытия
    adj_close          NUMERIC,     -- цена, по которой считаются индикаторы
    -- тренд
    sma_10             NUMERIC,
    sma_20             NUMERIC,
    sma_50             NUMERIC,
    sma_200            NUMERIC,
    ema_10             NUMERIC,
    ema_20             NUMERIC,
    ema_50             NUMERIC,
    ema_200            NUMERIC,
    macd               NUMERIC,     -- EMA12 - EMA26
    macd_signal        NUMERIC,     -- EMA9 от macd
    macd_hist          NUMERIC,
    adx_14             NUMERIC,     -- по Уайлдеру
    plus_di_14         NUMERIC,
    minus_di_14        NUMERIC,
    -- импульс
    rsi_14             NUMERIC,     -- по Уайлдеру
    stoch_k_14         NUMERIC,
    stoch_d_3          NUMERIC,
    roc_10             NUMERIC,     -- %
    roc_20             NUMERIC,     -- %
    -- волатильность
    atr_14             NUMERIC,     -- по Уайлдеру
    atr_14_pct         NUMERIC,     -- % от цены
    bb_mid_20          NUMERIC,
    bb_upper_20        NUMERIC,     -- +2 сигмы
    bb_lower_20        NUMERIC,
    bb_width_20        NUMERIC,     -- (upper - lower) / mid
    bb_pct_b_20        NUMERIC,     -- положение цены внутри полос, 0..1
    hv_20              NUMERIC,     -- годовая историческая волатильность, %
    -- объём
    obv                NUMERIC,
    volume_ratio_20    NUMERIC,     -- volume / средний за 20 дней
    -- уровни
    high_52w           NUMERIC,     -- 252 торговых дня
    low_52w            NUMERIC,
    dist_high_52w_pct  NUMERIC,
    donchian_high_20   NUMERIC,
    donchian_low_20    NUMERIC,
    calc_version       INT,
    idl_load_ts        TIMESTAMP
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (hk_ticker)  -- gp
;


-- =====================================================================
-- ЭТАП 2: облигации и кривая ОФЗ
-- =====================================================================

-- ---------------------------------------------------------------------
-- idl.bond_ref — нормализованный справочник облигаций (последнее известное
-- состояние). bondtype у MOEX заполнен только с 2025 г. и в двух вариантах
-- названий — здесь он сведён в bond_class.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS idl.bond_ref (
    hk_bond          VARCHAR(32) NOT NULL,
    secid            TEXT,
    shortname        TEXT,
    issuer_hk        VARCHAR(32),   -- активная связь из link_ticker_bond; MINFIN для ОФЗ
    issuer_ticker    TEXT,
    bond_class       VARCHAR(20),   -- ofz_pd | ofz_pk | ofz_in | ofz_ad | ofz_cny | corp_fixed | corp_float
                                    -- | corp_amort | currency | linker | convertible | discount | unknown
    coupon_type      VARCHAR(10),   -- fixed | float | indexed | discount | null (неизвестно)
    is_ofz           BOOLEAN,
    bondtype_src     TEXT,          -- последний непустой bondtype MOEX
    faceunit         TEXT,
    facevalue        NUMERIC,       -- текущий номинал
    couponpercent    NUMERIC,       -- текущая ставка купона
    matdate          DATE,
    offer_type       VARCHAR(10),   -- put | call | null
    offerdate        DATE,          -- последняя известная дата оферты
    first_tradedate  DATE,
    last_tradedate   DATE,
    calc_version     INT,
    idl_load_ts      TIMESTAMP
)
DISTRIBUTED REPLICATED  -- gp: маленький справочник, копия на каждом сегменте
;


-- ---------------------------------------------------------------------
-- idl.bond_daily — дневные показатели облигаций
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS idl.bond_daily (
    hk_bond           VARCHAR(32) NOT NULL,
    tradedate         DATE        NOT NULL,
    secid             TEXT,
    boardid           TEXT,
    bond_class        VARCHAR(20),
    traded_flg        BOOLEAN,      -- были сделки (numtrades > 0)
    clean_price_pct   NUMERIC,      -- close; в дни без сделок — legalcloseprice
    waprice_pct       NUMERIC,
    accint            NUMERIC,      -- НКД на 1 бумагу, в валюте номинала
    facevalue         NUMERIC,      -- текущий номинал (индексация ОФЗ-ИН, амортизация)
    faceunit          TEXT,
    dirty_price       NUMERIC,      -- clean/100*facevalue + accint, руб.; NULL у валютных (НКД в разных единицах)
    ytm               NUMERIC,      -- yieldclose MOEX, % (у флоатеров MOEX не считает)
    yield_to_offer    NUMERIC,      -- yieldtooffer MOEX, %
    yield_eff         NUMERIC,      -- к оферте, если она раньше погашения, иначе ytm
    current_yield     NUMERIC,      -- купон % / цена * 100
    couponpercent     NUMERIC,
    duration_days     NUMERIC,      -- duration MOEX
    duration_years    NUMERIC,
    mod_duration      NUMERIC,      -- duration_years / (1 + yield_eff/100)
    matdate           DATE,
    offerdate         DATE,         -- ближайшая будущая оферта (последнее известное значение)
    days_to_maturity  INT,
    days_to_offer     INT,
    eff_term_years    NUMERIC,      -- до ближайшей из оферты и погашения
    zspread_moex_bp   NUMERIC,      -- zspread MOEX в б.п. (MOEX отдаёт в п.п.; есть с 2025 г.)
    numtrades         BIGINT,
    value_rub         NUMERIC,
    coupon_paid       NUMERIC,      -- купон, выплаченный с прошлого дня со сделками
    amort_paid        NUMERIC,      -- погашенная часть номинала с прошлого дня со сделками
    total_return_1d   NUMERIC,      -- (dirty + купон + амортизация) / dirty_накануне - 1; у валютных — в % номинала
    calc_version      INT,
    idl_load_ts       TIMESTAMP
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (hk_bond)  -- gp
;


-- ---------------------------------------------------------------------
-- idl.ofz_curve_params — параметры кривой ОФЗ (Нельсон — Сигель) на каждый день.
-- Доходность на сроке t лет:
--   y(t) = beta0 + beta1 * (1 - e^(-t/tau)) / (t/tau)
--               + beta2 * ((1 - e^(-t/tau)) / (t/tau) - e^(-t/tau))
-- Считает greenplum/idl_ofz_curve.py по ОФЗ-ПД со сделками.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS idl.ofz_curve_params (
    tradedate      DATE NOT NULL,
    beta0          NUMERIC,
    beta1          NUMERIC,
    beta2          NUMERIC,
    tau            NUMERIC,
    n_bonds        INT,           -- выпусков в расчёте после отсева выбросов
    n_dropped      INT,           -- отсеяно как выбросы
    rmse_bp        NUMERIC,       -- средняя ошибка подгонки, б.п.
    min_duration   NUMERIC,       -- диапазон дюраций выпусков, лет
    max_duration   NUMERIC,
    method         VARCHAR(20),   -- nelson_siegel
    calc_version   INT,
    idl_load_ts    TIMESTAMP
)
DISTRIBUTED BY (tradedate)  -- gp
;

-- ---------------------------------------------------------------------
-- idl.ofz_curve — доходность ОФЗ на стандартных сроках
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS idl.ofz_curve (
    tradedate        DATE    NOT NULL,
    tenor_years      NUMERIC NOT NULL,   -- 0.5, 1, 2, 3, 5, 7, 10, 15
    yield            NUMERIC,            -- %
    extrapolated_flg BOOLEAN,            -- срок вне диапазона дюраций выпусков этого дня
    n_bonds          INT,
    method           VARCHAR(20),
    calc_version     INT,
    idl_load_ts      TIMESTAMP
)
DISTRIBUTED BY (tradedate)  -- gp
;


-- =====================================================================
-- ЭТАП 3: признаки облигаций и связка через эмитента
-- =====================================================================

-- idl.bond_features — по дням со сделками
CREATE TABLE IF NOT EXISTS idl.bond_features (
    hk_bond           VARCHAR(32) NOT NULL,
    tradedate         DATE        NOT NULL,
    secid             TEXT,
    bond_class        VARCHAR(20),
    issuer_hk         VARCHAR(32),
    yield_eff         NUMERIC,
    duration_years    NUMERIC,
    ofz_yield         NUMERIC,      -- доходность кривой ОФЗ на дюрации выпуска
    g_spread_bp       NUMERIC,      -- (yield_eff - ofz_yield) * 100; только рублёвые фикс. купоны
    g_spread_chg_5d   NUMERIC,      -- изменение за 5 / 20 дней со сделками, б.п.
    g_spread_chg_20d  NUMERIC,
    g_spread_z_60     NUMERIC,      -- (спред - среднее за 60) / ст.откл. за 60; нужно >= 40 точек
    ytm_chg_1d_bp     NUMERIC,
    ytm_chg_5d_bp     NUMERIC,
    ytm_chg_20d_bp    NUMERIC,
    price_chg_5d      NUMERIC,      -- п.п. чистой цены
    price_chg_20d     NUMERIC,
    hv_price_20       NUMERIC,      -- годовая волатильность полной доходности, %
    traded_days_20    INT,
    avg_value_20d     NUMERIC,
    liquid_flg        BOOLEAN,
    calc_version      INT,
    idl_load_ts       TIMESTAMP
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (hk_bond)  -- gp
;

-- idl.issuer_daily — акция и облигации одного эмитента
CREATE TABLE IF NOT EXISTS idl.issuer_daily (
    issuer_hk          VARCHAR(32) NOT NULL,
    tradedate          DATE        NOT NULL,
    issuer_ticker      TEXT,
    stock_close        NUMERIC,      -- NULL для MINFIN и дней без сделок
    stock_return_1d    NUMERIC,
    stock_return_20d   NUMERIC,
    stock_rsi_14       NUMERIC,
    n_bonds            INT,          -- выпусков в обращении
    n_bonds_traded     INT,
    n_bonds_spread     INT,          -- ликвидных выпусков со спредом
    bonds_value_rub    NUMERIC,
    avg_g_spread_bp    NUMERIC,      -- средневзвешенный по обороту
    median_g_spread_bp NUMERIC,
    g_spread_chg_5d    NUMERIC,
    g_spread_chg_20d   NUMERIC,
    stock_bond_divergence_flg BOOLEAN, -- спред вырос > 50 б.п. за 20 дней, а акция упала не больше 2%
    calc_version       INT,
    idl_load_ts        TIMESTAMP
)
DISTRIBUTED BY (issuer_hk)  -- gp
;


-- =====================================================================
-- ЭТАП 4: сигналы и цели (акции и облигации)
-- =====================================================================

-- idl.signals — события; бот читает их, не пересчитывая индикаторы
CREATE TABLE IF NOT EXISTS idl.signals (
    instrument_hk   VARCHAR(32) NOT NULL,
    tradedate       DATE        NOT NULL,
    signal_code     VARCHAR(30) NOT NULL,
    instrument_type VARCHAR(10),          -- stock | bond | issuer
    secid           TEXT,
    direction       SMALLINT,             -- +1 покупка / -1 продажа / 0 информационный
    strength        NUMERIC,
    details         TEXT,
    calc_version    INT,
    idl_load_ts     TIMESTAMP
)
DISTRIBUTED BY (instrument_hk)  -- gp
;

-- idl.targets — будущие доходности. НИКОГДА не использовать как признаки.
CREATE TABLE IF NOT EXISTS idl.targets (
    instrument_hk         VARCHAR(32) NOT NULL,
    tradedate             DATE        NOT NULL,
    instrument_type       VARCHAR(10),
    secid                 TEXT,
    fwd_return_1d         NUMERIC,    -- акции: вход по open t+1; облигации: полная доходность от close t
    fwd_return_5d         NUMERIC,
    fwd_return_20d        NUMERIC,
    fwd_max_drawdown_20d  NUMERIC,
    fwd_max_runup_20d     NUMERIC,
    fwd_spread_chg_20d_bp NUMERIC,    -- только облигации
    calc_version          INT,
    idl_load_ts           TIMESTAMP
)
WITH (appendonly=true, orientation=column, compresstype=zlib, compresslevel=1)  -- gp
DISTRIBUTED BY (instrument_hk)  -- gp
;
