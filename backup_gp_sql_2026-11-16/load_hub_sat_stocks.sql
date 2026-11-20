

CREATE TABLE IF NOT EXISTS stg.moex_stocks_raw (
    src_rk text,
    version_id bigint,
    secid text,
    boardid text,
    tradedate date,
    open numeric(15,2),
    high numeric(15,2),
    low numeric(15,2),
    close numeric(15,2),
    volume bigint,
    value numeric(20,2),
    load_ts timestamp default now()
);


create table IF NOT EXISTS stg.kill_duble_stocks (
	hub_stock_id text,
    version_id bigint,
    secid text,
    boardid text,
    tradedate date,
    open numeric(15,2),
    high numeric(15,2),
    low numeric(15,2),
    close numeric(15,2),
    volume bigint,
    value numeric(20,2),
    load_ts timestamp default now()
);

CREATE TABLE IF NOT EXISTS stg.chek_hub_stocks (
    hub_stock_id    TEXT NOT NULL,
    version_id      BIGINT NOT NULL,
    boardid         text NOT NULL,
    secid           text NOT NULL,
    tradedate       DATE NOT NULL,
    record_source   text DEFAULT 'MOEX',
    load_ts         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (hub_stock_id)
)
DISTRIBUTED BY (hub_stock_id);


CREATE table IF NOT EXISTS stg.chek_sat_stock_prices (
	hub_stock_id text NOT NULL,
	version_id int8 NOT NULL,
	"open" numeric(15, 4) NULL,
	high numeric(15, 4) NULL,
	low numeric(15, 4) NULL,
	"close" numeric(15, 4) NULL,
	volume int8 NULL,
	value numeric(20, 4) NULL,
	load_ts timestamp DEFAULT now() NULL,
	CONSTRAINT sat_stock_prices_pkey PRIMARY KEY (hub_stock_id, version_id)
)
DISTRIBUTED BY (hub_stock_id);


insert into stg.kill_duble_stocks (
	hub_stock_id,
    version_id,
    secid,
    boardid,
    tradedate,
    open,
    high,
    low,
    close,
    volume,
    value
)
select
	src_rk as hub_stock_id,
    version_id,
    secid,
    boardid,
    tradedate,
    open,
    high,
    low,
    close,
    volume,
    value
from (select src_rk,
    version_id,
    secid,
    boardid,
    tradedate,
    open,
    high,
    low,
    close,
    volume,
    value,
    row_number() over (partition by src_rk order by tradedate desc) as row_n
   	from stg.moex_stocks_raw
    ) t1
where t1.row_n = 1;


insert into stg.chek_hub_stocks (
    hub_stock_id,
    version_id,
    boardid,
    secid,
    tradedate
)
select
    s.hub_stock_id,
    s.version_id,
    s.boardid,
    s.secid,
    s.tradedate
from stg.kill_duble_stocks s
where not exists (
    select 1
    from rdv.hub_stock h
    where h.hub_stock_id = s.hub_stock_id
);


insert into rdv.hub_stock (
	hub_stock_id,
    version_id,
    boardid,
    secid,
    tradedate
)
select
	hub_stock_id,
    version_id,
    boardid,
    secid,
    tradedate
from stg.chek_hub_stocks;



insert into stg.chek_sat_stock_prices (
    hub_stock_id,
    version_id,
    "open",
    high,
    low,
    "close",
    volume,
    value
)
select
    kds.hub_stock_id,
    kds.version_id,
    kds."open",
    kds.high,
    kds.low,
    kds."close",
    kds.volume,
    kds.value
from stg.kill_duble_stocks kds
where not exists (
    select 1
    from stg.chek_sat_stock_prices hs
    where hs.hub_stock_id = kds.hub_stock_id
);


insert into rdv.sat_stock_prices (
    hub_stock_id,
    version_id,
    "open",
    high,
    low,
    "close",
    volume,
    value
)
select
    cssp.hub_stock_id,
    cssp.version_id,
    cssp."open",
    cssp.high,
    cssp.low,
    cssp."close",
    cssp.volume,
    cssp.value
from stg.chek_sat_stock_prices cssp;



TRUNCATE TABLE stg.moex_stocks_raw;
drop table stg.kill_duble_stocks;
drop table stg.chek_hub_stocks;
drop table stg.chek_sat_stock_prices;



