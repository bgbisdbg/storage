insert into rdv.bridge_stock (
    hub_stock_id,
    boardid,
    secid,
    tradedate,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    value,
    record_source,
    version_id,
    rdv_load_ts
)
select
	hs.hub_stock_id,
	hs.boardid,
	hs.secid,
	hs.tradedate,
	ssp.open as open_price,
	ssp.high as high_price,
	ssp.low as low_price,
	ssp.close as close_price,
	ssp.volume,
	ssp.value,
	hs.record_source,
	ssp.version_id,
	ssp.load_ts as rdv_load_ts
from rdv.sat_stock_prices ssp
join rdv.hub_stock hs on ssp.hub_stock_id  = hs.hub_stock_id
where not exists (
    select 1
    from rdv.bridge_stock b
    where b.hub_stock_id = hs.hub_stock_id
      and b.boardid = hs.boardid
      and b.secid = hs.secid
      and b.tradedate = hs.tradedate
      and b.version_id = ssp.version_id
);

UPDATE rdv.bridge_stock
SET deleted_flg = True
WHERE open_price is null;





