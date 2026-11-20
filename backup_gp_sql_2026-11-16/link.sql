
insert into rdv.link_ticker_stock (link_id, version_id, hub_ticker_id, hub_stock_id, secid, record_source)
select
	concat(ht.hub_ticker_id, '#', hs.hub_stock_id) as link_id,
	hs.version_id,
	ht.hub_ticker_id,
	hs.hub_stock_id,
	hs.secid,
	hs.record_source
from rdv.hub_stock hs
join rdv.hub_ticker ht on hs.secid = ht.secid
where not exists (select 1 from rdv.link_ticker_stock lts);

----------------------

insert into rdv.link_ticker_dividend (link_id, version_id, hub_ticker_id, hub_dividend_id, secid, record_source)
select
	concat(ht.hub_ticker_id, '#', hs.hub_dividend_id) as link_id,
	hs.version_id,
	ht.hub_ticker_id,
	hs.hub_dividend_id,
	hs.secid,
	hs.record_source
from rdv.hub_dividend  hs
join rdv.hub_ticker ht on hs.secid = ht.secid
where not exists (select 1 from rdv.link_ticker_dividend lts);

---------------------

insert into rdv.link_ticker_bond (link_id, version_id, hub_ticker_id, hub_bond_id, secid, record_source)
select
	concat(ht.hub_ticker_id, '#', hs.hub_bond_id) as link_id,
	hs.version_id,
	ht.hub_ticker_id,
	hs.hub_bond_id,
	hs.secid,
	hs.record_source
from rdv.hub_bond  hs
join rdv.hub_ticker ht on hs.secid = ht.secid
where not exists (select 1 from rdv.link_ticker_bond lts);


