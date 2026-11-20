insert into rdv.bridge_dividend (
    hub_dividend_id,
    secid,
    value,
    registryclosedate,
    record_source,
    version_id
)
select
    hd.hub_dividend_id,
    hd.secid,
    sds.value,
    sds.registryclosedate,
    hd.record_source,
    sds.version_id
from rdv.sat_dividend_src sds
join rdv.hub_dividend hd
  on sds.hub_dividend_id = hd.hub_dividend_id
where not exists (
    select 1
    from rdv.bridge_dividend b
    where b.hub_dividend_id = hd.hub_dividend_id
      and b.version_id = sds.version_id
);