-- =====================================================================
-- rdv.bridge_bond — полная пересборка: последняя версия каждого дня
-- из sat_bond_price + параметры выпуска, действовавшие НА ЭТУ ДАТУ
-- (point-in-time по sat_bond_terms), название облигации и активные
-- тикеры эмитента через link_ticker_bond.
-- =====================================================================

DROP TABLE IF EXISTS tmp_terms;
CREATE TEMP TABLE tmp_terms AS
SELECT t.*,
       coalesce(lead(t.valid_from) OVER (PARTITION BY t.hk_bond ORDER BY t.valid_from),
                date '9999-12-31') AS valid_to
FROM rdv.sat_bond_terms t
DISTRIBUTED BY (hk_bond)  -- gp
;

DROP TABLE IF EXISTS tmp_issuers;
CREATE TEMP TABLE tmp_issuers AS
SELECT l.hk_bond, string_agg(h.ticker_code, ',' ORDER BY h.ticker_code) AS issuer_tickers
FROM rdv.link_ticker_bond l
JOIN rdv.hub_ticker h ON h.hk_ticker = l.hk_ticker
JOIN (
    SELECT DISTINCT ON (hk_ticker_bond) hk_ticker_bond, is_active
    FROM rdv.sat_link_ticker_bond_eff
    ORDER BY hk_ticker_bond, load_ts DESC
) e ON e.hk_ticker_bond = l.hk_ticker_bond AND e.is_active
GROUP BY l.hk_bond
DISTRIBUTED BY (hk_bond)  -- gp
;

TRUNCATE TABLE rdv.bridge_bond;

INSERT INTO rdv.bridge_bond (
    hk_bond, secid, bond_long_name, issuer_tickers, tradedate, boardid,
    shortname, matdate, facevalue, faceunit,
    currencyid, couponpercent, couponvalue, buybackdate,
    offerdate, calloptiondate, putoptiondate, bondtype,
    bondsubtype,
    numtrades, value, volume, open,
    low, high, close, legalcloseprice,
    waprice, accint, yieldclose, yieldatwap,
    yieldtooffer, yieldlastcoupon, duration, marketprice2,
    marketprice3, admittedquote, mp2valtrd, marketprice3tradesvalue,
    admittedvalue, iricpiclose, beiclose, cbrclose,
    calloptionyield, calloptionduration, zspread, zspreadatwaprice,
    tradingsession, lasttradedate, dateyieldfromissuer, trade_session_date,
    record_source, version_id, rdv_load_ts, bridge_load_ts, deleted_flg
)
SELECT
    p.hk_bond, h.bond_code, i.long_name, iss.issuer_tickers, p.tradedate, p.boardid,
    tr.shortname, tr.matdate, tr.facevalue, tr.faceunit,
    tr.currencyid, tr.couponpercent, tr.couponvalue, tr.buybackdate,
    tr.offerdate, tr.calloptiondate, tr.putoptiondate, tr.bondtype,
    tr.bondsubtype,
    p.numtrades, p.value, p.volume, p.open,
    p.low, p.high, p.close, p.legalcloseprice,
    p.waprice, p.accint, p.yieldclose, p.yieldatwap,
    p.yieldtooffer, p.yieldlastcoupon, p.duration, p.marketprice2,
    p.marketprice3, p.admittedquote, p.mp2valtrd, p.marketprice3tradesvalue,
    p.admittedvalue, p.iricpiclose, p.beiclose, p.cbrclose,
    p.calloptionyield, p.calloptionduration, p.zspread, p.zspreadatwaprice,
    p.tradingsession, p.lasttradedate, p.dateyieldfromissuer, p.trade_session_date,
    p.record_source, p.version_id, p.load_ts, now(),
    (p.lasttradedate IS NULL)
FROM (
    SELECT s.*,
           row_number() OVER (PARTITION BY s.hk_bond, s.tradedate ORDER BY s.load_ts DESC) AS rn
    FROM rdv.sat_bond_price s
) p
JOIN rdv.hub_bond h ON h.hk_bond = p.hk_bond
LEFT JOIN tmp_terms tr
       ON tr.hk_bond = p.hk_bond
      AND p.tradedate >= tr.valid_from
      AND p.tradedate <  tr.valid_to
LEFT JOIN (
    SELECT DISTINCT ON (hk_bond) hk_bond, long_name
    FROM rdv.sat_bond_info
    ORDER BY hk_bond, load_ts DESC
) i ON i.hk_bond = p.hk_bond
LEFT JOIN tmp_issuers iss ON iss.hk_bond = p.hk_bond
WHERE p.rn = 1;

ANALYZE rdv.bridge_bond;
DROP TABLE IF EXISTS tmp_terms;
DROP TABLE IF EXISTS tmp_issuers;
