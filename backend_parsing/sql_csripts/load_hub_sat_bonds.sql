-- =====================================================================
-- stg.moex_bonds_raw (топик moex.bonds) -> hub_bond, sat_bond_price, sat_bond_terms
--
-- Ключ строки облигации = secid + дата торгов (как src_rk в Postgres).
--   sat_bond_price — дневные торговые данные; новая версия дня только при
--                    изменении hashdiff (повтор из Kafka ничего не дублирует).
--   sat_bond_terms — параметры выпуска; строка только при их изменении,
--                    valid_from = первая дата торгов с новыми параметрами.
-- Файл выполняется одной транзакцией (SQLExecuteQueryOperator).
-- =====================================================================

DROP TABLE IF EXISTS tmp_bonds;
CREATE TEMP TABLE tmp_bonds AS
SELECT
    md5(bond_code) AS hk_bond,
    bond_code,
    tradedate,
    src_rk,
    boardid,
    numtrades, value, volume, open,
    low, high, close, legalcloseprice,
    waprice, accint, yieldclose, yieldatwap,
    yieldtooffer, yieldlastcoupon, duration, marketprice2,
    marketprice3, admittedquote, mp2valtrd, marketprice3tradesvalue,
    admittedvalue, iricpiclose, beiclose, cbrclose,
    calloptionyield, calloptionduration, zspread, zspreadatwaprice,
    tradingsession, lasttradedate, dateyieldfromissuer, trade_session_date,
    shortname, matdate, facevalue, faceunit,
    currencyid, couponpercent, couponvalue, buybackdate,
    offerdate, calloptiondate, putoptiondate, bondtype,
    bondsubtype,
    version_id,
    md5(
           coalesce(boardid::text, '') || '|' || coalesce(numtrades::text, '') || '|' || coalesce(value::text, '')  || '|' ||
           coalesce(volume::text, '') || '|' || coalesce(open::text, '') || '|' || coalesce(low::text, '')  || '|' ||
           coalesce(high::text, '') || '|' || coalesce(close::text, '') || '|' || coalesce(legalcloseprice::text, '')  || '|' ||
           coalesce(waprice::text, '') || '|' || coalesce(accint::text, '') || '|' || coalesce(yieldclose::text, '')  || '|' ||
           coalesce(yieldatwap::text, '') || '|' || coalesce(yieldtooffer::text, '') || '|' || coalesce(yieldlastcoupon::text, '')  || '|' ||
           coalesce(duration::text, '') || '|' || coalesce(marketprice2::text, '') || '|' || coalesce(marketprice3::text, '')  || '|' ||
           coalesce(admittedquote::text, '') || '|' || coalesce(mp2valtrd::text, '') || '|' || coalesce(marketprice3tradesvalue::text, '')  || '|' ||
           coalesce(admittedvalue::text, '') || '|' || coalesce(iricpiclose::text, '') || '|' || coalesce(beiclose::text, '')  || '|' ||
           coalesce(cbrclose::text, '') || '|' || coalesce(calloptionyield::text, '') || '|' || coalesce(calloptionduration::text, '')  || '|' ||
           coalesce(zspread::text, '') || '|' || coalesce(zspreadatwaprice::text, '') || '|' || coalesce(tradingsession::text, '')  || '|' ||
           coalesce(lasttradedate::text, '') || '|' || coalesce(dateyieldfromissuer::text, '') || '|' || coalesce(trade_session_date::text, '')
    ) AS price_hashdiff,
    md5(
           coalesce(shortname::text, '') || '|' || coalesce(matdate::text, '') || '|' || coalesce(facevalue::text, '')  || '|' ||
           coalesce(faceunit::text, '') || '|' || coalesce(currencyid::text, '') || '|' || coalesce(couponpercent::text, '')  || '|' ||
           coalesce(couponvalue::text, '') || '|' || coalesce(buybackdate::text, '') || '|' || coalesce(offerdate::text, '')  || '|' ||
           coalesce(calloptiondate::text, '') || '|' || coalesce(putoptiondate::text, '') || '|' || coalesce(bondtype::text, '')  || '|' ||
           coalesce(bondsubtype::text, '')
    ) AS terms_hashdiff
FROM (
    SELECT b.*,
           upper(trim(b.secid)) AS bond_code,
           row_number() OVER (PARTITION BY upper(trim(b.secid)), b.tradedate
                              ORDER BY b.version_id DESC, b.load_ts DESC) AS rn
    FROM stg.moex_bonds_raw b
    WHERE NULLIF(trim(b.secid), '') IS NOT NULL
      AND b.tradedate IS NOT NULL
) t
WHERE t.rn = 1
DISTRIBUTED BY (hk_bond)  -- gp
;


-- ---------------------------------------------------------------- хаб
INSERT INTO rdv.hub_bond (hk_bond, bond_code, version_id, record_source, load_ts)
SELECT t.hk_bond, t.bond_code, max(t.version_id), 'kafka:moex.bonds', now()
FROM tmp_bonds t
WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = t.hk_bond)
GROUP BY t.hk_bond, t.bond_code;


-- ---------------------------------------------------------------- торговые данные
INSERT INTO rdv.sat_bond_price (
    hk_bond, tradedate, load_ts, hashdiff, src_rk, boardid,
    numtrades, value, volume, open,
    low, high, close, legalcloseprice,
    waprice, accint, yieldclose, yieldatwap,
    yieldtooffer, yieldlastcoupon, duration, marketprice2,
    marketprice3, admittedquote, mp2valtrd, marketprice3tradesvalue,
    admittedvalue, iricpiclose, beiclose, cbrclose,
    calloptionyield, calloptionduration, zspread, zspreadatwaprice,
    tradingsession, lasttradedate, dateyieldfromissuer, trade_session_date,
    version_id, record_source
)
SELECT
    t.hk_bond, t.tradedate, now(), t.price_hashdiff, t.src_rk, t.boardid,
    t.numtrades, t.value, t.volume, t.open,
    t.low, t.high, t.close, t.legalcloseprice,
    t.waprice, t.accint, t.yieldclose, t.yieldatwap,
    t.yieldtooffer, t.yieldlastcoupon, t.duration, t.marketprice2,
    t.marketprice3, t.admittedquote, t.mp2valtrd, t.marketprice3tradesvalue,
    t.admittedvalue, t.iricpiclose, t.beiclose, t.cbrclose,
    t.calloptionyield, t.calloptionduration, t.zspread, t.zspreadatwaprice,
    t.tradingsession, t.lasttradedate, t.dateyieldfromissuer, t.trade_session_date,
    t.version_id, 'kafka:moex.bonds'
FROM tmp_bonds t
LEFT JOIN (
    SELECT DISTINCT ON (s.hk_bond, s.tradedate) s.hk_bond, s.tradedate, s.hashdiff
    FROM rdv.sat_bond_price s
    JOIN tmp_bonds k ON k.hk_bond = s.hk_bond AND k.tradedate = s.tradedate
    ORDER BY s.hk_bond, s.tradedate, s.load_ts DESC
) cur ON cur.hk_bond = t.hk_bond AND cur.tradedate = t.tradedate
WHERE cur.hashdiff IS DISTINCT FROM t.price_hashdiff;


-- ---------------------------------------------------------------- параметры выпуска
-- последние известные параметры по облигациям пачки
DROP TABLE IF EXISTS tmp_terms_cur;
CREATE TEMP TABLE tmp_terms_cur AS
SELECT DISTINCT ON (s.hk_bond) s.hk_bond, s.valid_from, s.hashdiff
FROM rdv.sat_bond_terms s
WHERE s.hk_bond IN (SELECT hk_bond FROM tmp_bonds)
ORDER BY s.hk_bond, s.valid_from DESC
DISTRIBUTED BY (hk_bond)  -- gp
;

-- дни пачки позже последнего valid_from; строка пишется, если параметры
-- отличаются от предыдущего дня (для первого дня — от текущей версии в RDV).
-- Опоздавшие дни (раньше последнего valid_from) параметры не меняют.
DROP TABLE IF EXISTS tmp_terms_new;
CREATE TEMP TABLE tmp_terms_new AS
SELECT x.*
FROM (
    SELECT t.*,
           coalesce(lag(t.terms_hashdiff) OVER (PARTITION BY t.hk_bond ORDER BY t.tradedate),
                    c.hashdiff) AS prev_hashdiff
    FROM tmp_bonds t
    LEFT JOIN tmp_terms_cur c ON c.hk_bond = t.hk_bond
    WHERE c.valid_from IS NULL OR t.tradedate > c.valid_from
) x
WHERE x.prev_hashdiff IS DISTINCT FROM x.terms_hashdiff
DISTRIBUTED BY (hk_bond)  -- gp
;

INSERT INTO rdv.sat_bond_terms (
    hk_bond, valid_from, load_ts, hashdiff,
    shortname, matdate, facevalue, faceunit,
    currencyid, couponpercent, couponvalue, buybackdate,
    offerdate, calloptiondate, putoptiondate, bondtype,
    bondsubtype,
    version_id, record_source
)
SELECT
    n.hk_bond, n.tradedate, now(), n.terms_hashdiff,
    n.shortname, n.matdate, n.facevalue, n.faceunit,
    n.currencyid, n.couponpercent, n.couponvalue, n.buybackdate,
    n.offerdate, n.calloptiondate, n.putoptiondate, n.bondtype,
    n.bondsubtype,
    n.version_id, 'kafka:moex.bonds'
FROM tmp_terms_new n;


TRUNCATE TABLE stg.moex_bonds_raw;
DROP TABLE IF EXISTS tmp_bonds;
DROP TABLE IF EXISTS tmp_terms_cur;
DROP TABLE IF EXISTS tmp_terms_new;
