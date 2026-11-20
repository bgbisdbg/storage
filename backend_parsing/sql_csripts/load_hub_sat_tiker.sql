-- =====================================================================
-- stg.moex_ticker_raw (топик ticker_bonds) -> hub_ticker, hub_bond,
-- link_ticker_bond (+ эффективность), sat_ticker_info, sat_bond_info
--
-- Топик ticker_bonds — ПОЛНЫЙ снимок связей из Postgres, поэтому:
--   * связь из снимка -> is_active = true
--   * активная связь, которой в снимке нет -> is_active = false
-- Файл выполняется одной транзакцией (SQLExecuteQueryOperator).
-- =====================================================================

-- пустая пачка = нечего делать (иначе все связи стали бы неактивными)
DROP TABLE IF EXISTS tmp_ticker_raw;
CREATE TEMP TABLE tmp_ticker_raw AS
SELECT
    NULLIF(upper(trim(tickers_name)), '')  AS ticker_code,
    NULLIF(trim(ticker_long_name), '')     AS ticker_long_name,
    NULLIF(upper(trim(tickers_bonds)), '') AS bond_code,
    NULLIF(trim(bonds_long_name), '')      AS bond_long_name,
    version_id
FROM stg.moex_ticker_raw
DISTRIBUTED RANDOMLY  -- gp
;

DROP TABLE IF EXISTS tmp_load;
CREATE TEMP TABLE tmp_load AS
SELECT now()::timestamp AS load_ts, max(version_id) AS version_id, count(*) AS n
FROM tmp_ticker_raw
DISTRIBUTED RANDOMLY  -- gp
;


-- ---------------------------------------------------------------- хабы
INSERT INTO rdv.hub_ticker (hk_ticker, ticker_code, version_id, record_source, load_ts)
SELECT md5(r.ticker_code), r.ticker_code, max(r.version_id), 'kafka:ticker_bonds', l.load_ts
FROM tmp_ticker_raw r
CROSS JOIN tmp_load l
WHERE r.ticker_code IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = md5(r.ticker_code))
GROUP BY r.ticker_code, l.load_ts;

INSERT INTO rdv.hub_bond (hk_bond, bond_code, version_id, record_source, load_ts)
SELECT md5(r.bond_code), r.bond_code, max(r.version_id), 'kafka:ticker_bonds', l.load_ts
FROM tmp_ticker_raw r
CROSS JOIN tmp_load l
WHERE r.bond_code IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM rdv.hub_bond h WHERE h.hk_bond = md5(r.bond_code))
GROUP BY r.bond_code, l.load_ts;


-- ---------------------------------------------------------------- линк
INSERT INTO rdv.link_ticker_bond (hk_ticker_bond, hk_ticker, hk_bond, version_id, record_source, load_ts)
SELECT md5(r.ticker_code || '|' || r.bond_code), md5(r.ticker_code), md5(r.bond_code),
       max(r.version_id), 'kafka:ticker_bonds', l.load_ts
FROM tmp_ticker_raw r
CROSS JOIN tmp_load l
WHERE r.ticker_code IS NOT NULL
  AND r.bond_code IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM rdv.link_ticker_bond k
                  WHERE k.hk_ticker_bond = md5(r.ticker_code || '|' || r.bond_code))
GROUP BY r.ticker_code, r.bond_code, l.load_ts;


-- ---------------------------------------------------------------- эффективность связи
-- состояние «должно быть» по снимку: есть в пачке -> true, нет -> false
DROP TABLE IF EXISTS tmp_link_state;
CREATE TEMP TABLE tmp_link_state AS
SELECT k.hk_ticker_bond,
       (s.hk_ticker_bond IS NOT NULL) AS is_active
FROM rdv.link_ticker_bond k
LEFT JOIN (SELECT DISTINCT md5(ticker_code || '|' || bond_code) AS hk_ticker_bond
           FROM tmp_ticker_raw
           WHERE ticker_code IS NOT NULL AND bond_code IS NOT NULL) s
       ON s.hk_ticker_bond = k.hk_ticker_bond
DISTRIBUTED RANDOMLY  -- gp
;

INSERT INTO rdv.sat_link_ticker_bond_eff (hk_ticker_bond, load_ts, is_active, version_id, record_source)
SELECT st.hk_ticker_bond, l.load_ts, st.is_active, l.version_id, 'kafka:ticker_bonds'
FROM tmp_link_state st
CROSS JOIN tmp_load l
LEFT JOIN (
    SELECT DISTINCT ON (hk_ticker_bond) hk_ticker_bond, is_active
    FROM rdv.sat_link_ticker_bond_eff
    ORDER BY hk_ticker_bond, load_ts DESC
) cur ON cur.hk_ticker_bond = st.hk_ticker_bond
WHERE l.n > 0                                   -- пустой снимок ничего не деактивирует
  AND cur.is_active IS DISTINCT FROM st.is_active
  AND NOT (cur.is_active IS NULL AND st.is_active = false);


-- ---------------------------------------------------------------- сателлиты
INSERT INTO rdv.sat_ticker_info (hk_ticker, load_ts, hashdiff, long_name, version_id, record_source)
SELECT n.hk_ticker, l.load_ts, n.hashdiff, n.long_name, n.version_id, 'kafka:ticker_bonds'
FROM (
    SELECT DISTINCT ON (ticker_code)
           md5(ticker_code)                         AS hk_ticker,
           md5(coalesce(ticker_long_name, ''))      AS hashdiff,
           ticker_long_name                         AS long_name,
           version_id
    FROM tmp_ticker_raw
    WHERE ticker_code IS NOT NULL
    ORDER BY ticker_code, version_id DESC, ticker_long_name
) n
CROSS JOIN tmp_load l
LEFT JOIN (
    SELECT DISTINCT ON (hk_ticker) hk_ticker, hashdiff
    FROM rdv.sat_ticker_info
    ORDER BY hk_ticker, load_ts DESC
) cur ON cur.hk_ticker = n.hk_ticker
WHERE cur.hashdiff IS DISTINCT FROM n.hashdiff;

INSERT INTO rdv.sat_bond_info (hk_bond, load_ts, hashdiff, long_name, version_id, record_source)
SELECT n.hk_bond, l.load_ts, n.hashdiff, n.long_name, n.version_id, 'kafka:ticker_bonds'
FROM (
    SELECT DISTINCT ON (bond_code)
           md5(bond_code)                     AS hk_bond,
           md5(coalesce(bond_long_name, ''))  AS hashdiff,
           bond_long_name                     AS long_name,
           version_id
    FROM tmp_ticker_raw
    WHERE bond_code IS NOT NULL
    ORDER BY bond_code, version_id DESC, bond_long_name
) n
CROSS JOIN tmp_load l
LEFT JOIN (
    SELECT DISTINCT ON (hk_bond) hk_bond, hashdiff
    FROM rdv.sat_bond_info
    ORDER BY hk_bond, load_ts DESC
) cur ON cur.hk_bond = n.hk_bond
WHERE cur.hashdiff IS DISTINCT FROM n.hashdiff;


TRUNCATE TABLE stg.moex_ticker_raw;
DROP TABLE IF EXISTS tmp_ticker_raw;
DROP TABLE IF EXISTS tmp_link_state;
DROP TABLE IF EXISTS tmp_load;
