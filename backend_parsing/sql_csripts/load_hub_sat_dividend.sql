-- =====================================================================
-- stg.moex_dividend_info (топик moex.dividends) -> hub_ticker, sat_ticker_dividend
--
-- Дивиденд не самостоятельная сущность, а событие эмитента:
-- multi-active сателлит на hub_ticker с ключом (тикер, дата закрытия реестра).
-- Новая версия только при изменении суммы (hashdiff).
-- Сам загрузчик дивидендов (парсер, DAG, stg-таблица) не менялся.
-- =====================================================================

DROP TABLE IF EXISTS tmp_dividends;
CREATE TEMP TABLE tmp_dividends AS
SELECT
    md5(ticker_code)               AS hk_ticker,
    ticker_code,
    registryclosedate,
    src_rk,
    value,
    version_id,
    md5(coalesce(value::text, '')) AS hashdiff
FROM (
    SELECT d.*,
           upper(trim(d.secid)) AS ticker_code,
           row_number() OVER (PARTITION BY upper(trim(d.secid)), d.registryclosedate
                              ORDER BY d.version_id DESC, d.created_at DESC) AS rn
    FROM stg.moex_dividend_info d
    WHERE NULLIF(trim(d.secid), '') IS NOT NULL
      AND d.registryclosedate IS NOT NULL
) t
WHERE t.rn = 1
DISTRIBUTED BY (hk_ticker)  -- gp
;


INSERT INTO rdv.hub_ticker (hk_ticker, ticker_code, version_id, record_source, load_ts)
SELECT t.hk_ticker, t.ticker_code, max(t.version_id), 'kafka:moex.dividends', now()
FROM tmp_dividends t
WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = t.hk_ticker)
GROUP BY t.hk_ticker, t.ticker_code;


INSERT INTO rdv.sat_ticker_dividend (
    hk_ticker, registryclosedate, load_ts, hashdiff, src_rk, value, version_id, record_source
)
SELECT t.hk_ticker, t.registryclosedate, now(), t.hashdiff, t.src_rk, t.value,
       t.version_id, 'kafka:moex.dividends'
FROM tmp_dividends t
LEFT JOIN (
    SELECT DISTINCT ON (s.hk_ticker, s.registryclosedate) s.hk_ticker, s.registryclosedate, s.hashdiff
    FROM rdv.sat_ticker_dividend s
    JOIN tmp_dividends k ON k.hk_ticker = s.hk_ticker AND k.registryclosedate = s.registryclosedate
    ORDER BY s.hk_ticker, s.registryclosedate, s.load_ts DESC
) cur ON cur.hk_ticker = t.hk_ticker AND cur.registryclosedate = t.registryclosedate
WHERE cur.hashdiff IS DISTINCT FROM t.hashdiff;


TRUNCATE TABLE stg.moex_dividend_info;
DROP TABLE IF EXISTS tmp_dividends;
