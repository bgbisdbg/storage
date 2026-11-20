-- =====================================================================
-- stg.moex_stocks_raw (топик moex.stocks) -> hub_ticker, sat_stock_price
--
-- Ключ строки акции = тикер + дата торгов (как src_rk в Postgres).
-- Новая версия дня пишется только если изменился hashdiff, поэтому
-- повторное чтение тех же сообщений из Kafka ничего не дублирует.
-- Файл выполняется одной транзакцией (SQLExecuteQueryOperator).
-- =====================================================================

DROP TABLE IF EXISTS tmp_stocks;
CREATE TEMP TABLE tmp_stocks AS
SELECT
    md5(ticker_code) AS hk_ticker,
    ticker_code,
    tradedate,
    src_rk,
    boardid,
    open, high, low, close, volume, value,
    version_id,
    md5(
           coalesce(boardid, '')      || '|' || coalesce(open::text, '')   || '|' ||
           coalesce(high::text, '')   || '|' || coalesce(low::text, '')    || '|' ||
           coalesce(close::text, '')  || '|' || coalesce(volume::text, '') || '|' ||
           coalesce(value::text, '')
    ) AS hashdiff
FROM (
    SELECT s.*,
           upper(trim(s.secid)) AS ticker_code,
           row_number() OVER (PARTITION BY upper(trim(s.secid)), s.tradedate
                              ORDER BY s.version_id DESC, s.load_ts DESC) AS rn
    FROM stg.moex_stocks_raw s
    WHERE NULLIF(trim(s.secid), '') IS NOT NULL
      AND s.tradedate IS NOT NULL
) t
WHERE t.rn = 1
DISTRIBUTED BY (hk_ticker)  -- gp
;


-- ---------------------------------------------------------------- хаб
INSERT INTO rdv.hub_ticker (hk_ticker, ticker_code, version_id, record_source, load_ts)
SELECT t.hk_ticker, t.ticker_code, max(t.version_id), 'kafka:moex.stocks', now()
FROM tmp_stocks t
WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = t.hk_ticker)
GROUP BY t.hk_ticker, t.ticker_code;


-- ---------------------------------------------------------------- сателлит
INSERT INTO rdv.sat_stock_price (
    hk_ticker, tradedate, load_ts, hashdiff, src_rk, boardid,
    open, high, low, close, volume, value, version_id, record_source
)
SELECT
    t.hk_ticker, t.tradedate, now(), t.hashdiff, t.src_rk, t.boardid,
    t.open, t.high, t.low, t.close, t.volume, t.value, t.version_id, 'kafka:moex.stocks'
FROM tmp_stocks t
LEFT JOIN (
    SELECT DISTINCT ON (s.hk_ticker, s.tradedate) s.hk_ticker, s.tradedate, s.hashdiff
    FROM rdv.sat_stock_price s
    JOIN tmp_stocks k ON k.hk_ticker = s.hk_ticker AND k.tradedate = s.tradedate
    ORDER BY s.hk_ticker, s.tradedate, s.load_ts DESC
) cur ON cur.hk_ticker = t.hk_ticker AND cur.tradedate = t.tradedate
WHERE cur.hashdiff IS DISTINCT FROM t.hashdiff;


TRUNCATE TABLE stg.moex_stocks_raw;
DROP TABLE IF EXISTS tmp_stocks;
