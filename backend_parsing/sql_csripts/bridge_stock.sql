-- =====================================================================
-- rdv.bridge_stock — полная пересборка: последняя версия каждого дня
-- из sat_stock_price + актуальное название эмитента.
-- =====================================================================

TRUNCATE TABLE rdv.bridge_stock;

INSERT INTO rdv.bridge_stock (
    hk_ticker, secid, long_name, boardid, tradedate,
    open_price, high_price, low_price, close_price, volume, value,
    record_source, version_id, rdv_load_ts, bridge_load_ts, deleted_flg
)
SELECT
    p.hk_ticker, h.ticker_code, i.long_name, p.boardid, p.tradedate,
    p.open, p.high, p.low, p.close, p.volume, p.value,
    p.record_source, p.version_id, p.load_ts, now(),
    (p.open IS NULL)
FROM (
    SELECT s.*,
           row_number() OVER (PARTITION BY s.hk_ticker, s.tradedate ORDER BY s.load_ts DESC) AS rn
    FROM rdv.sat_stock_price s
) p
JOIN rdv.hub_ticker h ON h.hk_ticker = p.hk_ticker
LEFT JOIN (
    SELECT DISTINCT ON (hk_ticker) hk_ticker, long_name
    FROM rdv.sat_ticker_info
    ORDER BY hk_ticker, load_ts DESC
) i ON i.hk_ticker = p.hk_ticker
WHERE p.rn = 1;

ANALYZE rdv.bridge_stock;
