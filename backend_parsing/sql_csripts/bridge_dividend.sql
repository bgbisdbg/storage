-- =====================================================================
-- rdv.bridge_dividend — полная пересборка: последняя версия каждого
-- дивиденда + актуальное название эмитента.
-- =====================================================================

TRUNCATE TABLE rdv.bridge_dividend;

INSERT INTO rdv.bridge_dividend (
    hk_ticker, secid, long_name, registryclosedate, value,
    record_source, version_id, rdv_load_ts, bridge_load_ts
)
SELECT
    d.hk_ticker, h.ticker_code, i.long_name, d.registryclosedate, d.value,
    d.record_source, d.version_id, d.load_ts, now()
FROM (
    SELECT s.*,
           row_number() OVER (PARTITION BY s.hk_ticker, s.registryclosedate ORDER BY s.load_ts DESC) AS rn
    FROM rdv.sat_ticker_dividend s
) d
JOIN rdv.hub_ticker h ON h.hk_ticker = d.hk_ticker
LEFT JOIN (
    SELECT DISTINCT ON (hk_ticker) hk_ticker, long_name
    FROM rdv.sat_ticker_info
    ORDER BY hk_ticker, load_ts DESC
) i ON i.hk_ticker = d.hk_ticker
WHERE d.rn = 1;

ANALYZE rdv.bridge_dividend;
