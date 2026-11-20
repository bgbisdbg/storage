-- =====================================================================
-- idl.instrument_daily — полная пересборка
-- Акции из idl.stock_daily, облигации из idl.bond_daily.
--
-- Ликвидность по последним 20 строкам бумаги (у каждой акции в bridge
-- есть строка на каждый день календаря, у облигации — на каждый день
-- обращения; в дни без сделок traded_flg = false):
--   traded_days_20 — сколько из 20 дней были сделки;
--   avg_value_20d  — средний оборот, дни без сделок считаются как 0;
--   liquid_flg     — traded_days_20 >= 18 и avg_value_20d >= порог:
--                    10 млн руб. для акций, 1 млн руб. для облигаций.
-- issuer_hk: для акции — сама акция, для облигации — эмитент из bond_ref.
-- =====================================================================

TRUNCATE TABLE idl.instrument_daily;

INSERT INTO idl.instrument_daily (
    instrument_hk, tradedate, instrument_type, secid, boardid, issuer_hk,
    close, value_rub, numtrades, traded_flg, return_1d,
    traded_days_20, avg_value_20d, liquid_flg,
    calc_version, idl_load_ts
)
SELECT
    w.instrument_hk, w.tradedate, w.instrument_type, w.secid, w.boardid, w.issuer_hk,
    w.close, w.value_rub, w.numtrades, w.traded_flg, w.return_1d,
    w.traded_days_20,
    round(w.avg_value_20d, 2),
    (w.days_in_window = 20 AND w.traded_days_20 >= 18
     AND w.avg_value_20d >= CASE WHEN w.instrument_type = 'stock' THEN 10000000 ELSE 1000000 END),
    1,
    now()
FROM (
    SELECT u.*,
           count(*) OVER w20                                                AS days_in_window,
           sum(CASE WHEN u.traded_flg THEN 1 ELSE 0 END) OVER w20           AS traded_days_20,
           avg(CASE WHEN u.traded_flg THEN coalesce(u.value_rub, 0) ELSE 0 END) OVER w20 AS avg_value_20d
    FROM (
        SELECT s.hk_ticker AS instrument_hk, s.tradedate, 'stock'::VARCHAR(10) AS instrument_type,
               s.secid, s.boardid, s.hk_ticker AS issuer_hk,
               s.close, s.value AS value_rub, NULL::BIGINT AS numtrades,
               s.traded_flg, s.return_1d
        FROM idl.stock_daily s
        UNION ALL
        SELECT b.hk_bond, b.tradedate, 'bond'::VARCHAR(10),
               b.secid, b.boardid, r.issuer_hk,
               b.clean_price_pct, b.value_rub, b.numtrades,
               b.traded_flg, b.total_return_1d
        FROM idl.bond_daily b
        LEFT JOIN idl.bond_ref r ON r.hk_bond = b.hk_bond
    ) u
    WINDOW w20 AS (PARTITION BY u.instrument_hk ORDER BY u.tradedate ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)
) w;

ANALYZE idl.instrument_daily;
