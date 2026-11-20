-- =====================================================================
-- idl.signals — полная пересборка. Сигнал срабатывает в день смены состояния
-- (сравнение с предыдущим днём со сделками).
-- Акции: sma20_x_sma50, rsi_exit_30, rsi_exit_70, macd_cross, bb_break, high_52w_break
-- Облигации: spread_widen, spread_z_high, offer_soon, maturity_soon, became_liquid
-- Эмитент: issuer_divergence
-- =====================================================================

TRUNCATE TABLE idl.signals;

INSERT INTO idl.signals (instrument_hk, tradedate, signal_code, instrument_type, secid,
                         direction, strength, details, calc_version, idl_load_ts)
WITH s AS (
    SELECT f.*,
           lag(sma_20)      OVER w AS p_sma20,  lag(sma_50)      OVER w AS p_sma50,
           lag(rsi_14)      OVER w AS p_rsi,    lag(macd)        OVER w AS p_macd,
           lag(macd_signal) OVER w AS p_macds,  lag(adj_close)   OVER w AS p_close,
           lag(bb_upper_20) OVER w AS p_bbu,    lag(bb_lower_20) OVER w AS p_bbl,
           lag(high_52w)    OVER w AS p_h52
    FROM idl.stock_features f
    WINDOW w AS (PARTITION BY hk_ticker ORDER BY tradedate)
),
b AS (
    SELECT f.hk_bond, f.tradedate, f.secid, f.g_spread_bp, f.g_spread_chg_5d, f.g_spread_z_60,
           lag(f.g_spread_z_60) OVER w AS p_z,
           d.days_to_offer, d.days_to_maturity,
           lag(d.days_to_offer)    OVER w AS p_dto,
           lag(d.days_to_maturity) OVER w AS p_dtm
    FROM idl.bond_features f
    JOIN idl.bond_daily d ON d.hk_bond = f.hk_bond AND d.tradedate = f.tradedate
    WINDOW w AS (PARTITION BY f.hk_bond ORDER BY f.tradedate)
),
liq AS (
    SELECT instrument_hk, tradedate, secid, liquid_flg,
           lag(liquid_flg) OVER (PARTITION BY instrument_hk ORDER BY tradedate) AS p_liq
    FROM idl.instrument_daily
    WHERE instrument_type = 'bond'
),
iss AS (
    SELECT issuer_hk, tradedate, issuer_ticker, g_spread_chg_20d, stock_bond_divergence_flg,
           lag(stock_bond_divergence_flg) OVER (PARTITION BY issuer_hk ORDER BY tradedate) AS p_div
    FROM idl.issuer_daily
),
u AS (
    -- ---------- акции ----------
    SELECT hk_ticker AS hk, tradedate, 'sma20_x_sma50' AS code, 'stock' AS t, secid,
           CASE WHEN sma_20 > sma_50 THEN 1 ELSE -1 END AS dir,
           (sma_20 / sma_50 - 1) * 100 AS strength, 'sma20=' || round(sma_20, 4) || ' sma50=' || round(sma_50, 4) AS det
    FROM s WHERE sign(sma_20 - sma_50) <> sign(p_sma20 - p_sma50)
    UNION ALL
    SELECT hk_ticker, tradedate, 'rsi_exit_30', 'stock', secid, 1, rsi_14, 'rsi=' || round(rsi_14, 2)
    FROM s WHERE p_rsi < 30 AND rsi_14 >= 30
    UNION ALL
    SELECT hk_ticker, tradedate, 'rsi_exit_70', 'stock', secid, -1, rsi_14, 'rsi=' || round(rsi_14, 2)
    FROM s WHERE p_rsi > 70 AND rsi_14 <= 70
    UNION ALL
    SELECT hk_ticker, tradedate, 'macd_cross', 'stock', secid,
           CASE WHEN macd > macd_signal THEN 1 ELSE -1 END, macd - macd_signal,
           'macd=' || round(macd, 4) || ' signal=' || round(macd_signal, 4)
    FROM s WHERE sign(macd - macd_signal) <> sign(p_macd - p_macds)
    UNION ALL
    SELECT hk_ticker, tradedate, 'bb_break', 'stock', secid,
           CASE WHEN adj_close > bb_upper_20 THEN 1 ELSE -1 END, bb_pct_b_20, 'pct_b=' || round(bb_pct_b_20, 3)
    FROM s WHERE (adj_close > bb_upper_20 AND p_close <= p_bbu) OR (adj_close < bb_lower_20 AND p_close >= p_bbl)
    UNION ALL
    SELECT hk_ticker, tradedate, 'high_52w_break', 'stock', secid, 1,
           (adj_close / p_h52 - 1) * 100, 'close=' || adj_close || ' high_52w=' || p_h52
    FROM s WHERE adj_close > p_h52 AND p_close <= p_h52
    -- ---------- облигации ----------
    UNION ALL
    SELECT hk_bond, tradedate, 'spread_widen', 'bond', secid, -1, g_spread_chg_5d,
           'g_spread=' || g_spread_bp || ' chg_5d=' || g_spread_chg_5d
    FROM b WHERE g_spread_chg_5d > 50
    UNION ALL
    SELECT hk_bond, tradedate, 'spread_z_high', 'bond', secid, 0, g_spread_z_60, 'z_60=' || g_spread_z_60
    FROM b WHERE g_spread_z_60 > 2 AND coalesce(p_z, 0) <= 2
    UNION ALL
    SELECT hk_bond, tradedate, 'offer_soon', 'bond', secid, 0, days_to_offer, 'days_to_offer=' || days_to_offer
    FROM b WHERE days_to_offer BETWEEN 0 AND 30 AND (p_dto IS NULL OR p_dto > 30)
    UNION ALL
    SELECT hk_bond, tradedate, 'maturity_soon', 'bond', secid, 0, days_to_maturity, 'days_to_maturity=' || days_to_maturity
    FROM b WHERE days_to_maturity BETWEEN 0 AND 30 AND (p_dtm IS NULL OR p_dtm > 30)
    UNION ALL
    SELECT instrument_hk, tradedate, 'became_liquid', 'bond', secid, 0, NULL, NULL
    FROM liq WHERE liquid_flg AND p_liq = false
    -- ---------- эмитент ----------
    UNION ALL
    SELECT issuer_hk, tradedate, 'issuer_divergence', 'issuer', issuer_ticker, -1, g_spread_chg_20d,
           'g_spread_chg_20d=' || g_spread_chg_20d
    FROM iss WHERE stock_bond_divergence_flg AND coalesce(p_div, false) = false
)
SELECT hk, tradedate, code, t, secid, dir, round(strength, 6), det, 1, now()
FROM u;

ANALYZE idl.signals;
