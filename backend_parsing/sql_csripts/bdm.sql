CREATE SCHEMA IF NOT EXISTS bdm;

CREATE OR REPLACE VIEW bdm.v_last_trade_date AS
SELECT max(tradedate) AS tradedate
FROM idl.stock_daily
WHERE traded_flg;

CREATE OR REPLACE VIEW bdm.v_stock_snapshot AS
SELECT f.secid, f.tradedate, f.close, d.return_1d,
       f.rsi_14, f.macd_hist, f.sma_50, f.sma_200,
       (f.adj_close > f.sma_200)  AS above_sma200_flg,
       f.dist_high_52w_pct, f.hv_20,
       i.liquid_flg, i.avg_value_20d
FROM idl.stock_features f
JOIN idl.stock_daily d      ON d.hk_ticker = f.hk_ticker AND d.tradedate = f.tradedate
JOIN idl.instrument_daily i ON i.instrument_hk = f.hk_ticker AND i.tradedate = f.tradedate
JOIN bdm.v_last_trade_date l ON l.tradedate = f.tradedate;

CREATE OR REPLACE VIEW bdm.v_bond_snapshot AS
SELECT r.secid, r.shortname, r.bond_class, r.is_ofz, f.tradedate,
       d.clean_price_pct, d.yield_eff, f.duration_years,
       f.g_spread_bp, f.g_spread_chg_5d, f.g_spread_z_60,
       d.days_to_offer, d.days_to_maturity, f.liquid_flg
FROM idl.bond_features f
JOIN idl.bond_daily d ON d.hk_bond = f.hk_bond AND d.tradedate = f.tradedate
JOIN idl.bond_ref   r ON r.hk_bond = f.hk_bond
WHERE f.tradedate = (SELECT max(tradedate) FROM idl.bond_features);

CREATE OR REPLACE VIEW bdm.v_signals_latest AS
SELECT s.tradedate, s.instrument_type, s.secid, s.signal_code,
       CASE s.direction WHEN 1 THEN 'покупка' WHEN -1 THEN 'продажа' ELSE 'инфо' END AS direction_txt,
       s.strength, s.details
FROM idl.signals s
JOIN bdm.v_last_trade_date l ON l.tradedate = s.tradedate;

CREATE OR REPLACE VIEW bdm.v_digest_lines AS
SELECT 1 AS sort_no, 'signals' AS section,
       secid || ' — ' || signal_code || ' (' || direction_txt || ') ' || coalesce(details, '') AS line
FROM bdm.v_signals_latest
UNION ALL
SELECT 2, 'bonds_attention',
       secid || ': G-спред ' || round(g_spread_bp) || ' б.п., за 5 дн. ' || round(g_spread_chg_5d) || ' б.п.'
FROM bdm.v_bond_snapshot
WHERE liquid_flg AND g_spread_chg_5d > 30;