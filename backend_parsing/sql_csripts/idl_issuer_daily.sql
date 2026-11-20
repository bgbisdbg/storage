-- =====================================================================
-- idl.issuer_daily — полная пересборка: акция эмитента + его облигации.
-- Эмитенты — те, у кого есть облигации в idl.bond_ref (включая MINFIN).
-- Спред эмитента — по ликвидным выпускам с g-спредом, взвешенный по обороту;
-- без выпусков с дюрацией < 3 мес. и |спред| > 3000 б.п.
-- Изменения спреда — по соседним дням, когда спред эмитента был посчитан.
-- =====================================================================

TRUNCATE TABLE idl.issuer_daily;

INSERT INTO idl.issuer_daily (
    issuer_hk, tradedate, issuer_ticker,
    stock_close, stock_return_1d, stock_return_20d, stock_rsi_14,
    n_bonds, n_bonds_traded, n_bonds_spread, bonds_value_rub,
    avg_g_spread_bp, median_g_spread_bp, g_spread_chg_5d, g_spread_chg_20d,
    stock_bond_divergence_flg, calc_version, idl_load_ts
)
WITH bonds AS (
    SELECT r.issuer_hk, b.tradedate,
           count(*)                                              AS n_bonds,
           sum(CASE WHEN b.traded_flg THEN 1 ELSE 0 END)         AS n_bonds_traded,
           sum(CASE WHEN b.traded_flg THEN coalesce(b.value_rub, 0) ELSE 0 END) AS bonds_value
    FROM idl.bond_daily b
    JOIN idl.bond_ref r ON r.hk_bond = b.hk_bond
    WHERE r.issuer_hk IS NOT NULL
    GROUP BY r.issuer_hk, b.tradedate
),
spreads AS (
    SELECT f.issuer_hk, f.tradedate,
           count(*) AS n_spread,
           sum(f.g_spread_bp * f.avg_value_20d) / nullif(sum(f.avg_value_20d), 0) AS avg_gs,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY f.g_spread_bp)            AS med_gs
    FROM idl.bond_features f
    WHERE f.liquid_flg AND f.g_spread_bp IS NOT NULL AND f.issuer_hk IS NOT NULL
      AND f.duration_years >= 0.25                -- перед погашением доходность «взрывается»
      AND abs(f.g_spread_bp) <= 3000              -- проблемные выпуски / ошибки цены
    GROUP BY f.issuer_hk, f.tradedate
),
spreads_w AS (
    SELECT s.*,
           lag(avg_gs, 5)  OVER (PARTITION BY issuer_hk ORDER BY tradedate) AS gs_5,
           lag(avg_gs, 20) OVER (PARTITION BY issuer_hk ORDER BY tradedate) AS gs_20
    FROM spreads s
)
SELECT
    b.issuer_hk, b.tradedate, h.ticker_code,
    sd.close, sd.return_1d, round(sf.roc_20 / 100, 8), round(sf.rsi_14, 4),
    b.n_bonds, b.n_bonds_traded, coalesce(s.n_spread, 0), b.bonds_value,
    round(s.avg_gs, 2), round(s.med_gs::NUMERIC, 2),
    round(s.avg_gs - s.gs_5, 2), round(s.avg_gs - s.gs_20, 2),
    CASE WHEN s.avg_gs - s.gs_20 IS NOT NULL AND sf.roc_20 IS NOT NULL
         THEN (s.avg_gs - s.gs_20 > 50 AND sf.roc_20 > -2) END,
    1, now()
FROM bonds b
JOIN rdv.hub_ticker h ON h.hk_ticker = b.issuer_hk
LEFT JOIN spreads_w s ON s.issuer_hk = b.issuer_hk AND s.tradedate = b.tradedate
LEFT JOIN idl.stock_daily sd
       ON sd.hk_ticker = b.issuer_hk AND sd.tradedate = b.tradedate AND sd.traded_flg
LEFT JOIN idl.stock_features sf
       ON sf.hk_ticker = b.issuer_hk AND sf.tradedate = b.tradedate;

ANALYZE idl.issuer_daily;
