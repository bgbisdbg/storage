-- =====================================================================
-- idl.bond_features — полная пересборка из idl.bond_daily, idl.ofz_curve_params,
-- idl.instrument_daily. Только дни со сделками.
-- g-спред: доходность выпуска минус доходность кривой ОФЗ (Нельсон — Сигель)
--   на его дюрации; дюрация ограничивается диапазоном кривой дня (как в
--   greenplum/idl_ofz_curve.py). Считается для рублёвых выпусков с
--   фиксированным купоном: ofz_pd, ofz_ad, corp_fixed, corp_amort.
-- Изменения и z-score — по соседним дням со сделками.
-- =====================================================================

TRUNCATE TABLE idl.bond_features;

INSERT INTO idl.bond_features (
    hk_bond, tradedate, secid, bond_class, issuer_hk, yield_eff, duration_years,
    ofz_yield, g_spread_bp, g_spread_chg_5d, g_spread_chg_20d, g_spread_z_60,
    ytm_chg_1d_bp, ytm_chg_5d_bp, ytm_chg_20d_bp, price_chg_5d, price_chg_20d, hv_price_20,
    traded_days_20, avg_value_20d, liquid_flg, calc_version, idl_load_ts
)
WITH base AS (
    SELECT b.hk_bond, b.tradedate, b.secid, b.bond_class, r.issuer_hk,
           b.yield_eff, b.duration_years, b.clean_price_pct, b.total_return_1d,
           i.traded_days_20, i.avg_value_20d, i.liquid_flg,
           p.beta0, p.beta1, p.beta2, p.tau,
           least(greatest(b.duration_years, p.min_duration), p.max_duration) / p.tau AS x
    FROM idl.bond_daily b
    JOIN idl.bond_ref r ON r.hk_bond = b.hk_bond
    LEFT JOIN idl.instrument_daily i ON i.instrument_hk = b.hk_bond AND i.tradedate = b.tradedate
    LEFT JOIN idl.ofz_curve_params p
           ON p.tradedate = b.tradedate
          AND b.bond_class IN ('ofz_pd', 'ofz_ad', 'corp_fixed', 'corp_amort')
          AND b.faceunit = 'RUB'
          AND b.duration_years > 0 AND b.yield_eff IS NOT NULL
    WHERE b.traded_flg
),
spr AS (
    SELECT base.*,
           beta0 + beta1 * (1 - exp(-x)) / x + beta2 * ((1 - exp(-x)) / x - exp(-x)) AS ofz_y
    FROM base
),
spr2 AS (
    SELECT spr.*, (yield_eff - ofz_y) * 100 AS gs
    FROM spr
),
w AS (
    SELECT spr2.*,
           lag(gs, 5)               OVER o AS gs_5,
           lag(gs, 20)              OVER o AS gs_20,
           avg(gs)                  OVER o60 AS gs_avg60,
           stddev_samp(gs)          OVER o60 AS gs_sd60,
           count(gs)                OVER o60 AS gs_n60,
           lag(yield_eff, 1)        OVER o AS y_1,
           lag(yield_eff, 5)        OVER o AS y_5,
           lag(yield_eff, 20)       OVER o AS y_20,
           lag(clean_price_pct, 5)  OVER o AS p_5,
           lag(clean_price_pct, 20) OVER o AS p_20,
           stddev_samp(total_return_1d) OVER o20 AS r_sd20,
           count(total_return_1d)       OVER o20 AS r_n20
    FROM spr2
    WINDOW o   AS (PARTITION BY hk_bond ORDER BY tradedate),
           o60 AS (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 59 PRECEDING AND CURRENT ROW),
           o20 AS (PARTITION BY hk_bond ORDER BY tradedate ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)
)
SELECT
    hk_bond, tradedate, secid, bond_class, issuer_hk, yield_eff, duration_years,
    round(ofz_y, 6),
    round(gs, 2),
    round(gs - gs_5, 2),
    round(gs - gs_20, 2),
    CASE WHEN gs_n60 >= 40 AND gs_sd60 > 0 THEN round((gs - gs_avg60) / gs_sd60, 4) END,
    round((yield_eff - y_1) * 100, 2),
    round((yield_eff - y_5) * 100, 2),
    round((yield_eff - y_20) * 100, 2),
    round(clean_price_pct - p_5, 4),
    round(clean_price_pct - p_20, 4),
    CASE WHEN r_n20 = 20 THEN round(r_sd20 * sqrt(252::NUMERIC) * 100, 4) END,
    traded_days_20, avg_value_20d, liquid_flg,
    1, now()
FROM w;

ANALYZE idl.bond_features;
