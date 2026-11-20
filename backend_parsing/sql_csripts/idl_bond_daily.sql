-- =====================================================================
-- idl.bond_daily — полная пересборка из rdv.bridge_bond + idl.bond_ref
--
-- Доходности и дюрацию берём у MOEX (yieldclose, yieldtooffer, duration).
-- zspread MOEX отдаёт в процентных пунктах — переводим в б.п. (* 100).
-- Оферта: MOEX то отдаёт дату, то пропускает её, поэтому берётся последнее
--   известное на дату значение (carry forward) и только если оно ещё впереди.
-- Полная доходность за день считается между соседними днями со сделками:
--   купон — если НКД уменьшился (обнулился в дату выплаты), размер = couponvalue накануне;
--   амортизация — уменьшение номинала (кроме линкеров, у них номинал растёт).
--   total_return_1d = (dirty + купон + амортизация) / dirty_накануне - 1
--   Если НКД пустой в один из дней — доходность NULL (кроме дисконтных).
--   Валютные облигации (faceunit <> RUB): MOEX отдаёт НКД то в рублях, то в валюте,
--   поэтому dirty_price = NULL, а доходность считается в % номинала:
--   (clean - clean_накануне + купон% * дней/365 + амортизация%) / clean_накануне.
--   Значения вне (-90%, +100%) считаются ошибкой данных -> NULL.
--   Внимание: у неликвидных выпусков бывают разовые сделки по «странным» ценам
--   (например, 196% номинала) — фильтровать по idl.instrument_daily.liquid_flg.
-- =====================================================================

TRUNCATE TABLE idl.bond_daily;

INSERT INTO idl.bond_daily (
    hk_bond, tradedate, secid, boardid, bond_class, traded_flg,
    clean_price_pct, waprice_pct, accint, facevalue, faceunit, dirty_price,
    ytm, yield_to_offer, yield_eff, current_yield, couponpercent,
    duration_days, duration_years, mod_duration,
    matdate, offerdate, days_to_maturity, days_to_offer, eff_term_years,
    zspread_moex_bp, numtrades, value_rub,
    coupon_paid, amort_paid, total_return_1d,
    calc_version, idl_load_ts
)
WITH src AS (
    SELECT b.hk_bond, b.tradedate, b.secid, b.boardid, r.bond_class,
           coalesce(b.numtrades, 0) > 0                         AS traded_flg,
           CASE WHEN coalesce(b.numtrades, 0) > 0 THEN coalesce(b.close, b.legalcloseprice)
                ELSE b.legalcloseprice END                      AS clean_price_pct,
           b.waprice, b.accint, b.facevalue, b.faceunit, b.couponvalue, b.couponpercent,
           b.yieldclose, b.yieldtooffer, b.duration, b.zspread, b.matdate,
           b.numtrades, b.value,
           coalesce(b.offerdate, b.putoptiondate, b.calloptiondate) AS offer_raw
    FROM rdv.bridge_bond b
    LEFT JOIN idl.bond_ref r ON r.hk_bond = b.hk_bond
),
ff_grp AS (             -- группы для протягивания последней известной оферты
    SELECT src.*,
           count(offer_raw) OVER (PARTITION BY hk_bond ORDER BY tradedate
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS offer_grp
    FROM src
),
ff AS (
    SELECT ff_grp.*,
           max(offer_raw) OVER (PARTITION BY hk_bond, offer_grp) AS offer_ff
    FROM ff_grp
),
calc AS (
    SELECT ff.*,
           CASE WHEN offer_ff >= tradedate AND (matdate IS NULL OR offer_ff < matdate) THEN offer_ff END AS offer_next,
           (faceunit <> 'RUB')                                                                          AS fx_flg,
           CASE WHEN faceunit = 'RUB'
                     AND (accint IS NOT NULL OR bond_class = 'discount')
                THEN clean_price_pct / 100 * facevalue + coalesce(accint, 0) END                         AS dirty
    FROM ff
),
eff AS (
    SELECT calc.*,
           CASE WHEN offer_next IS NOT NULL AND yieldtooffer IS NOT NULL THEN yieldtooffer
                ELSE yieldclose END AS y_eff
    FROM calc
),
traded_chain AS (       -- соседние дни со сделками
    SELECT hk_bond, tradedate, dirty, accint, facevalue, bond_class, fx_flg,
           clean_price_pct, couponpercent,
           lag(dirty)           OVER w AS prev_dirty,
           lag(accint)          OVER w AS prev_accint,
           lag(facevalue)       OVER w AS prev_face,
           lag(couponvalue)     OVER w AS prev_coupon,
           lag(clean_price_pct) OVER w AS prev_clean,
           lag(tradedate)       OVER w AS prev_date
    FROM calc
    WHERE traded_flg AND clean_price_pct > 0
    WINDOW w AS (PARTITION BY hk_bond ORDER BY tradedate)
),
ret0 AS (
    SELECT t.*,
           CASE WHEN accint < prev_accint THEN coalesce(prev_coupon, 0) ELSE 0 END AS coupon_paid,
           CASE WHEN facevalue < prev_face AND bond_class NOT IN ('ofz_in', 'linker')
                THEN prev_face - facevalue ELSE 0 END                               AS amort_paid
    FROM traded_chain t
),
ret AS (
    SELECT hk_bond, tradedate, coupon_paid, amort_paid,
           CASE WHEN NOT fx_flg AND prev_dirty > 0 AND dirty IS NOT NULL
                THEN (dirty + coupon_paid + amort_paid) / prev_dirty - 1
                WHEN fx_flg AND prev_clean > 0
                THEN (clean_price_pct - prev_clean
                      + coalesce(couponpercent, 0) * (tradedate - prev_date) / 365.0
                      + CASE WHEN prev_face > 0 THEN amort_paid / prev_face * 100 ELSE 0 END
                     ) / prev_clean
           END AS r
    FROM ret0
    WHERE prev_date IS NOT NULL
)
SELECT
    e.hk_bond, e.tradedate, e.secid, e.boardid, e.bond_class, e.traded_flg,
    e.clean_price_pct, e.waprice, e.accint, e.facevalue, e.faceunit,
    round(e.dirty, 6),
    e.yieldclose, e.yieldtooffer, e.y_eff,
    CASE WHEN e.clean_price_pct > 0 THEN round(e.couponpercent / e.clean_price_pct * 100, 6) END,
    e.couponpercent,
    e.duration,
    round(e.duration / 365.25, 6),
    CASE WHEN e.y_eff > -100 THEN round(e.duration / 365.25 / (1 + e.y_eff / 100), 6) END,
    e.matdate,
    e.offer_next,
    e.matdate - e.tradedate,
    e.offer_next - e.tradedate,
    round(least(e.matdate - e.tradedate, coalesce(e.offer_next - e.tradedate, e.matdate - e.tradedate)) / 365.25, 6),
    round(e.zspread * 100, 2),        -- MOEX отдаёт в п.п., храним в б.п.
    e.numtrades,
    e.value,
    r.coupon_paid,
    r.amort_paid,
    CASE WHEN r.r > -0.9 AND r.r < 1 THEN round(r.r, 10) END,
    1, now()
FROM eff e
LEFT JOIN ret r ON r.hk_bond = e.hk_bond AND r.tradedate = e.tradedate;

ANALYZE idl.bond_daily;
