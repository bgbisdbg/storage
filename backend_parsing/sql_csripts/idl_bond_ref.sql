-- =====================================================================
-- idl.bond_ref — полная пересборка справочника облигаций из rdv.bridge_bond
--
-- bond_class:
--   ОФЗ (эмитент MINFIN или secid SU*):
--     ofz_in  — линкеры (SU52),   ofz_pk — флоатеры (SU29, SU24),
--     ofz_ad  — амортизируемые (SU46), ofz_cny — юаневые, ofz_pd — фикс. купон (SU26, SU25)
--   корпоративные: currency, linker, convertible, discount,
--     corp_float, corp_amort, corp_fixed, unknown
--   Тип берётся из последнего непустого bondtype; если его нет — по secid / валюте.
-- =====================================================================

TRUNCATE TABLE idl.bond_ref;

INSERT INTO idl.bond_ref (
    hk_bond, secid, shortname, issuer_hk, issuer_ticker,
    bond_class, coupon_type, is_ofz, bondtype_src,
    faceunit, facevalue, couponpercent, matdate,
    offer_type, offerdate, first_tradedate, last_tradedate,
    calc_version, idl_load_ts
)
WITH last_row AS (      -- последнее состояние облигации
    SELECT *
    FROM (
        SELECT b.*, row_number() OVER (PARTITION BY b.hk_bond ORDER BY b.tradedate DESC) AS rn
        FROM rdv.bridge_bond b
    ) x
    WHERE rn = 1
),
last_type AS (          -- последний непустой bondtype / bondsubtype
    SELECT hk_bond,
           max(CASE WHEN rn_t = 1 THEN bondtype END)    AS bondtype,
           max(CASE WHEN rn_s = 1 THEN bondsubtype END) AS bondsubtype
    FROM (
        SELECT hk_bond, bondtype, bondsubtype,
               row_number() OVER (PARTITION BY hk_bond ORDER BY (bondtype IS NULL), tradedate DESC)    AS rn_t,
               row_number() OVER (PARTITION BY hk_bond ORDER BY (bondsubtype IS NULL), tradedate DESC) AS rn_s
        FROM rdv.bridge_bond
    ) x
    GROUP BY hk_bond
),
offers AS (             -- последние известные даты оферт
    SELECT hk_bond,
           max(coalesce(offerdate, putoptiondate)) AS put_date,
           max(calloptiondate)                     AS call_date
    FROM rdv.bridge_bond
    GROUP BY hk_bond
),
trade_dates AS (
    SELECT hk_bond, min(tradedate) AS first_td, max(tradedate) AS last_td
    FROM rdv.bridge_bond
    WHERE numtrades > 0
    GROUP BY hk_bond
),
issuer AS (             -- активная связь эмитент <-> облигация
    SELECT l.hk_bond, l.hk_ticker, h.ticker_code
    FROM rdv.link_ticker_bond l
    JOIN rdv.hub_ticker h ON h.hk_ticker = l.hk_ticker
    JOIN (
        SELECT hk_ticker_bond, is_active,
               row_number() OVER (PARTITION BY hk_ticker_bond ORDER BY load_ts DESC) AS rn
        FROM rdv.sat_link_ticker_bond_eff
    ) e ON e.hk_ticker_bond = l.hk_ticker_bond AND e.rn = 1 AND e.is_active
),
typed AS (
    SELECT r.hk_bond, r.secid, r.shortname, i.hk_ticker AS issuer_hk, i.ticker_code AS issuer_ticker,
           r.faceunit, r.facevalue, r.couponpercent, r.matdate,
           t.bondtype, t.bondsubtype,
           lower(coalesce(t.bondtype, ''))                         AS bt,
           (i.ticker_code = 'MINFIN' OR r.secid LIKE 'SU%')        AS is_ofz,
           o.put_date, o.call_date, d.first_td, d.last_td
    FROM last_row r
    LEFT JOIN last_type t   ON t.hk_bond = r.hk_bond
    LEFT JOIN offers o      ON o.hk_bond = r.hk_bond
    LEFT JOIN trade_dates d ON d.hk_bond = r.hk_bond
    LEFT JOIN issuer i      ON i.hk_bond = r.hk_bond
),
classed AS (
    SELECT typed.*,
           CASE
             WHEN is_ofz THEN
               CASE WHEN bt LIKE '%линкер%' OR secid LIKE 'SU52%'                      THEN 'ofz_in'
                    WHEN bt LIKE '%плаваю%' OR bt LIKE '%флоатер%'
                         OR secid LIKE 'SU29%' OR secid LIKE 'SU24%'                   THEN 'ofz_pk'
                    WHEN bt LIKE '%амортиз%' OR secid LIKE 'SU46%'                     THEN 'ofz_ad'
                    WHEN bt LIKE '%валют%' OR faceunit <> 'RUB'                        THEN 'ofz_cny'
                    ELSE 'ofz_pd'
               END
             WHEN bt LIKE '%валют%' OR faceunit <> 'RUB'   THEN 'currency'
             WHEN bt LIKE '%линкер%'                        THEN 'linker'
             WHEN bt LIKE '%конверт%'                       THEN 'convertible'
             WHEN bt LIKE '%дисконт%'                       THEN 'discount'
             WHEN bt LIKE '%плаваю%' OR bt LIKE '%флоатер%' THEN 'corp_float'
             WHEN bt LIKE '%амортиз%'                       THEN 'corp_amort'
             WHEN bt LIKE '%фикс%'                          THEN 'corp_fixed'
             ELSE 'unknown'
           END AS bond_class
    FROM typed
)
SELECT
    hk_bond, secid, shortname, issuer_hk, issuer_ticker,
    bond_class,
    CASE WHEN bond_class IN ('ofz_pd', 'ofz_ad', 'ofz_cny', 'corp_fixed', 'currency', 'convertible') THEN 'fixed'
         WHEN bond_class IN ('ofz_pk', 'corp_float')  THEN 'float'
         WHEN bond_class IN ('ofz_in', 'linker')      THEN 'indexed'
         WHEN bond_class = 'discount'                 THEN 'discount'
    END                                                AS coupon_type,
    is_ofz,
    bondtype,
    faceunit, facevalue, couponpercent, matdate,
    CASE WHEN bondsubtype LIKE '%(call)%' OR (call_date IS NOT NULL AND put_date IS NULL) THEN 'call'
         WHEN bondsubtype LIKE '%(put)%'  OR put_date IS NOT NULL                          THEN 'put'
    END                                                AS offer_type,
    CASE WHEN bondsubtype LIKE '%(call)%' OR (call_date IS NOT NULL AND put_date IS NULL)
         THEN call_date ELSE put_date
    END                                                AS offerdate,
    first_td, last_td,
    1, now()
FROM classed;

ANALYZE idl.bond_ref;
