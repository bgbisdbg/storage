-- =====================================================================
-- stg.moex_splits_raw (топик moex.splits) -> dict.corporate_action
--
-- 1) строки из Kafka и ещё не подтверждённые записи MOEX ISS собираются в tmp_splits;
-- 2) каждая сверяется с ценами rdv.bridge_stock: цена первого дня на/после даты * коэффициент
--    против последней цены до даты; отклонение до 35% -> verified_primary,
--    больше -> detected_needs_review (в расчёт не попадает), нет цен -> loaded_from_moex_iss;
-- 3) новые записи добавляются, ранее загруженные из ISS пересчитываются;
--    ручные и подтверждённые записи не меняются.
-- hk_ticker = md5(upper(trim(secid))), как в rdv.hub_ticker; берутся только бумаги из hub_ticker.
-- Запись с тем же коэффициентом в пределах 7 дней считается тем же действием и не дублируется.
-- Файл выполняется одной транзакцией (SQLExecuteQueryOperator).
-- =====================================================================

DROP TABLE IF EXISTS tmp_splits;
CREATE TEMP TABLE tmp_splits AS
SELECT d.hk_ticker, d.secid, d.effective_date, d.split_coef, d.ratio_text
FROM (
    SELECT u.*,
           row_number() OVER (PARTITION BY u.hk_ticker, u.effective_date
                              ORDER BY u.prio, u.version_id DESC, u.load_ts DESC) AS rn
    FROM (
        SELECT md5(upper(trim(r.secid)))                      AS hk_ticker,
               upper(trim(r.secid))                           AS secid,
               r.tradedate                                    AS effective_date,
               r.shares_after::numeric / r.shares_before      AS split_coef,
               r.shares_before::text || '->' || r.shares_after::text AS ratio_text,
               1                                              AS prio,
               r.version_id                                   AS version_id,
               r.load_ts                                      AS load_ts
        FROM stg.moex_splits_raw r
        WHERE NULLIF(trim(r.secid), '') IS NOT NULL
          AND r.tradedate IS NOT NULL
          AND r.shares_before > 0 AND r.shares_after > 0
          AND r.shares_before <> r.shares_after
        UNION ALL
        SELECT a.hk_ticker, a.secid, a.effective_date, a.split_coef,
               'coef ' || a.split_coef::text, 2, NULL::bigint, NULL::timestamp
        FROM dict.corporate_action a
        WHERE a.source_system = 'moex_iss'
          AND a.verification_status IN ('loaded_from_moex_iss', 'detected_needs_review')
    ) u
) d
WHERE d.rn = 1
  AND EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = d.hk_ticker)
DISTRIBUTED BY (hk_ticker)  -- gp
;

DROP TABLE IF EXISTS tmp_split_dates;
CREATE TEMP TABLE tmp_split_dates AS
SELECT t.hk_ticker, t.effective_date,
       max(CASE WHEN b.tradedate <  t.effective_date THEN b.tradedate END) AS prev_date,
       min(CASE WHEN b.tradedate >= t.effective_date THEN b.tradedate END) AS first_date
FROM tmp_splits t
JOIN rdv.bridge_stock b
  ON b.hk_ticker = t.hk_ticker
 AND NOT coalesce(b.deleted_flg, false)
 AND b.close_price > 0
GROUP BY t.hk_ticker, t.effective_date
DISTRIBUTED BY (hk_ticker)  -- gp
;

DROP TABLE IF EXISTS tmp_splits_checked;
CREATE TEMP TABLE tmp_splits_checked AS
SELECT t.hk_ticker, t.secid, t.effective_date, t.split_coef, t.ratio_text,
       CASE WHEN p.close_price > 0 AND f.close_price > 0
            THEN f.close_price * t.split_coef / p.close_price - 1
       END AS residual
FROM tmp_splits t
LEFT JOIN tmp_split_dates d
       ON d.hk_ticker = t.hk_ticker AND d.effective_date = t.effective_date
LEFT JOIN rdv.bridge_stock p
       ON p.hk_ticker = t.hk_ticker AND p.tradedate = d.prev_date
      AND NOT coalesce(p.deleted_flg, false)
LEFT JOIN rdv.bridge_stock f
       ON f.hk_ticker = t.hk_ticker AND f.tradedate = d.first_date
      AND NOT coalesce(f.deleted_flg, false)
DISTRIBUTED BY (hk_ticker)  -- gp
;

DROP TABLE IF EXISTS tmp_splits_final;
CREATE TEMP TABLE tmp_splits_final AS
SELECT c.*,
       CASE WHEN c.residual IS NULL THEN 'loaded_from_moex_iss'
            WHEN abs(c.residual) <= 0.35 THEN 'verified_primary'
            ELSE 'detected_needs_review'
       END AS status,
       'MOEX ISS split ' || c.ratio_text ||
       CASE WHEN c.residual IS NULL THEN '; no prices to validate'
            ELSE '; price check residual ' || round(c.residual, 4)::text
       END AS note
FROM tmp_splits_checked c
DISTRIBUTED BY (hk_ticker)  -- gp
;


-- ------------------------------------------------ новые записи
INSERT INTO dict.corporate_action (
    hk_ticker, secid, effective_date, action_type, split_coef,
    verification_status, source_system, source_ref, source_note, checked_by, checked_at
)
SELECT f.hk_ticker, f.secid, f.effective_date,
       CASE WHEN f.split_coef > 1 THEN 'split' ELSE 'consolidation' END,
       f.split_coef, f.status, 'moex_iss', 'kafka:moex.splits', f.note,
       'wf_kafka_gp_dict_corporate_action', now()
FROM tmp_splits_final f
WHERE NOT EXISTS (
    SELECT 1 FROM dict.corporate_action a
    WHERE a.hk_ticker = f.hk_ticker
      AND abs(a.effective_date - f.effective_date) <= 7
      AND a.split_coef = f.split_coef
);


-- ------------------------------------------------ повторная сверка ранее загруженных из ISS
UPDATE dict.corporate_action a
SET verification_status = f.status,
    source_note = f.note,
    checked_at = now()
FROM tmp_splits_final f
WHERE a.hk_ticker = f.hk_ticker
  AND a.effective_date = f.effective_date
  AND a.source_system = 'moex_iss'
  AND a.verification_status IN ('loaded_from_moex_iss', 'detected_needs_review')
  AND (a.verification_status IS DISTINCT FROM f.status OR a.source_note IS DISTINCT FROM f.note);


TRUNCATE TABLE stg.moex_splits_raw;
DROP TABLE IF EXISTS tmp_splits_final;
DROP TABLE IF EXISTS tmp_splits_checked;
DROP TABLE IF EXISTS tmp_split_dates;
DROP TABLE IF EXISTS tmp_splits;
