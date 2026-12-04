-- =====================================================================
-- dict: справочники, которые НЕ пересобираются вместе со слоем idl.
-- Скрипт идемпотентный: схема и таблица не удаляются и не очищаются.
--
-- dict.corporate_action: дробления (split) и консолидации (consolidation).
-- В расчёт idl.stock_daily попадают только строки verification_status = 'verified_primary'.
-- split_coef в логике idl_stock_daily.sql: 10 = 1 акция -> 10 акций, 0.0002 = 5000 -> 1.
-- effective_date: первая дата торгов на новой шкале цены; если бумага в этот день
-- не торговалась, поправка применяется к её следующему дню со сделками.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS dict;

CREATE TABLE IF NOT EXISTS dict.corporate_action (
    hk_ticker           VARCHAR(32) NOT NULL,
    secid               TEXT,
    effective_date      DATE        NOT NULL,
    action_type         VARCHAR(20) NOT NULL
                        CHECK (action_type IN ('split', 'consolidation')),
    split_coef          NUMERIC     NOT NULL CHECK (split_coef > 0 AND split_coef <> 1),
    verification_status VARCHAR(40) NOT NULL
                        CHECK (verification_status IN (
                            'verified_primary',
                            'secondary_source_pending_primary',
                            'loaded_from_moex_iss',
                            'detected_needs_review',
                            'rejected')),
    source_system       VARCHAR(40),     -- moex_notice | moex_iss | manual | price_detection
    source_ref          TEXT,            -- ссылка или номер уведомления
    source_note         TEXT,
    checked_by          TEXT,
    checked_at          TIMESTAMP,
    loaded_at           TIMESTAMP   NOT NULL DEFAULT now(),
    PRIMARY KEY (hk_ticker, effective_date)
)
DISTRIBUTED BY (hk_ticker)  -- gp
;

-- URKZ: дробление 1:100 с 05.08.2025; расчётная цена 301,00 = 30100 / 100.
INSERT INTO dict.corporate_action (
    hk_ticker, secid, effective_date, action_type, split_coef,
    verification_status, source_system, source_ref, source_note, checked_by, checked_at
)
SELECT '08a86d395769988e7dcc8b9cc49dd777', 'URKZ', DATE '2025-08-05', 'split', 100,
       'verified_primary', 'moex_notice', 'https://www.moex.com/n92512',
       'MOEX notice 2025-08-04: split 1:100 from 2025-08-05; reference price 301.00 equals 30100/100',
       'assistant_web_check_needs_owner_review', now()
WHERE NOT EXISTS (
    SELECT 1 FROM dict.corporate_action
    WHERE hk_ticker = '08a86d395769988e7dcc8b9cc49dd777'
      AND effective_date = DATE '2025-08-05'
);

-- BELU (НоваБев Групп): допэмиссия 7 новых акций на 1 имеющуюся (x8), не дробление, поэтому в списке ISS splits её нет.
-- Последний день торгов 15.08.2024, торги возобновились 22.08.2024; цена упала примерно в 8 раз.
-- Коэффициент 8 взят из вторичных источников (новости и блоги), уведомление биржи https://www.moex.com/n71736
-- подтверждает только саму допэмиссию. Пока нет первоисточника с коэффициентом, статус
-- secondary_source_pending_primary: запись в расчёт idl не попадает.
-- Повышение статуса после проверки (INSERT ниже не перезапишет существующую строку):
--   UPDATE dict.corporate_action SET verification_status = 'verified_primary', checked_by = '<кто проверил>', checked_at = now()
--   WHERE hk_ticker = 'e68434644372e6d29a06eca5692bcbba' AND effective_date = DATE '2024-08-22';
INSERT INTO dict.corporate_action (
    hk_ticker, secid, effective_date, action_type, split_coef,
    verification_status, source_system, source_ref, source_note, checked_by, checked_at
)
SELECT 'e68434644372e6d29a06eca5692bcbba', 'BELU', DATE '2024-08-22', 'split', 8,
       'secondary_source_pending_primary', 'manual', 'https://www.moex.com/n71736',
       'Bonus issue 7 new shares per 1 (total x8), last trading day 2024-08-15, trading resumed 2024-08-22; ratio from secondary sources, price check residual about +22%',
       'assistant_web_check_needs_owner_review', now()
WHERE NOT EXISTS (
    SELECT 1 FROM dict.corporate_action
    WHERE hk_ticker = 'e68434644372e6d29a06eca5692bcbba'
      AND effective_date = DATE '2024-08-22'
);
