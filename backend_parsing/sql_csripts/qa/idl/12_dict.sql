-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'dict_corporate_action_without_hub'::text AS check_name, 'dict.corporate_action'::text AS object_name,
       (SELECT count(*) FROM dict.corporate_action c WHERE NOT EXISTS (SELECT 1 FROM rdv.hub_ticker h WHERE h.hk_ticker = c.hk_ticker))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'корпоративных действий без хаба эмитента'::text AS details
UNION ALL
SELECT 'dict_verified_not_applied'::text AS check_name, 'dict.corporate_action'::text AS object_name,
       (SELECT count(*) FROM dict.corporate_action o WHERE o.verification_status = 'verified_primary' AND NOT EXISTS (SELECT 1 FROM idl.stock_daily d WHERE d.hk_ticker = o.hk_ticker AND d.traded_flg AND d.tradedate >= o.effective_date AND d.split_coef IS NOT NULL))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'подтверждённых действий, не применённых в stock_daily'::text AS details
UNION ALL
SELECT 'dict_pending_primary'::text AS check_name, 'dict.corporate_action'::text AS object_name,
       (SELECT count(*) FROM dict.corporate_action WHERE verification_status = 'secondary_source_pending_primary')::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'записей ждут первоисточник и не применяются в расчёте'::text AS details
UNION ALL
SELECT 'dict_detected_needs_review'::text AS check_name, 'dict.corporate_action'::text AS object_name,
       (SELECT count(*) FROM dict.corporate_action WHERE verification_status = 'detected_needs_review')::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'обнаруженных по ценам действий, ждущих проверки'::text AS details
