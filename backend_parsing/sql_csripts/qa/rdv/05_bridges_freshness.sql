-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Свежесть bridge: пропущено будних дней после последней даты (предупреждение больше 1, критично больше 4).
WITH m AS (
    SELECT 'bridge_stock'::text AS t, 'rdv.bridge_stock'::text AS obj, max(tradedate) AS d FROM rdv.bridge_stock
    UNION ALL
    SELECT 'bridge_bond'::text AS t, 'rdv.bridge_bond'::text AS obj, max(tradedate) AS d FROM rdv.bridge_bond
)
SELECT (m.t || '_freshness_weekdays')::text AS check_name, m.obj AS object_name,
       (CASE WHEN m.d IS NULL THEN NULL
             ELSE sum(CASE WHEN m.d + g.n::int < current_date AND extract(isodow FROM m.d + g.n::int) < 6 THEN 1 ELSE 0 END)
        END)::numeric AS value,
       1::numeric AS warn, 4::numeric AS crit, true AS higher_is_bad,
       'пропущено будних дней после последней даты'::text AS details
FROM m CROSS JOIN generate_series(1, 60) AS g(n)
GROUP BY m.t, m.obj, m.d
