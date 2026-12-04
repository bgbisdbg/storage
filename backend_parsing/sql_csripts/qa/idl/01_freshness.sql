-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Свежесть: сколько будних дней пропущено после последней даты (выходные не считаются).
-- Праздники дают ложные 1-2 дня: предупреждение при значении больше 1, критично при значении больше 4.
WITH m AS (
    SELECT 'stock_daily'::text AS t, 'idl.stock_daily'::text AS obj, max(tradedate) AS d FROM idl.stock_daily
    UNION ALL
    SELECT 'bond_daily'::text, 'idl.bond_daily'::text, max(tradedate) FROM idl.bond_daily
)
SELECT (m.t || '_freshness_weekdays')::text AS check_name,
       m.obj AS object_name,
       (CASE WHEN m.d IS NULL THEN NULL
             ELSE sum(CASE WHEN m.d + g.n < current_date AND extract(isodow FROM m.d + g.n) < 6 THEN 1 ELSE 0 END)
        END)::numeric AS value,
       1::numeric AS warn, 4::numeric AS crit, true AS higher_is_bad,
       'пропущено будних дней после последней даты'::text AS details
FROM m CROSS JOIN generate_series(1, 60) AS g(n)
GROUP BY m.t, m.obj, m.d
