-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'ofz_curve_params_duplicates'::text AS check_name, 'idl.ofz_curve_params'::text AS object_name,
       (SELECT count(*) - count(DISTINCT tradedate) FROM idl.ofz_curve_params)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по tradedate'::text AS details
UNION ALL
SELECT 'ofz_curve_duplicates'::text AS check_name, 'idl.ofz_curve'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM idl.ofz_curve WHERE tradedate >= current_date - 30 GROUP BY tradedate, tenor_years HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (tradedate, tenor_years) за 30 дней'::text AS details
UNION ALL
SELECT 'ofz_curve_params_tau_nonpositive_30d'::text AS check_name, 'idl.ofz_curve_params'::text AS object_name,
       (SELECT count(*) FROM idl.ofz_curve_params WHERE tradedate >= current_date - 30 AND tau <= 0)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дней с tau не больше 0 за 30 дней'::text AS details
UNION ALL
SELECT 'ofz_curve_tenors_last_day'::text AS check_name, 'idl.ofz_curve'::text AS object_name,
       (SELECT count(*) FROM idl.ofz_curve WHERE tradedate = (SELECT max(tradedate) FROM idl.ofz_curve))::numeric AS value, 8::numeric AS warn, 6::numeric AS crit,
       false AS higher_is_bad, 'сроков на последнюю дату (ожидается 8: 0.5, 1, 2, 3, 5, 7, 10, 15)'::text AS details
UNION ALL
SELECT 'ofz_curve_n_bonds_last_day'::text AS check_name, 'idl.ofz_curve_params'::text AS object_name,
       (SELECT min(n_bonds) FROM idl.ofz_curve_params WHERE tradedate = (SELECT max(tradedate) FROM idl.ofz_curve_params))::numeric AS value, 15::numeric AS warn, 6::numeric AS crit,
       false AS higher_is_bad, 'выпусков ОФЗ в подгонке на последнюю дату'::text AS details
UNION ALL
SELECT 'ofz_curve_rmse_bp_last_day'::text AS check_name, 'idl.ofz_curve_params'::text AS object_name,
       (SELECT max(rmse_bp) FROM idl.ofz_curve_params WHERE tradedate = (SELECT max(tradedate) FROM idl.ofz_curve_params))::numeric AS value, 30::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'ошибка подгонки на последнюю дату, б.п.'::text AS details
UNION ALL
SELECT 'ofz_curve_yield_range_30d'::text AS check_name, 'idl.ofz_curve'::text AS object_name,
       (SELECT count(*) FROM idl.ofz_curve WHERE tradedate >= current_date - 30 AND (yield < 0 OR yield > 60))::numeric AS value, 0::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'точек кривой с доходностью вне диапазона 0-60 процентов за 30 дней'::text AS details
