-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
SELECT 'bridge_stock_vs_sat_30d'::text AS check_name, 'rdv.bridge_stock'::text AS object_name,
       abs((SELECT count(*) FROM (SELECT DISTINCT s.hk_ticker, s.tradedate FROM rdv.sat_stock_price s JOIN rdv.hub_ticker h ON h.hk_ticker = s.hk_ticker WHERE 1 = 1 AND s.tradedate >= current_date - 30) t) - (SELECT count(*) FROM rdv.bridge_stock WHERE tradedate >= current_date - 30))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'расхождение числа строк bridge и сателлита за 30 дней'::text AS details
UNION ALL
SELECT 'bridge_bond_vs_sat_30d'::text AS check_name, 'rdv.bridge_bond'::text AS object_name,
       abs((SELECT count(*) FROM (SELECT DISTINCT s.hk_bond, s.tradedate FROM rdv.sat_bond_price s JOIN rdv.hub_bond h ON h.hk_bond = s.hk_bond WHERE 1 = 1 AND s.tradedate >= current_date - 30) t) - (SELECT count(*) FROM rdv.bridge_bond WHERE tradedate >= current_date - 30))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'расхождение числа строк bridge и сателлита за 30 дней'::text AS details
UNION ALL
SELECT 'bridge_dividend_vs_sat'::text AS check_name, 'rdv.bridge_dividend'::text AS object_name,
       abs((SELECT count(*) FROM (SELECT DISTINCT s.hk_ticker, s.registryclosedate FROM rdv.sat_ticker_dividend s JOIN rdv.hub_ticker h ON h.hk_ticker = s.hk_ticker WHERE 1 = 1) t) - (SELECT count(*) FROM rdv.bridge_dividend))::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'расхождение числа строк bridge и сателлита'::text AS details
UNION ALL
SELECT 'bridge_stock_duplicates_30d'::text AS check_name, 'rdv.bridge_stock'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM rdv.bridge_stock WHERE tradedate >= current_date - 30 GROUP BY hk_ticker, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_ticker, tradedate) за 30 дней'::text AS details
UNION ALL
SELECT 'bridge_bond_duplicates_30d'::text AS check_name, 'rdv.bridge_bond'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM rdv.bridge_bond WHERE tradedate >= current_date - 30 GROUP BY hk_bond, tradedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_bond, tradedate) за 30 дней'::text AS details
UNION ALL
SELECT 'bridge_dividend_duplicates'::text AS check_name, 'rdv.bridge_dividend'::text AS object_name,
       (SELECT count(*) FROM (SELECT 1 FROM rdv.bridge_dividend GROUP BY hk_ticker, registryclosedate HAVING count(*) > 1) t)::numeric AS value, 0::numeric AS warn, 0::numeric AS crit,
       true AS higher_is_bad, 'дублей по (hk_ticker, registryclosedate)'::text AS details
