-- Контракт: check_name, object_name, value, warn, crit, higher_is_bad, details (см. greenplum/qa_runner.py)
-- Проверки с crit = 1000000 сейчас дают только WARN: порог повысим после наблюдения базовой линии.

SELECT 'idl_stock_daily_rows'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(*) FROM idl.stock_daily)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_instrument_daily_rows'::text AS check_name, 'idl.instrument_daily'::text AS object_name,
       (SELECT count(*) FROM idl.instrument_daily)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_stock_features_rows'::text AS check_name, 'idl.stock_features'::text AS object_name,
       (SELECT count(*) FROM idl.stock_features)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_bond_ref_rows'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT count(*) FROM idl.bond_ref)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_bond_daily_rows'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(*) FROM idl.bond_daily)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_ofz_curve_params_rows'::text AS check_name, 'idl.ofz_curve_params'::text AS object_name,
       (SELECT count(*) FROM idl.ofz_curve_params)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_ofz_curve_rows'::text AS check_name, 'idl.ofz_curve'::text AS object_name,
       (SELECT count(*) FROM idl.ofz_curve)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_bond_features_rows'::text AS check_name, 'idl.bond_features'::text AS object_name,
       (SELECT count(*) FROM idl.bond_features)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_issuer_daily_rows'::text AS check_name, 'idl.issuer_daily'::text AS object_name,
       (SELECT count(*) FROM idl.issuer_daily)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_signals_rows'::text AS check_name, 'idl.signals'::text AS object_name,
       (SELECT count(*) FROM idl.signals)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_targets_rows'::text AS check_name, 'idl.targets'::text AS object_name,
       (SELECT count(*) FROM idl.targets)::numeric AS value, 1::numeric AS warn, 1::numeric AS crit,
       false AS higher_is_bad, 'строк в таблице (0 = пустая)'::text AS details
UNION ALL
SELECT 'idl_stock_daily_load_age_hours'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.stock_daily)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_instrument_daily_load_age_hours'::text AS check_name, 'idl.instrument_daily'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.instrument_daily)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_stock_features_load_age_hours'::text AS check_name, 'idl.stock_features'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.stock_features)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_bond_ref_load_age_hours'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.bond_ref)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_bond_daily_load_age_hours'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.bond_daily)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_ofz_curve_params_load_age_hours'::text AS check_name, 'idl.ofz_curve_params'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.ofz_curve_params)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_ofz_curve_load_age_hours'::text AS check_name, 'idl.ofz_curve'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.ofz_curve)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_bond_features_load_age_hours'::text AS check_name, 'idl.bond_features'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.bond_features)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_issuer_daily_load_age_hours'::text AS check_name, 'idl.issuer_daily'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.issuer_daily)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_signals_load_age_hours'::text AS check_name, 'idl.signals'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.signals)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_targets_load_age_hours'::text AS check_name, 'idl.targets'::text AS object_name,
       (SELECT extract(epoch FROM now() - max(idl_load_ts)) / 3600 FROM idl.targets)::numeric AS value, 36::numeric AS warn, 72::numeric AS crit,
       true AS higher_is_bad, 'часов с последней загрузки idl_load_ts (idl пересчитывается ежедневно)'::text AS details
UNION ALL
SELECT 'idl_stock_daily_calc_versions'::text AS check_name, 'idl.stock_daily'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.stock_daily)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_instrument_daily_calc_versions'::text AS check_name, 'idl.instrument_daily'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.instrument_daily)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_stock_features_calc_versions'::text AS check_name, 'idl.stock_features'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.stock_features)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_bond_ref_calc_versions'::text AS check_name, 'idl.bond_ref'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.bond_ref)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_bond_daily_calc_versions'::text AS check_name, 'idl.bond_daily'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.bond_daily)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_ofz_curve_params_calc_versions'::text AS check_name, 'idl.ofz_curve_params'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.ofz_curve_params)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_ofz_curve_calc_versions'::text AS check_name, 'idl.ofz_curve'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.ofz_curve)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_bond_features_calc_versions'::text AS check_name, 'idl.bond_features'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.bond_features)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_issuer_daily_calc_versions'::text AS check_name, 'idl.issuer_daily'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.issuer_daily)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_signals_calc_versions'::text AS check_name, 'idl.signals'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.signals)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
UNION ALL
SELECT 'idl_targets_calc_versions'::text AS check_name, 'idl.targets'::text AS object_name,
       (SELECT count(DISTINCT calc_version) FROM idl.targets)::numeric AS value, 1::numeric AS warn, 1000000::numeric AS crit,
       true AS higher_is_bad, 'разных calc_version в таблице (ожидается 1)'::text AS details
