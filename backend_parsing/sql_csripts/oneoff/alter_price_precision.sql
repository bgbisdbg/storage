-- ОДНОРАЗОВО. Postgres (порт 5434), база airflow.
-- Расширяет точность цен акций и дивидендов (раньше NUMERIC(15,2) округлял до копеек).
-- Сами значения, уже записанные с округлением, этот скрипт не исправляет:
-- для них нужна перезагрузка, см. README_reload_stock_prices.md.
--
-- Запуск: psql -h localhost -p 5434 -U airflow -d airflow -v ON_ERROR_STOP=1 -f alter_price_precision.sql

BEGIN;

ALTER TABLE rdv.stocks
    ALTER COLUMN open  TYPE NUMERIC(18,6),
    ALTER COLUMN high  TYPE NUMERIC(18,6),
    ALTER COLUMN low   TYPE NUMERIC(18,6),
    ALTER COLUMN close TYPE NUMERIC(18,6);

ALTER TABLE rdv.dividends
    ALTER COLUMN value TYPE NUMERIC(15,6);

SELECT table_name, column_name, numeric_precision, numeric_scale
FROM information_schema.columns
WHERE table_schema = 'rdv'
  AND ((table_name = 'stocks' AND column_name IN ('open', 'high', 'low', 'close'))
    OR (table_name = 'dividends' AND column_name = 'value'))
ORDER BY table_name, column_name;

COMMIT;
