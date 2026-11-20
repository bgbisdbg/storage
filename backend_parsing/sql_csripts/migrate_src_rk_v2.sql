-- Миграция src_rk на новый формат: left(md5('<таблица>|<secid>|<дата>'), 16)
-- Совпадает с Parser.generate_src_rk в backend_parsing/parser/parser_confg.py
-- Запуск: psql -h localhost -p 5434 -U airflow -d airflow -v ON_ERROR_STOP=1 -f migrate_src_rk_v2.sql

BEGIN;

-- 1. Новые ключи в rdv.src
INSERT INTO rdv.src (src_rk, source_name)
SELECT k, 'MOEX' FROM (
    SELECT left(md5('stocks|' || secid || '|' || tradedate::text), 16) AS k FROM rdv.stocks
    UNION
    SELECT left(md5('dividends|' || secid || '|' || registryclosedate::text), 16) FROM rdv.dividends
    UNION
    SELECT left(md5('bonds|' || secid || '|' || tradedate::text), 16) FROM rdv.bonds
) t
ON CONFLICT (src_rk) DO NOTHING;

-- 2. Перепривязка строк к новым ключам
UPDATE rdv.stocks
SET src_rk = left(md5('stocks|' || secid || '|' || tradedate::text), 16)
WHERE src_rk IS DISTINCT FROM left(md5('stocks|' || secid || '|' || tradedate::text), 16);

UPDATE rdv.dividends
SET src_rk = left(md5('dividends|' || secid || '|' || registryclosedate::text), 16)
WHERE src_rk IS DISTINCT FROM left(md5('dividends|' || secid || '|' || registryclosedate::text), 16);

UPDATE rdv.bonds
SET src_rk = left(md5('bonds|' || secid || '|' || tradedate::text), 16)
WHERE src_rk IS DISTINCT FROM left(md5('bonds|' || secid || '|' || tradedate::text), 16);

-- 3. Удаление старых ключей, на которые больше никто не ссылается
DELETE FROM rdv.src s
WHERE NOT EXISTS (SELECT 1 FROM rdv.stocks    x WHERE x.src_rk = s.src_rk)
  AND NOT EXISTS (SELECT 1 FROM rdv.dividends x WHERE x.src_rk = s.src_rk)
  AND NOT EXISTS (SELECT 1 FROM rdv.bonds     x WHERE x.src_rk = s.src_rk);

-- 4. Проверка: строк = уникальных ключей
SELECT 'stocks' AS tbl, count(*) AS rows_cnt, count(DISTINCT src_rk) AS keys_cnt FROM rdv.stocks
UNION ALL SELECT 'dividends', count(*), count(DISTINCT src_rk) FROM rdv.dividends
UNION ALL SELECT 'bonds', count(*), count(DISTINCT src_rk) FROM rdv.bonds
UNION ALL SELECT 'src', count(*), count(DISTINCT src_rk) FROM rdv.src;

COMMIT;
