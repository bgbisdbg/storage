# Перезагрузка цен акций после расширения точности

До этого `rdv.stocks` хранил OHLC с двумя знаками после запятой, поэтому цены вроде 1.1120 стали 1.11.
Этот порядок исправляет историю цен акций. Выполняй по шагам; шаги 2-4 уничтожают данные `rdv.stocks`,
поэтому сначала сделай бэкап (`pg_dump -t rdv.stocks -t rdv.src`).

1. Postgres: `oneoff/alter_price_precision.sql`. Greenplum: `oneoff/alter_stg_dividend_precision_gp.sql`.

2. Postgres, удалить округлённые строки и осиротевшие ключи:

```sql
BEGIN;
DELETE FROM rdv.stocks;
DELETE FROM rdv.src s
WHERE NOT EXISTS (SELECT 1 FROM rdv.stocks    x WHERE x.src_rk = s.src_rk)
  AND NOT EXISTS (SELECT 1 FROM rdv.dividends x WHERE x.src_rk = s.src_rk)
  AND NOT EXISTS (SELECT 1 FROM rdv.bonds     x WHERE x.src_rk = s.src_rk);
COMMIT;
```

3. Сбросить отметку отправки в Kafka, чтобы заново ушла вся таблица:

```sql
DELETE FROM etl.kafka_watermark WHERE topic = 'moex.stocks';
```

4. Airflow: запустить `wf_loading_stocks_kafka_dag` (при пустой таблице каждый тикер грузится с 2022-01-01
или укажи `{"from_date": "2022-01-01"}`), затем `wf_kafka_gp_hub_sat_stocks`.

5. В Greenplum новые значения появятся новыми версиями в `sat_stock_price` (hashdiff изменился),
`bridge_stock` берёт последнюю версию, дальше `wf_update_link_bbridge_dag` пересчитывает IDL.

## Дивиденды

Дивиденды с более чем двумя знаками так же были округлены, но их путь в Kafka (`chek_delte`) отправляет
только строки новее последней даты в Kafka, поэтому исправленная история сама не уйдёт. Рекомендуемое
решение: перевести дивиденды на `send_new_rows('moex.dividends')` (он уже умеет работать с таблицей
`dividends`) и повторить шаги 2-4 для `rdv.dividends`.
