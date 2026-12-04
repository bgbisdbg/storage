# Telegram-отчёт аналитика (в архиве)

DAG `wf_bot_analyst_report` (BDM + GigaChat -> Telegram) перенесён сюда из `dags/`, чтобы Airflow
его не загружал и основной тракт `cf_core_daily_flow` его не запускал.
Дайджесты будут отправляться почтой (блок 5 "Аналитик"), Telegram-бот будет использован позже.

## Как вернуть

1. Скопировать `wf_bot_analyst_report.py` обратно в `dags/`.
2. В `.env` должны быть `ANALYST_BOT_TOKEN` и `TELEGRAM_REPORT_CHAT_ID` (или `TELEGRAM_OWNER_IDS`).
3. Запускать вручную или подключить к нужному мастеру через `TriggerDagRunOperator`.

Зависимости, которые остаются на своём месте: `greenplum/bdm_analyst.py`, представления `bdm.*`
(`backend_parsing/sql_csripts/bdm.sql`), папка `bots/` и сервис `bot_analyst` в `docker-compose.yaml`.
