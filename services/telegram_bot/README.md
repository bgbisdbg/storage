# Боты

Каждый бот — своя папка-пакет с `main.py` и своим токеном в `.env`. Общий код в `common/`.

| Бот | Папка | Токен в .env | Запуск |
|---|---|---|---|
| Аналитик (данные BDM + GigaChat) | `analyst/` | `ANALYST_BOT_TOKEN` | `python -m analyst.main` |

Новый бот: создать папку `<name>/` с `handlers.py` и `main.py` по образцу `analyst/`,
добавить `<NAME>_BOT_TOKEN` в `.env` и отдельный сервис `bot_<name>` в `docker-compose.yaml`.

Переменные `.env`: `ANALYST_BOT_TOKEN`, `TELEGRAM_OWNER_IDS` (числовые id через запятую),
`CLIENT_SECRET`, `GIGACHAT_MODEL`, при необходимости `GP_HOST/GP_PORT/GP_DB/GP_USER/GP_PASSWORD`.
Бот отвечает только пользователям из `TELEGRAM_OWNER_IDS`.
