import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv

load_dotenv()

TG_LIMIT = 4000  # у Telegram лимит ~4096 символов на сообщение

default_args = {
    "owner": "Master",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def split_message(text, limit=TG_LIMIT):
    """Режет длинный текст по переводам строк."""
    parts, cur = [], ""
    for line in text.split("\n"):
        while len(line) > limit:
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(line[:limit])
            line = line[limit:]
        if len(cur) + len(line) + 1 > limit:
            parts.append(cur)
            cur = line
        else:
            cur = f"{cur}\n{line}" if cur else line
    if cur:
        parts.append(cur)
    return parts


def report_targets():
    """Куда слать отчёт: [(chat_id, thread_id или None)].

    Если задан TELEGRAM_REPORT_CHAT_ID - только в эту группу (и в тему
    TELEGRAM_REPORT_THREAD_ID, если она указана). Иначе - владельцам из
    TELEGRAM_OWNER_IDS (личные сообщения).
    """
    chat = os.environ.get("TELEGRAM_REPORT_CHAT_ID", "").strip()
    if chat:
        thread = os.environ.get("TELEGRAM_REPORT_THREAD_ID", "").strip()
        if thread and not thread.isdigit():
            raise ValueError("TELEGRAM_REPORT_THREAD_ID должен быть числом (номер темы)")
        return [(chat, int(thread) if thread else None)]
    raw_ids = os.environ.get("TELEGRAM_OWNER_IDS", "").replace(" ", "")
    return [(x, None) for x in raw_ids.split(",") if x]


def build_report(**context):
    """Таблицы BDM -> GigaChat. Текст отчёта попадает в XCom."""
    from greenplum.bdm_analyst import run
    return run(**context)


def send_telegram(ti, ds, **context):
    report = ti.xcom_pull(task_ids="build_report")
    if not report or not str(report).strip():
        raise ValueError("Отчёт пустой, нечего отправлять")

    token = os.environ.get("ANALYST_BOT_TOKEN", "").strip()
    targets = report_targets()
    if not token or not targets:
        raise ValueError(
            "В .env не заданы ANALYST_BOT_TOKEN и TELEGRAM_REPORT_CHAT_ID (или TELEGRAM_OWNER_IDS)"
        )

    text = f"Отчёт аналитика за {ds}\n\n{report}"
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    for chat_id, thread_id in targets:
        for part in split_message(text):
            payload = {"chat_id": chat_id, "text": part}
            if thread_id is not None:
                payload["message_thread_id"] = thread_id
            try:
                r = requests.post(url, json=payload, timeout=30)
            except requests.RequestException as exc:
                # в тексте исключения requests есть URL с токеном, в лог его не пишем
                raise RuntimeError(f"Ошибка сети при отправке в Telegram: {type(exc).__name__}") from None
            if not r.ok:
                raise RuntimeError(f"Telegram вернул {r.status_code}: {r.text}")


with DAG(
    dag_id="wf_bot_analyst_report",
    description="Отчёт аналитика (BDM + GigaChat) -> Telegram",
    start_date=datetime(2026, 10, 1),
    schedule=None,  # запускается вручную или из мастер-DAG
    catchup=False,
    max_active_runs=1,
    tags=["bdm", "telegram", "analyst"],
    default_args=default_args,
) as dag:
    report_task = PythonOperator(task_id="build_report", python_callable=build_report)
    send_task = PythonOperator(task_id="send_telegram", python_callable=send_telegram)

    report_task >> send_task
