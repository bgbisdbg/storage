import os

import psycopg2
from gigachat import GigaChat
from gigachat.models import Chat, Messages, MessagesRole
from dotenv import load_dotenv

load_dotenv()

CLIENT_ID = os.environ.get('CLIENT_ID')
CLIENT_SECRET = os.environ.get('CLIENT_SECRET')
GIGACHAT_MODEL = os.environ.get('GIGACHAT_MODEL')


SYSTEM_PROMPT = (
    "Ты аналитик по российскому фондовому рынку. Тебе дают таблицы с рассчитанными "
    "показателями за последний торговый день. Правила:\n"
    "1. Используй ТОЛЬКО данные из таблиц. Не называй уровней цен, целей, значений "
    "и фактов, которых в таблицах нет.\n"
    "2. Значения колонок: ret_1d — доходность за день в долях (0.01 = 1%); rsi — RSI(14); "
    "macd_hist — гистограмма MACD; dist_high_52w — расстояние до 52-недельного максимума, %; "
    "above_sma200 — цена выше SMA200; ytm — доходность к погашению, %; "
    "g_spread_bp — спред к кривой ОФЗ, б.п.; chg_5d_bp — его изменение за 5 дней, б.п.\n"
    "3. Не давай прогнозов цены и команд «купить»/«продать». Описывай, что показывают "
    "индикаторы, и какие риски видны.\n"
    "4. Если данных мало для вывода, прямо так и скажи.\n"
    "Формат ответа по-русски: 1) общая картина (2-3 предложения); 2) наблюдения по акциям "
    "(3-5 пунктов, у каждого тикер и цифры из таблицы); 3) наблюдения по облигациям; "
    "4) на что обратить внимание завтра. Это не инвестиционная рекомендация."
)

# Фонды денежного рынка и БПИФ: не акции, в анализ не берём
EXCLUDE_TICKERS = os.environ.get(
    "BDM_EXCLUDE_TICKERS", "AKMM,LQDT,SBMM,SBFR,SAFE,FIXR,LSRC"
).split(",")

QUERIES = {
    "signals": (
        """
        SELECT secid, instrument_type, signal_code, direction_txt,
               round(strength::numeric, 2) AS strength, details
        FROM bdm.v_signals_latest
        WHERE secid <> ALL(%(excl)s)
        ORDER BY instrument_type, secid LIMIT 40
        """
    ),
    "stocks": (
        """
        SELECT secid, close, round(return_1d::numeric, 4) AS ret_1d,
               round(rsi_14::numeric, 1) AS rsi,
               round(macd_hist::numeric, 4) AS macd_hist,
               round(dist_high_52w_pct::numeric, 1) AS dist_high_52w,
               above_sma200_flg AS above_sma200
        FROM bdm.v_stock_snapshot
        WHERE liquid_flg AND secid <> ALL(%(excl)s)
        ORDER BY avg_value_20d DESC NULLS LAST LIMIT 25
        """
    ),
    "bonds": (
        """
        SELECT secid, bond_class, round(yield_eff::numeric, 2) AS ytm,
               round(g_spread_bp::numeric) AS g_spread_bp,
               round(g_spread_chg_5d::numeric) AS chg_5d_bp
        FROM bdm.v_bond_snapshot
        WHERE liquid_flg AND g_spread_chg_5d IS NOT NULL
        ORDER BY abs(g_spread_chg_5d) DESC LIMIT 15
        """
    ),
}

def _env(name, default=""):
    """Пустая строка в .env считается незаданной."""
    return os.environ.get(name, "").strip() or default

def fetch_tables(conn):
    parts = []
    with conn.cursor() as cur:
        cur.execute("SELECT tradedate FROM bdm.v_last_trade_date")
        parts.append(f"Торговый день: {cur.fetchone()[0]}")
        for name, sql in QUERIES.items():
            cur.execute(sql, {"excl": EXCLUDE_TICKERS})
            cols = [c[0] for c in cur.description]
            rows = cur.fetchall()
            lines = [" | ".join(cols)] + [
                " | ".join("" if v is None else str(v) for v in r) for r in rows
            ]
            if not rows:
                lines.append("(нет данных)")
            parts.append(f"## {name}\n" + "\n".join(lines))
    return "\n\n".join(parts)



def _to_text(content):
    if isinstance(content, str):
        return content
    return "\n".join((getattr(p, "text", None) or "") for p in (content or []))


def analyze(data_text, model=None):
    chat = Chat(
        messages=[
            Messages(role=MessagesRole.SYSTEM, content=SYSTEM_PROMPT),
            Messages(role=MessagesRole.USER, content=data_text),
        ],
        temperature=0.2,
        max_tokens=2000,
    )
    with GigaChat(
        base_url="https://api.giga.chat/v1",
        credentials=CLIENT_SECRET,
        model=GIGACHAT_MODEL,
        verify_ssl_certs=False,
        timeout=180,
    ) as client:
        return _to_text(client.chat(chat).choices[0].message.content)


def run(**context):
    from airflow.hooks.base import BaseHook
    c = BaseHook.get_connection("greenplum")
    conn = psycopg2.connect(host=c.host, port=c.port, dbname=c.schema,
                            user=c.login, password=c.password)
    try:
        report = analyze(fetch_tables(conn))
    finally:
        conn.close()
    print(report)
    return report


if __name__ == "__main__":
    conn = psycopg2.connect(host="localhost", port=5435, dbname="airflow",
                            user="airflow", password="airflow")
    print(analyze(fetch_tables(conn)))