import os

import psycopg2
from gigachat import GigaChat
from gigachat.models import Chat, Messages, MessagesRole
from dotenv import load_dotenv

from greenplum.bdm_advice import build_sections, compose

load_dotenv()

CLIENT_SECRET = os.environ.get('CLIENT_SECRET')
GIGACHAT_MODEL = os.environ.get('GIGACHAT_MODEL')

SUMMARY_PROMPT = (
    "Ты помощник частного инвестора, объясняешь простым языком, без жаргона и без "
    "английских терминов. Тебе дают дату и готовые вердикты по акциям и ОФЗ, посчитанные "
    "по правилам. Напиши блок «Коротко» - 3-4 предложения: что в целом происходит с акциями "
    "и с ОФЗ и какой общий вывод для обычного человека.\n"
    "Правила: используй ТОЛЬКО цифры из данных, не выдумывай цены, новости и причины; не "
    "называй конкретные бумаги и не меняй их вердикты; не обещай доходность; если данных мало - "
    "скажи об этом. Без списков и заголовков, только связный текст."
)

# Фонды денежного рынка и БПИФ: не акции, в анализ не берём
EXCLUDE_TICKERS = os.environ.get(
    "BDM_EXCLUDE_TICKERS", "AKMM,LQDT,SBMM,SBFR,SAFE,FIXR,LSRC"
).split(",")

STOCKS_SQL = """
    SELECT secid, close, return_1d, rsi_14 AS rsi, macd_hist, sma_50, sma_200,
           above_sma200_flg AS above_sma200, dist_high_52w_pct AS dist_high_52w, hv_20
    FROM bdm.v_stock_snapshot
    WHERE liquid_flg AND secid <> ALL(%(excl)s)
    ORDER BY avg_value_20d DESC NULLS LAST LIMIT 25
"""

OFZ_SQL = """
    SELECT secid, shortname, bond_class, clean_price_pct, yield_eff, duration_years,
           g_spread_bp, g_spread_chg_5d, g_spread_z_60, days_to_maturity
    FROM bdm.v_bond_snapshot
    WHERE is_ofz AND liquid_flg
    ORDER BY days_to_maturity LIMIT 25
"""


def _rows(cur, sql, params=None):
    cur.execute(sql, params or {})
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def fetch_data(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT tradedate FROM bdm.v_last_trade_date")
        tradedate = cur.fetchone()[0]
        stocks = _rows(cur, STOCKS_SQL, {"excl": EXCLUDE_TICKERS})
        ofz = _rows(cur, OFZ_SQL)
    return tradedate, stocks, ofz


def _to_text(content):
    if isinstance(content, str):
        return content
    return "\n".join((getattr(p, "text", None) or "") for p in (content or []))


def summarize(text, model=None):
    chat = Chat(
        messages=[
            Messages(role=MessagesRole.SYSTEM, content=SUMMARY_PROMPT),
            Messages(role=MessagesRole.USER, content=text),
        ],
        temperature=0.2,
        max_tokens=600,
    )
    with GigaChat(
        base_url="https://api.giga.chat/v1",
        credentials=CLIENT_SECRET,
        model=model or GIGACHAT_MODEL,
        verify_ssl_certs=False,
        timeout=180,
    ) as client:
        return _to_text(client.chat(chat).choices[0].message.content)


def make_report(conn):
    tradedate, stocks, ofz = fetch_data(conn)
    facts, body = build_sections(stocks, ofz)
    data = (f"Торговый день: {tradedate}\n"
            f"Вердикты по акциям (сколько бумаг): {facts['stocks']}\n"
            f"Вердикты по ОФЗ (сколько бумаг): {facts['ofz']}")
    return compose(summarize(data), body)


def run(**context):
    from airflow.hooks.base import BaseHook
    c = BaseHook.get_connection("greenplum")
    conn = psycopg2.connect(host=c.host, port=c.port, dbname=c.schema,
                            user=c.login, password=c.password)
    try:
        report = make_report(conn)
    finally:
        conn.close()
    print(report)
    return report


if __name__ == "__main__":
    conn = psycopg2.connect(host="localhost", port=5435, dbname="airflow",
                            user="airflow", password="airflow")
    print(make_report(conn))
