import html
import logging

from aiogram import F, Router
from aiogram.filters import Command, CommandObject
from aiogram.types import Message

from analyst import queries as q
from analyst.advice_data import OFZ_ADVICE, STOCKS_ADVICE, SUMMARY_PROMPT
from common import db, llm
from common.advice import build_sections, compose
from common.config import owner_ids
from common.tg import split_message, table_html

log = logging.getLogger(__name__)
router = Router()
# бот отвечает только владельцу: он тратит токены GigaChat и показывает твои данные
router.message.filter(F.from_user.id.in_(owner_ids()))

HELP = (
    "Бот-аналитик (данные слоя BDM)\n"
    "/report - понятный разбор: что покупать, держать, чего избегать (акции и ОФЗ)\n"
    "/signals - сигналы за последний торговый день\n"
    "/stocks - ликвидные акции, снимок индикаторов\n"
    "/bonds - облигации с наибольшим изменением спреда\n"
    "/stock SBER - снимок по одной акции"
)


async def reply_long(message, text, **kw):
    for part in split_message(text):
        await message.answer(part, **kw)


def run_query(sql, params=None):
    return db.fetch(sql, params or {"excl": q.EXCLUDE})


def as_dicts(cols, rows):
    return [dict(zip(cols, r)) for r in rows]


@router.message(Command("start", "help"))
async def start(message: Message):
    await message.answer(html.escape(HELP))


@router.message(Command("signals"))
async def signals(message: Message):
    cols, rows = run_query(q.SIGNALS)
    await reply_long(message, table_html(cols, rows) if rows else "Сигналов за последний день нет.")


@router.message(Command("stocks"))
async def stocks(message: Message):
    cols, rows = run_query(q.STOCKS)
    await reply_long(message, table_html(cols, rows) if rows else "Нет данных.")


@router.message(Command("bonds"))
async def bonds(message: Message):
    cols, rows = run_query(q.BONDS)
    await reply_long(message, table_html(cols, rows) if rows else "Нет данных.")


@router.message(Command("stock"))
async def one_stock(message: Message, command: CommandObject):
    secid = (command.args or "").strip().upper()
    if not secid:
        await message.answer("Укажи тикер: /stock SBER")
        return
    cols, rows = db.fetch(q.ONE_STOCK, {"secid": secid})
    await message.answer(table_html(cols, rows) if rows else f"Нет данных по {html.escape(secid)}.")


@router.message(Command("report"))
async def report(message: Message):
    await message.answer("Собираю данные и считаю вердикты, это может занять до пары минут…")
    try:
        _, d = db.fetch(q.TRADEDATE)
        s_cols, s_rows = run_query(STOCKS_ADVICE)
        o_cols, o_rows = db.fetch(OFZ_ADVICE)
        facts, body = build_sections(as_dicts(s_cols, s_rows), as_dicts(o_cols, o_rows))
        data = (f"Торговый день: {d[0][0]}\n"
                f"Вердикты по акциям (сколько бумаг): {facts['stocks']}\n"
                f"Вердикты по ОФЗ (сколько бумаг): {facts['ofz']}")
        summary = await llm.ask(SUMMARY_PROMPT, data)
    except Exception:
        log.exception("report failed")
        await message.answer("Не получилось построить отчёт, подробности в логах контейнера.")
        return
    await reply_long(message, html.escape(compose(summary, body)))
