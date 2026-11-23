import asyncio
import logging

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode

from analyst.handlers import router
from common.config import env, owner_ids


async def main():
    token = env("ANALYST_BOT_TOKEN")
    if not token:
        raise SystemExit("Не задан ANALYST_BOT_TOKEN в .env")
    if not owner_ids():
        raise SystemExit("Не задан TELEGRAM_OWNER_IDS в .env (без него бот никому не ответит)")
    bot = Bot(token=token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    dp.include_router(router)
    await dp.start_polling(bot)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
