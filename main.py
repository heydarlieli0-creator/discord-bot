"""Swenaxin 2.0 — startup with full traceback logging."""
from __future__ import annotations
import asyncio
import logging
import sys
from swenax.config import Settings
from swenax.bot import SwenaxBot

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("swenax.startup")

async def main() -> None:
    settings = Settings.from_env()
    settings.validate()
    bot = SwenaxBot(settings)
    try:
        async with bot:
            await bot.start(settings.discord_token)
    except Exception:
        log.exception("BOT START/RUN FAILED — full traceback follows")
        raise

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Bot stopped by keyboard interrupt")
    except Exception:
        log.critical("FATAL UNHANDLED BOT ERROR — full traceback follows", exc_info=True)
        raise
