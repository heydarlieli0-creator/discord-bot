"""Swenaxin 2.0 — clean modular startup entry point."""
from __future__ import annotations
import asyncio
import logging
from swenax.config import Settings
from swenax.bot import SwenaxBot

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

async def main() -> None:
    settings = Settings.from_env()
    settings.validate()
    bot = SwenaxBot(settings)
    async with bot:
        await bot.start(settings.discord_token)

if __name__ == "__main__":
    asyncio.run(main())
