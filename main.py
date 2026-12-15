"""Swenaxin 2.0 — Discord bot plus Render-compatible health endpoint."""
from __future__ import annotations
import asyncio
import logging
import os
import sys
from threading import Thread
from flask import Flask, jsonify
from werkzeug.serving import make_server
from swenax.config import Settings
from swenax.bot import SwenaxBot

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("swenax.startup")
web_app = Flask("swenax_health")

@web_app.get("/")
def health_root():
    return jsonify(status="ok", service="swenaxin-discord-bot"), 200

@web_app.get("/health")
def health_check():
    return jsonify(status="healthy"), 200

class HealthServer:
    def __init__(self, host: str, port: int):
        self.server = make_server(host, port, web_app, threaded=True)
        self.thread = Thread(target=self.server.serve_forever, name="health-http", daemon=True)

    def start(self) -> None:
        self.thread.start()
        log.info("Health HTTP server listening on %s", self.server.server_port)

    def stop(self) -> None:
        self.server.shutdown()
        self.thread.join(timeout=3)
        log.info("Health HTTP server stopped")

async def main() -> None:
    settings = Settings.from_env()
    settings.validate()
    health = None
    if not settings.disable_web_server:
        port = int(os.getenv("PORT", str(settings.port)))
        health = HealthServer("0.0.0.0", port)
        health.start()
    else:
        log.warning("HTTP health server disabled by DISABLE_WEB_SERVER")

    bot = SwenaxBot(settings)
    try:
        async with bot:
            await bot.start(settings.discord_token)
    except Exception:
        log.exception("BOT START/RUN FAILED — full traceback follows")
        raise
    finally:
        if health is not None:
            health.stop()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Bot stopped by keyboard interrupt")
    except Exception:
        log.critical("FATAL UNHANDLED BOT ERROR — full traceback follows", exc_info=True)
        raise
