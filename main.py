"""Swenaxin 2.0 — Render health endpoint and resilient Discord login."""
from __future__ import annotations
import asyncio
import logging
import os
import sys
from threading import Thread
import discord
from flask import Flask, jsonify
from werkzeug.serving import make_server
from swenax.config import Settings
from swenax.bot import SwenaxBot

logging.basicConfig(level=logging.INFO,format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",handlers=[logging.StreamHandler(sys.stdout)])
log=logging.getLogger("swenax.startup")
web_app=Flask("swenax_health")

@web_app.get("/")
def health_root():
    return jsonify(status="ok",service="swenaxin-discord-bot"),200

@web_app.get("/health")
def health_check():
    return jsonify(status="healthy"),200

class HealthServer:
    def __init__(self,host:str,port:int):
        self.server=make_server(host,port,web_app,threaded=True)
        self.thread=Thread(target=self.server.serve_forever,name="health-http",daemon=True)
    def start(self)->None:
        self.thread.start()
        log.info("HEALTH SERVER LISTENING on 0.0.0.0:%s",self.server.server_port)
    def stop(self)->None:
        self.server.shutdown(); self.thread.join(timeout=3)
        log.info("Health HTTP server stopped")

async def run_discord(settings:Settings)->None:
    delay=60
    while True:
        bot=SwenaxBot(settings)
        try:
            async with bot:
                await bot.start(settings.discord_token)
            log.warning("Discord client stopped normally; retrying in 30 seconds")
            await asyncio.sleep(30)
        except discord.HTTPException as exc:
            if exc.status != 429:
                log.exception("Discord HTTP error (status=%s); not retrying automatically",exc.status)
                raise
            log.exception("Discord returned HTTP 429 during login. Keeping Render health server alive; retrying in %s seconds.",delay)
            await asyncio.sleep(delay)
            delay=min(delay*2,900)
        except Exception:
            log.exception("BOT START/RUN FAILED — full traceback follows")
            raise
        else:
            delay=60

async def main()->None:
    settings=Settings.from_env(); settings.validate()
    health=None
    if not settings.disable_web_server:
        port=int(os.getenv("PORT",str(settings.port)))
        health=HealthServer("0.0.0.0",port); health.start()
    else:
        log.error("HTTP health server disabled: DISABLE_WEB_SERVER is enabled")
    try:
        await run_discord(settings)
    finally:
        if health is not None: health.stop()

if __name__=="__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: log.info("Bot stopped by keyboard interrupt")
    except Exception:
        log.critical("FATAL UNHANDLED BOT ERROR — full traceback follows",exc_info=True)
        raise
