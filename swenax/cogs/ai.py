"""Google Gemini-powered assistant commands with safe chunked Discord responses."""
from __future__ import annotations
import asyncio
import logging
import discord
from discord import app_commands
from discord.ext import commands
from google import genai
from google.genai import types

log = logging.getLogger("swenax.ai")

class AI(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.client = genai.Client(api_key=bot.settings.gemini_api_key) if bot.settings.gemini_api_key else None

    @app_commands.command(name="ask", description="Gemini yapay zekâsına soru sor.")
    @app_commands.describe(soru="Sorunu yaz")
    async def ask(self, it: discord.Interaction, soru: str):
        if self.client is None:
            return await it.response.send_message("Gemini API anahtarı sunucuda tanımlı değil. Yetkili kişi Render ortam değişkenlerini kontrol etmeli.", ephemeral=True)
        await it.response.defer(thinking=True)
        try:
            response = await asyncio.to_thread(
                self.client.models.generate_content,
                model=self.bot.settings.gemini_model,
                contents=soru[:12000],
                config=types.GenerateContentConfig(
                    system_instruction="Türkçe yanıt veren, doğru, açık ve güvenli bir Discord asistanısın. Yanıtı okunabilir ve öz tut.",
                    temperature=0.65,
                    max_output_tokens=4096,
                ),
            )
            try:
                raw_text = response.text
            except ValueError:
                raw_text = None
            answer = raw_text or "Gemini boş yanıt döndürdü. Lütfen tekrar dene."
            chunks = [answer[i:i + 1900] for i in range(0, len(answer), 1900)] or ["Yanıt üretilemedi."]
            await it.followup.send(chunks[0])
            for chunk in chunks[1:]:
                await it.followup.send(chunk)
        except Exception:
            log.exception("Gemini request failed")
            await it.followup.send("Gemini hizmetine şu anda ulaşılamıyor. API anahtarını, model erişimini ve kullanım limitini kontrol edin.", ephemeral=True)

async def setup(bot: commands.Bot):
    await bot.add_cog(AI(bot))
