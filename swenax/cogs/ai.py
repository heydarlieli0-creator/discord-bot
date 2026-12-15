"""Groq-powered assistant commands with safe chunked Discord responses."""
from __future__ import annotations
import asyncio
import discord
from discord import app_commands
from discord.ext import commands
from groq import Groq

class AI(commands.Cog):
    def __init__(self,bot:commands.Bot):
        self.bot=bot
        self.client=Groq(api_key=bot.settings.groq_api_key) if bot.settings.groq_api_key else None
    @app_commands.command(name="ask",description="Groq yapay zekasına soru sor.")
    @app_commands.describe(soru="Sorunu yaz")
    async def ask(self,it:discord.Interaction,soru:str):
        if self.client is None: return await it.response.send_message("Groq API anahtarı sunucuda tanımlı değil.",ephemeral=True)
        await it.response.defer(thinking=True)
        try:
            result=await asyncio.to_thread(self.client.chat.completions.create,model=self.bot.settings.groq_model,messages=[{"role":"system","content":"Türkçe yanıt veren, doğru, açık ve güvenli bir Discord asistanısın. Yanıtı okunabilir ve öz tut."},{"role":"user","content":soru[:12000]}],temperature=0.65,max_tokens=4096)
            answer=result.choices[0].message.content or "Yanıt üretilemedi."
            chunks=[answer[i:i+1900] for i in range(0,len(answer),1900)] or ["Yanıt üretilemedi."]
            await it.followup.send(chunks[0])
            for chunk in chunks[1:]: await it.followup.send(chunk)
        except Exception:
            import logging
            logging.getLogger("swenax.ai").exception("Groq request failed")
            await it.followup.send("Yapay zekâ hizmetine şu anda ulaşılamıyor. Lütfen daha sonra tekrar dene.",ephemeral=True)
async def setup(bot:commands.Bot): await bot.add_cog(AI(bot))
