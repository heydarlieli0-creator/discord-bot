"""Google Gemini-powered assistant commands with safe chunked Discord responses."""
from __future__ import annotations

import asyncio
import logging

import discord
from discord import app_commands
from discord.ext import commands
from google import genai
from google.genai import errors as genai_errors
from google.genai import types

log = logging.getLogger("swenax.ai")

FALLBACK_MODEL = "gemini-3.5-flash-lite"
SYSTEM_INSTRUCTION = (
    "Türkçe yanıt veren, doğru, açık ve güvenli bir Discord asistanısın. "
    "Yanıtı okunabilir ve öz tut."
)


def format_gemini_error(exc: genai_errors.APIError, model: str) -> str:
    code = getattr(exc, "code", None)
    status = str(getattr(exc, "status", "") or "").upper()
    message = str(getattr(exc, "message", "") or "").strip()
    upper_msg = message.upper()

    if code in (401, 403) or status == "PERMISSION_DENIED" or "API_KEY_INVALID" in upper_msg:
        return (
            f"Gemini API anahtarı reddedildi veya yetkisiz (`{code} {status or 'ERROR'}`). "
            "Google AI Studio'daki anahtarın aktif olduğunu ve Render'daki `GEMINI_API_KEY` değerini kontrol edin."
        )
    if code == 404 or status == "NOT_FOUND":
        return (
            f"Gemini modeli bulunamadı: `{model}` (`404 NOT_FOUND`). "
            f"Render'daki `GEMINI_MODEL` değişkenini `{FALLBACK_MODEL}` olarak güncelleyin veya silin."
        )
    if code == 429 or status == "RESOURCE_EXHAUSTED":
        return (
            f"Gemini kullanım limiti veya kotası doldu (`429 RESOURCE_EXHAUSTED`, model: `{model}`). "
            "Bir süre sonra tekrar deneyin veya AI Studio kullanım limitinizi kontrol edin."
        )
    if code == 400 or status == "INVALID_ARGUMENT":
        return (
            f"Gemini isteği geçersiz (`400 INVALID_ARGUMENT`, model: `{model}`). "
            "API anahtarında boşluk/hatalı karakter olmadığını ve model adını kontrol edin."
        )
    return (
        f"Gemini hizmetine şu anda ulaşılamıyor (`{code or '?'} {status or 'ERROR'}`, model: `{model}`). "
        "Detaylı traceback Render loglarına yazıldı."
    )


class AI(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.client = genai.Client(api_key=bot.settings.gemini_api_key) if bot.settings.gemini_api_key else None

    def _generate(self, model: str, prompt: str):
        return self.client.models.generate_content(
            model=model,
            contents=prompt[:12000],
            config=types.GenerateContentConfig(
                system_instruction=SYSTEM_INSTRUCTION,
                max_output_tokens=4096,
            ),
        )

    @app_commands.command(name="ask", description="Gemini yapay zekâsına soru sor.")
    @app_commands.describe(soru="Sorunu yaz")
    async def ask(self, it: discord.Interaction, soru: str):
        if self.client is None:
            return await it.response.send_message(
                "Gemini API anahtarı sunucuda tanımlı değil. Yetkili kişi Render ortam değişkenlerini kontrol etmeli.",
                ephemeral=True,
            )
        await it.response.defer(thinking=True)
        model = self.bot.settings.gemini_model
        try:
            try:
                response = await asyncio.to_thread(self._generate, model, soru)
            except genai_errors.APIError as exc:
                if getattr(exc, "code", None) == 404 and model != FALLBACK_MODEL:
                    log.warning("Gemini model %s returned 404; retrying with %s", model, FALLBACK_MODEL)
                    model = FALLBACK_MODEL
                    response = await asyncio.to_thread(self._generate, model, soru)
                else:
                    raise

            try:
                raw_text = response.text
            except ValueError:
                raw_text = None
            answer = raw_text or "Gemini boş yanıt döndürdü. Lütfen tekrar dene."
            chunks = [answer[i:i + 1900] for i in range(0, len(answer), 1900)] or ["Yanıt üretilemedi."]
            await it.followup.send(chunks[0])
            for chunk in chunks[1:]:
                await it.followup.send(chunk)
        except genai_errors.APIError as exc:
            log.exception("Gemini API error (code=%s status=%s model=%s)", exc.code, exc.status, model)
            await it.followup.send(format_gemini_error(exc, model), ephemeral=True)
        except Exception:
            log.exception("Gemini request failed (model=%s)", model)
            await it.followup.send(
                "Gemini hizmetine şu anda ulaşılamıyor. Detaylı hata Render loglarına yazıldı.",
                ephemeral=True,
            )


async def setup(bot: commands.Bot):
    await bot.add_cog(AI(bot))
