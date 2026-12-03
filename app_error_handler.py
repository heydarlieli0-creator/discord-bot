"""Centralized application command error responses."""
import logging
import discord
from discord import app_commands
logger=logging.getLogger("discord_bot.commands")
def register_app_error_handler(tree):
    async def on_error(interaction,error):
        original=getattr(error,"original",error)
        if isinstance(error,app_commands.MissingPermissions):
            message="Bu komutu kullanmak için gerekli sunucu iznine sahip değilsin."
        elif isinstance(error,app_commands.BotMissingPermissions):
            message="Botun bu işlem için gerekli izni yok."
        elif isinstance(error,app_commands.CommandOnCooldown):
            message=f"Komut beklemede. {error.retry_after:.1f} saniye sonra tekrar dene."
        elif isinstance(error,app_commands.TransformerError):
            message="Girdiğin değerlerden biri geçerli biçimde değil."
        elif isinstance(error,app_commands.CheckFailure):
            message="Bu komutu kullanma koşullarını karşılamıyorsun."
        else:
            message="Komut çalıştırılırken beklenmeyen bir hata oluştu."
            logger.exception("Application command error",exc_info=original)
        try:
            if interaction.response.is_done():
                await interaction.followup.send(message,ephemeral=True)
            else:
                await interaction.response.send_message(message,ephemeral=True)
        except (discord.HTTPException,discord.InteractionResponded):
            logger.warning("Could not send command error response")
    tree.on_error=on_error
    return on_error
