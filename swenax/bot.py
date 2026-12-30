"""Discord client lifecycle, extension loading, and full error tracebacks."""
from __future__ import annotations

import logging

import discord
from discord import app_commands
from discord.ext import commands

from .config import Settings
from .database import Database

log = logging.getLogger("swenax")

EXTENSIONS: tuple[str, ...] = (
    "swenax.cogs.core",
    "swenax.cogs.progression",
    "swenax.cogs.voice",
    "swenax.cogs.economy",
    "swenax.cogs.games",
    "swenax.cogs.ai",
    "swenax.cogs.community",
)


class SwenaxBot(commands.Bot):
    def __init__(self, settings: Settings):
        intents = discord.Intents.default()
        intents.guilds = True
        intents.members = True
        intents.message_content = True
        intents.voice_states = True

        super().__init__(
            command_prefix=commands.when_mentioned,
            intents=intents,
            help_command=None,
        )
        self.settings = settings
        self.db = Database(
            settings.database_url,
            settings.db_min_conn,
            settings.db_max_conn,
            settings.db_sslmode,
        )

    async def setup_hook(self) -> None:
        try:
            log.info("Opening PostgreSQL connection pool")
            self.db.open()

            for ext in EXTENSIONS:
                try:
                    await self.load_extension(ext)
                    log.info("Loaded extension: %s", ext)
                except Exception:
                    log.exception("FAILED TO LOAD EXTENSION: %s — full traceback follows", ext)
                    raise

            if self.settings.sync_commands:
                if self.settings.sync_guild_id is not None:
                    guild = discord.Object(id=self.settings.sync_guild_id)
                    self.tree.copy_global_to(guild=guild)
                    synced = await self.tree.sync(guild=guild)
                    log.info("Synced %d application commands to guild %s", len(synced), guild.id)
                else:
                    synced = await self.tree.sync()
                    log.info("Synced %d global application commands", len(synced))
            else:
                log.info("Skipping slash command sync (SYNC_COMMANDS=false)")
        except Exception:
            log.exception("SETUP_HOOK FAILED — full traceback follows")
            raise

    async def close(self) -> None:
        voice_cog = self.get_cog("Voice")
        if voice_cog is not None and hasattr(voice_cog, "flush_active_sessions"):
            try:
                await voice_cog.flush_active_sessions()
            except Exception:
                log.exception("Failed to flush active voice sessions during shutdown")

        try:
            await super().close()
        finally:
            try:
                self.db.close()
            except Exception:
                log.exception("Database pool shutdown failed")

    async def on_ready(self) -> None:
        log.info("Ready as %s on %d guilds", self.user, len(self.guilds))
        try:
            await self.change_presence(
                activity=discord.Activity(
                    type=discord.ActivityType.watching,
                    name="Swenaxin • /help",
                )
            )
        except discord.HTTPException:
            log.exception("Failed to update bot presence")

    async def on_app_command_error(
        self,
        interaction: discord.Interaction,
        error: app_commands.AppCommandError,
    ) -> None:
        command = getattr(interaction.command, "qualified_name", "unknown")

        if isinstance(error, app_commands.CommandOnCooldown):
            message = f"Bu komutu tekrar kullanmadan önce **{error.retry_after:.1f} saniye** bekle."
        elif isinstance(error, app_commands.MissingPermissions):
            message = "Bu komutu kullanmak için yeterli yetkin yok."
        elif isinstance(error, app_commands.CheckFailure):
            message = "Bu komutu şu anda veya bu kanalda kullanamazsın."
        else:
            log.error(
                "SLASH COMMAND FAILED: /%s | guild=%s | user=%s | full traceback:",
                command,
                interaction.guild_id,
                interaction.user.id,
                exc_info=(type(error), error, error.__traceback__),
            )
            message = "Komut çalışırken hata oluştu. Hatanın tam traceback bilgisi Render loglarına yazıldı."

        try:
            if interaction.response.is_done():
                await interaction.followup.send(message, ephemeral=True)
            else:
                await interaction.response.send_message(message, ephemeral=True)
        except discord.HTTPException:
            log.exception("Could not report slash-command error to Discord")

    async def on_error(self, event_method: str, *args, **kwargs) -> None:
        log.exception("UNHANDLED DISCORD EVENT ERROR: %s — full traceback follows", event_method)
