"""Discord client lifecycle and extension loading."""
from __future__ import annotations
import logging
import discord
from discord.ext import commands
from .config import Settings
from .database import Database
log=logging.getLogger("swenax")
class SwenaxBot(commands.Bot):
    def __init__(self,settings:Settings):
        intents=discord.Intents.default(); intents.guilds=True; intents.members=True; intents.message_content=True; intents.voice_states=True
        super().__init__(command_prefix=commands.when_mentioned,intents=intents,help_command=None)
        self.settings=settings; self.db=Database(settings.database_url,settings.db_min_conn,settings.db_max_conn,settings.db_sslmode)
    async def setup_hook(self)->None:
        self.db.open()
        for ext in ("swenax.cogs.core","swenax.cogs.progression","swenax.cogs.voice","swenax.cogs.economy","swenax.cogs.games","swenax.cogs.ai","swenax.cogs.community"):
            await self.load_extension(ext)
            log.info("Loaded %s",ext)
        synced=await self.tree.sync(); log.info("Synced %d application commands",len(synced))
    async def close(self)->None:
        try: self.db.close()
        finally: await super().close()
    async def on_ready(self)->None:
        log.info("Ready as %s on %d guilds",self.user,len(self.guilds))
        await self.change_presence(activity=discord.Activity(type=discord.ActivityType.watching,name="Swenaxin • /help"))
    async def on_app_command_error(self,interaction:discord.Interaction,error:Exception)->None:
        log.exception("Application command failed: %s",getattr(interaction.command,"qualified_name","unknown"),exc_info=error)
        try:
            if interaction.response.is_done(): await interaction.followup.send("Komut çalışırken hata oluştu. Ayrıntı loglandı.",ephemeral=True)
            else: await interaction.response.send_message("Komut çalışırken hata oluştu. Ayrıntı loglandı.",ephemeral=True)
        except discord.HTTPException: log.exception("Could not report command error")
