import logging
import discord
from discord.ext import commands
from .config import settings
from . import database
from .logging_config import configure_logging

log = logging.getLogger(__name__)

class SwenaxinBot(commands.Bot):
    async def setup_hook(self):
        database.initialize()
        for extension in ('bot.cogs.general', 'bot.cogs.levels'):
            await self.load_extension(extension)
        synced = await self.tree.sync()
        log.info('%s slash komutu senkronize edildi.', len(synced))

    async def on_ready(self):
        log.info('Giriş yapıldı: %s', self.user)
        await self.change_presence(activity=discord.Game(name='Swenaxin | /ping'))

def create_bot():
    configure_logging()
    if not settings.discord_token:
        raise RuntimeError('DISCORD_TOKEN (veya TOKEN) ortam değişkeni eksik.')
    intents = discord.Intents.default()
    intents.message_content = True
    intents.members = True
    return SwenaxinBot(command_prefix='!', intents=intents)
