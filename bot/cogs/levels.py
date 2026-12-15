import asyncio
import logging
import random
import time
import discord
from discord import app_commands
from discord.ext import commands
from .. import database
from ..config import settings

log = logging.getLogger(__name__)

class Levels(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.cooldowns = {}

    @commands.Cog.listener()
    async def on_message(self, message):
        if not message.guild or message.author.bot or not database.available(): return
        key = (message.guild.id, message.author.id)
        now = time.monotonic()
        if now - self.cooldowns.get(key, 0) < settings.xp_cooldown: return
        self.cooldowns[key] = now
        try:
            await asyncio.to_thread(database.add_message_xp, key[0], key[1], random.randint(settings.xp_min, settings.xp_max))
        except Exception:
            log.exception('XP kaydı başarısız: guild=%s user=%s', *key)

    @app_commands.command(name='siralama', description='Sunucunun XP sıralamasını gösterir.')
    async def leaderboard_command(self, interaction):
        if interaction.guild_id is None:
            return await interaction.response.send_message('Bu komut sunucuda kullanılabilir.', ephemeral=True)
        await interaction.response.defer(thinking=True)
        try:
            rows = await asyncio.to_thread(database.leaderboard, interaction.guild_id, 10)
            if not rows: return await interaction.followup.send('Henüz XP kaydı yok.')
            medals = ('🥇','🥈','🥉')
            lines = []
            for i,row in enumerate(rows):
                rank = medals[i] if i < 3 else str(i+1)+'.'
                lines.append('{} <@{}> — Seviye **{}** · {} XP · {} mesaj'.format(rank,int(row['user_id']),int(row['level']),int(row['xp']),int(row['messages'])))
            await interaction.followup.send('🏆 **SUNUCU SIRALAMASI**\n'+'\n'.join(lines), allowed_mentions=discord.AllowedMentions.none())
        except Exception:
            log.exception('/siralama başarısız')
            await interaction.followup.send('Sıralama alınamadı; hata Render loglarına kaydedildi.',ephemeral=True)

    @app_commands.command(name='profil', description='XP ve seviye bilgilerini gösterir.')
    async def profile(self, interaction, uye: discord.Member = None):
        if interaction.guild_id is None:
            return await interaction.response.send_message('Bu komut sunucuda kullanılabilir.',ephemeral=True)
        member = uye or interaction.user
        await interaction.response.defer(ephemeral=True,thinking=True)
        try:
            row = await asyncio.to_thread(database.member_stats,interaction.guild_id,member.id)
            if not row: return await interaction.followup.send('Bu üyenin henüz XP kaydı yok.')
            embed = discord.Embed(title=member.display_name+' | Profil',color=discord.Color.blurple())
            embed.set_thumbnail(url=member.display_avatar.url)
            embed.add_field(name='Seviye',value=str(int(row['level'])))
            embed.add_field(name='XP',value=str(int(row['xp'])))
            embed.add_field(name='Mesaj',value=str(int(row['messages'])))
            await interaction.followup.send(embed=embed)
        except Exception:
            log.exception('/profil başarısız')
            await interaction.followup.send('Profil alınamadı; hata Render loglarına kaydedildi.')

async def setup(bot):
    await bot.add_cog(Levels(bot))
