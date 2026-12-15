"""Core server and utility commands."""
from __future__ import annotations
import asyncio
import discord
from discord import app_commands
from discord.ext import commands
class Core(commands.Cog):
    def __init__(self,bot:commands.Bot): self.bot=bot
    @app_commands.command(name="ping",description="Bot ve veritabanı bağlantısını kontrol eder.")
    async def ping(self,it:discord.Interaction):
        e=discord.Embed(title="Swenaxin • Durum",color=discord.Color.blurple()); e.add_field(name="Discord",value=f"{round(self.bot.latency*1000)} ms")
        try: ok=await asyncio.to_thread(self.bot.db.health); db="Çevrimiçi" if ok else "Yanıt yok"
        except Exception: db="Bağlantı hatası"
        e.add_field(name="PostgreSQL",value=db); await it.response.send_message(embed=e,ephemeral=True)
    @app_commands.command(name="sunucu",description="Sunucunun özetini gösterir.")
    async def server(self,it:discord.Interaction):
        g=it.guild
        if g is None: return await it.response.send_message("Bu komut sunucuda kullanılabilir.",ephemeral=True)
        e=discord.Embed(title=g.name,color=discord.Color.blurple()); e.add_field(name="Üyeler",value=str(g.member_count or 0)); e.add_field(name="Kanallar",value=str(len(g.channels))); e.add_field(name="Roller",value=str(max(0,len(g.roles)-1)))
        if g.icon: e.set_thumbnail(url=g.icon.url)
        await it.response.send_message(embed=e)
    @app_commands.command(name="avatar",description="Bir üyenin avatarını gösterir.")
    async def avatar(self,it:discord.Interaction,uye:discord.Member|None=None):
        u=uye or it.user; e=discord.Embed(title=f"{u.display_name} • Avatar",color=discord.Color.blurple()); e.set_image(url=u.display_avatar.url); await it.response.send_message(embed=e)
async def setup(bot:commands.Bot): await bot.add_cog(Core(bot))
