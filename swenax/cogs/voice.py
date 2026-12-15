"""Voice-time tracking and voice leaderboard."""
from __future__ import annotations
import asyncio
import time
import discord
from discord import app_commands
from discord.ext import commands

class Voice(commands.Cog):
    def __init__(self,bot:commands.Bot): self.bot=bot; self.started={}
    @commands.Cog.listener()
    async def on_voice_state_update(self,member:discord.Member,before:discord.VoiceState,after:discord.VoiceState):
        if member.bot: return
        key=(member.guild.id,member.id); now=time.time()
        if before.channel is None and after.channel is not None: self.started[key]=now
        elif before.channel is not None and after.channel is None:
            started=self.started.pop(key,None)
            if started is not None:
                elapsed=max(0,int(now-started))
                try:
                    await asyncio.to_thread(self._add_time,member.guild.id,member.id,elapsed)
                except Exception:
                    import logging; logging.getLogger("swenax.voice").exception("Voice time write failed")
        elif before.channel is not None and after.channel is not None and before.channel.id!=after.channel.id:
            self.started.setdefault(key,now)
    def _add_time(self,gid,uid,seconds):
        with self.bot.db.cursor() as cur:
            cur.execute("INSERT INTO swenax_voice_totals(guild_id,user_id,total_seconds) VALUES(%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET total_seconds=swenax_voice_totals.total_seconds+EXCLUDED.total_seconds,updated_at=NOW()", (gid,uid,seconds))
    @app_commands.command(name="ses",description="Toplam ses kanalı süreni gösterir.")
    async def voice_profile(self,it:discord.Interaction,uye:discord.Member|None=None):
        if it.guild_id is None: return await it.response.send_message("Bu komut sunucuda kullanılabilir.",ephemeral=True)
        member=uye or it.user
        def read():
            with self.bot.db.cursor() as cur: cur.execute("SELECT total_seconds FROM swenax_voice_totals WHERE guild_id=%s AND user_id=%s",(it.guild_id,member.id)); return cur.fetchone()
        row=await asyncio.to_thread(read); seconds=int(row["total_seconds"]) if row else 0
        live=self.started.get((it.guild_id,member.id))
        if live: seconds+=max(0,int(time.time()-live))
        hours,rem=divmod(seconds,3600); minutes=rem//60
        e=discord.Embed(title=f"{member.display_name} • Ses istatistikleri",color=discord.Color.blurple()); e.set_thumbnail(url=member.display_avatar.url); e.add_field(name="Toplam ses süresi",value=f"{hours} saat {minutes} dakika")
        await it.response.send_message(embed=e)
    @app_commands.command(name="sesıralama",description="En çok ses süresi olan üyeleri gösterir.")
    async def voice_rank(self,it:discord.Interaction):
        if it.guild_id is None: return await it.response.send_message("Bu komut sunucuda kullanılabilir.",ephemeral=True)
        await it.response.defer()
        def read():
            with self.bot.db.cursor() as cur: cur.execute("SELECT user_id,total_seconds FROM swenax_voice_totals WHERE guild_id=%s ORDER BY total_seconds DESC LIMIT 10",(it.guild_id,)); return cur.fetchall()
        rows=await asyncio.to_thread(read)
        if not rows: return await it.followup.send("Henüz ses süresi kaydı yok.")
        lines=[]
        for i,r in enumerate(rows):
            h,m=divmod(int(r["total_seconds"]),3600); lines.append(f"**{i+1}.** <@{r['user_id']}> — {h} saat {m//60} dakika")
        await it.followup.send("🔊 **SES SÜRESİ SIRALAMASI**\n\n"+"\n".join(lines),allowed_mentions=discord.AllowedMentions.none())
async def setup(bot:commands.Bot): await bot.add_cog(Voice(bot))
