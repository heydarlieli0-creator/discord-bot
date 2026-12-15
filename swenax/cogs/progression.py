"""XP, level and ranking features."""
from __future__ import annotations
import asyncio,random,logging
import discord
from discord import app_commands
from discord.ext import commands
log=logging.getLogger("swenax.progression")
COOLDOWN=60
def xp_for_level(level:int)->int: return 100+max(0,level-1)*50
class Progression(commands.Cog):
    def __init__(self,bot:commands.Bot): self.bot=bot; self.cooldowns={}
    @commands.Cog.listener()
    async def on_message(self,msg:discord.Message):
        if msg.author.bot or msg.guild is None: return
        key=(msg.guild.id,msg.author.id); now=asyncio.get_running_loop().time()
        if now-self.cooldowns.get(key,0)<COOLDOWN: return
        self.cooldowns[key]=now
        try: await asyncio.to_thread(self.add_xp,msg.guild.id,msg.author.id,random.randint(12,22))
        except Exception: log.exception("XP update failed")
    def add_xp(self,gid:int,uid:int,amount:int):
        with self.bot.db.cursor() as cur:
            cur.execute("INSERT INTO swenax_members(guild_id,user_id,xp,messages,last_message_at) VALUES(%s,%s,%s,1,NOW()) ON CONFLICT(guild_id,user_id) DO UPDATE SET xp=swenax_members.xp+EXCLUDED.xp,messages=swenax_members.messages+1,last_message_at=NOW(),updated_at=NOW() RETURNING xp,level",(gid,uid,amount))
            row=cur.fetchone(); xp,level=int(row["xp"]),int(row["level"])
            while xp>=xp_for_level(level): xp-=xp_for_level(level); level+=1
            cur.execute("UPDATE swenax_members SET xp=%s,level=%s,updated_at=NOW() WHERE guild_id=%s AND user_id=%s",(xp,level,gid,uid))
    @app_commands.command(name="seviye",description="Seviyeni ve XP ilerlemeni gösterir.")
    async def level(self,it:discord.Interaction,uye:discord.Member|None=None):
        if it.guild_id is None: return await it.response.send_message("Bu komut sunucuda kullanılabilir.",ephemeral=True)
        member=uye or it.user
        def read():
            with self.bot.db.cursor() as cur: cur.execute("SELECT xp,level,messages FROM swenax_members WHERE guild_id=%s AND user_id=%s",(it.guild_id,member.id)); return cur.fetchone()
        row=await asyncio.to_thread(read)
        if not row: return await it.response.send_message("Henüz XP kaydın yok. Mesaj yazarak başlayabilirsin.")
        e=discord.Embed(title=f"{member.display_name} • Seviye",color=discord.Color.blurple()); e.set_thumbnail(url=member.display_avatar.url); e.add_field(name="Seviye",value=str(row["level"])); e.add_field(name="XP",value=f'{row["xp"]}/{xp_for_level(row["level"])}'); e.add_field(name="Mesaj",value=f'{row["messages"]:,}'); await it.response.send_message(embed=e)
    @app_commands.command(name="sıralama",description="Sunucunun ilk 10 seviye üyesini gösterir.")
    async def leaderboard(self,it:discord.Interaction):
        if it.guild_id is None: return await it.response.send_message("Bu komut sunucuda kullanılabilir.",ephemeral=True)
        await it.response.defer()
        def read():
            with self.bot.db.cursor() as cur: cur.execute("SELECT user_id,level,xp,messages FROM swenax_members WHERE guild_id=%s ORDER BY level DESC,xp DESC,messages DESC LIMIT 10",(it.guild_id,)); return cur.fetchall()
        rows=await asyncio.to_thread(read)
        if not rows: return await it.followup.send("Henüz sıralama verisi yok.")
        medals=("🥇","🥈","🥉"); lines=[f"{medals[i] if i<3 else str(i+1)+'.'} <@{r['user_id']}> — Seviye **{r['level']}** · {r['xp']} XP · {r['messages']} mesaj" for i,r in enumerate(rows)]
        await it.followup.send("🏆 **SEVİYE SIRALAMASI**\n\n"+"\n".join(lines),allowed_mentions=discord.AllowedMentions.none())
async def setup(bot:commands.Bot): await bot.add_cog(Progression(bot))
