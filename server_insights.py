"""Server insight dashboards and opt-in member statistics."""
from __future__ import annotations
from datetime import datetime, timezone, timedelta
import discord
from discord import app_commands

DDL="""
CREATE TABLE IF NOT EXISTS si_message_daily(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,day DATE NOT NULL,
 message_count INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id,day)
);
CREATE TABLE IF NOT EXISTS si_voice_daily(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,day DATE NOT NULL,
 seconds BIGINT NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id,day)
);
CREATE TABLE IF NOT EXISTS si_optouts(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 PRIMARY KEY(guild_id,user_id)
);
CREATE INDEX IF NOT EXISTS si_msg_day ON si_message_daily(guild_id,day);
CREATE INDEX IF NOT EXISTS si_voice_day ON si_voice_daily(guild_id,day);
"""

def register_server_insights(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="istatistik",description="Sunucu ve üye etkinlik raporları")

    @group.command(name="sunucu",description="Sunucuya ait genel bilgileri göster.")
    async def server(interaction:discord.Interaction):
        g=interaction.guild
        if not g: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        embed=discord.Embed(title=f"📈 {g.name} sunucu özeti",color=discord.Color.blurple())
        embed.add_field(name="Üyeler",value=str(g.member_count or len(g.members)),inline=True)
        embed.add_field(name="Kanallar",value=str(len(g.channels)),inline=True)
        embed.add_field(name="Roller",value=str(len(g.roles)),inline=True)
        embed.add_field(name="Emojiler",value=str(len(g.emojis)),inline=True)
        embed.add_field(name="Oluşturulma",value=discord.utils.format_dt(g.created_at,style="D"),inline=True)
        embed.add_field(name="Boost",value=f"Seviye {g.premium_tier} · {g.premium_subscription_count or 0} boost",inline=True)
        if g.icon: embed.set_thumbnail(url=g.icon.url)
        await interaction.response.send_message(embed=embed)

    @group.command(name="kanallar",description="Kanal türlerine göre sunucu dağılımını göster.")
    async def channels(interaction:discord.Interaction):
        g=interaction.guild
        if not g: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        counts={}
        for channel in g.channels:
            key=str(channel.type)
            counts[key]=counts.get(key,0)+1
        lines=[f"• {name}: **{count}**" for name,count in sorted(counts.items())]
        await interaction.response.send_message("🗂️ **Kanal dağılımı**\n"+"\n".join(lines),ephemeral=True)

    @group.command(name="roller",description="Sunucudaki en kalabalık rolleri listeler.")
    async def roles(interaction:discord.Interaction):
        g=interaction.guild
        if not g: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        rows=sorted(((r,len(r.members)) for r in g.roles if not r.is_default()),key=lambda x:x[1],reverse=True)[:12]
        if not rows: return await interaction.response.send_message("Listelenecek rol yok.",ephemeral=True)
        await interaction.response.send_message("🎭 **Rol dağılımı**\n"+"\n".join(f"• {role.mention}: {count}" for role,count in rows),ephemeral=True)

    @group.command(name="katilim",description="Üyenin sunucuya katılım ve hesap yaşını göster.")
    async def join_info(interaction:discord.Interaction,uye:discord.Member=None):
        member=uye or interaction.user
        if not isinstance(member,discord.Member):
            return await interaction.response.send_message("Üye bilgisi alınamadı.",ephemeral=True)
        embed=discord.Embed(title=f"👋 {member.display_name}",color=member.color)
        embed.add_field(name="Sunucuya katılım",value=discord.utils.format_dt(member.joined_at,style="R") if member.joined_at else "Bilinmiyor")
        embed.add_field(name="Hesap oluşturma",value=discord.utils.format_dt(member.created_at,style="R"))
        embed.add_field(name="Rol sayısı",value=str(max(0,len(member.roles)-1)))
        embed.set_thumbnail(url=member.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)

    @group.command(name="gizlilik",description="İstatistik kayıtlarından çık veya tekrar katıl.")
    async def privacy(interaction:discord.Interaction,tercih:str):
        if tercih not in {"katil","cik"}:
            return await interaction.response.send_message("Tercih katil veya cik olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            if tercih=="cik":
                cur.execute("INSERT INTO si_optouts(guild_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(interaction.guild_id,interaction.user.id))
            else:
                cur.execute("DELETE FROM si_optouts WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
        await interaction.response.send_message("İstatistik tercihin güncellendi.",ephemeral=True)

    @group.command(name="aktiflik",description="Son 7 günün kayıtlı mesaj aktivitesini özetle.")
    async def activity(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT COALESCE(SUM(message_count),0) FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-6",(interaction.guild_id,target.id))
            count=cur.fetchone()[0]
        await interaction.response.send_message(f"📊 {target.mention} için son 7 günde kaydedilen mesaj: **{count}**",ephemeral=True)

    @client.listen("on_message")
    async def _record_server_insights_message(message):
        await record_message(db_cursor, message)

    tree.add_command(group)
    return True

async def record_message(db_cursor,message):
    if not message.guild or message.author.bot: return False
    with db_cursor() as (_,cur):
        cur.execute("SELECT 1 FROM si_optouts WHERE guild_id=%s AND user_id=%s",(message.guild.id,message.author.id))
        if cur.fetchone(): return False
        cur.execute("INSERT INTO si_message_daily(guild_id,user_id,day,message_count) VALUES(%s,%s,CURRENT_DATE,1) ON CONFLICT(guild_id,user_id,day) DO UPDATE SET message_count=si_message_daily.message_count+1",(message.guild.id,message.author.id))
    return True

async def record_voice_seconds(db_cursor,guild_id,user_id,seconds):
    if seconds<=0: return False
    with db_cursor() as (_,cur):
        cur.execute("SELECT 1 FROM si_optouts WHERE guild_id=%s AND user_id=%s",(guild_id,user_id))
        if cur.fetchone(): return False
        cur.execute("INSERT INTO si_voice_daily(guild_id,user_id,day,seconds) VALUES(%s,%s,CURRENT_DATE,%s) ON CONFLICT(guild_id,user_id,day) DO UPDATE SET seconds=si_voice_daily.seconds+EXCLUDED.seconds",(guild_id,user_id,int(seconds)))
    return True
