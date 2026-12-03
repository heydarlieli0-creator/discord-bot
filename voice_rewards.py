"""Voice session accounting, opt-out and voice activity rankings."""
from datetime import datetime, timezone
import discord
from discord import app_commands

DDL="""
CREATE TABLE IF NOT EXISTS vr_sessions(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,channel_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL,PRIMARY KEY(guild_id,user_id));
CREATE TABLE IF NOT EXISTS vr_totals(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,total_seconds BIGINT NOT NULL DEFAULT 0,sessions BIGINT NOT NULL DEFAULT 0,last_seen TIMESTAMPTZ,PRIMARY KEY(guild_id,user_id));
CREATE TABLE IF NOT EXISTS vr_optouts(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,PRIMARY KEY(guild_id,user_id));
CREATE INDEX IF NOT EXISTS vr_rank ON vr_totals(guild_id,total_seconds DESC);
"""
def register_voice_rewards(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @tree.command(name="sesprofil",description="Ses kanalı toplam süreni göster.")
    async def voice_profile(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT total_seconds,sessions,last_seen FROM vr_totals WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            row=cur.fetchone()
            cur.execute("SELECT joined_at FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            active=cur.fetchone()
        total=int(row[0]) if row else 0
        if active: total+=max(0,int((datetime.now(timezone.utc)-active[0]).total_seconds()))
        hours,rem=divmod(total,3600); minutes=rem//60
        embed=discord.Embed(title=f"🎙️ {target.display_name} ses profili",color=discord.Color.blurple())
        embed.add_field(name="Toplam süre",value=f"{hours} saat {minutes} dakika")
        embed.add_field(name="Oturum",value=str(row[1] if row else 0))
        embed.add_field(name="Durum",value="Şu anda ses kanalında" if active else "Ses kanalında değil")
        if row and row[2]: embed.add_field(name="Son aktivite",value=discord.utils.format_dt(row[2],style="R"),inline=False)
        embed.set_thumbnail(url=target.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @tree.command(name="seslider",description="Sunucunun ses süresi sıralamasını göster.")
    async def voice_leaderboard(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,total_seconds FROM vr_totals WHERE guild_id=%s ORDER BY total_seconds DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz ses istatistiği yok.",ephemeral=True)
        lines=[]
        for pos,(uid,seconds) in enumerate(rows,1):
            member=interaction.guild.get_member(uid)
            label=member.display_name if member else f"Üye {uid}"
            h,m=divmod(int(seconds)//60,60)
            lines.append(f"{pos}. {label} — {h}s {m}dk")
        await interaction.response.send_message("🎧 **Ses sıralaması**\n"+"\n".join(lines))
    @tree.command(name="sesgizlilik",description="Ses süresi kaydını aç veya kapat.")
    async def voice_privacy(interaction:discord.Interaction,tercih:str):
        if tercih not in {"ac","kapat"}: return await interaction.response.send_message("Tercih ac veya kapat olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            if tercih=="kapat":
                cur.execute("INSERT INTO vr_optouts(guild_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(interaction.guild_id,interaction.user.id))
                cur.execute("DELETE FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            else: cur.execute("DELETE FROM vr_optouts WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
        await interaction.response.send_message("Ses gizlilik tercihin güncellendi.",ephemeral=True)
    @client.listen("on_voice_state_update")
    async def on_voice_state_update(member,before,after):
        if member.bot or not member.guild: return
        old=before.channel.id if before.channel else None
        new=after.channel.id if after.channel else None
        if old==new: return
        now=datetime.now(timezone.utc)
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM vr_optouts WHERE guild_id=%s AND user_id=%s",(member.guild.id,member.id))
            if cur.fetchone(): return
            if old:
                cur.execute("SELECT joined_at FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(member.guild.id,member.id))
                session=cur.fetchone()
                if session:
                    seconds=max(0,int((now-session[0]).total_seconds()))
                    cur.execute("INSERT INTO vr_totals(guild_id,user_id,total_seconds,sessions,last_seen) VALUES(%s,%s,%s,1,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET total_seconds=vr_totals.total_seconds+EXCLUDED.total_seconds,sessions=vr_totals.sessions+1,last_seen=EXCLUDED.last_seen",(member.guild.id,member.id,seconds,now))
                cur.execute("DELETE FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(member.guild.id,member.id))
            if new:
                cur.execute("INSERT INTO vr_sessions(guild_id,user_id,channel_id,joined_at) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET channel_id=EXCLUDED.channel_id,joined_at=EXCLUDED.joined_at",(member.guild.id,member.id,new,now))
    return True
