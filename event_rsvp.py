"""RSVP management for events already created by community_events."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS er_rsvps(event_id BIGINT NOT NULL REFERENCES ce_events(id) ON DELETE CASCADE,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,status TEXT NOT NULL CHECK(status IN ('yes','no','maybe')),updated_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(event_id,user_id));
CREATE INDEX IF NOT EXISTS er_event_status ON er_rsvps(guild_id,event_id,status);
"""
def register_event_rsvp(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik komut grubu bulunamadı")
    @group.command(name="katil",description="Bir etkinliğe katılım durumunu bildir.")
    async def rsvp(interaction:discord.Interaction,etkinlik_id:int,durum:str):
        if durum not in {"yes","no","maybe"}: return await interaction.response.send_message("Durum yes, no veya maybe olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,starts_at FROM ce_events WHERE id=%s AND guild_id=%s",(etkinlik_id,interaction.guild_id))
            event=cur.fetchone()
            if not event: return await interaction.response.send_message("Etkinlik bulunamadı.",ephemeral=True)
            if event[1].timestamp()<=discord.utils.utcnow().timestamp(): return await interaction.response.send_message("Başlamış etkinliğe katılım değiştirilemez.",ephemeral=True)
            cur.execute("INSERT INTO er_rsvps(event_id,guild_id,user_id,status) VALUES(%s,%s,%s,%s) ON CONFLICT(event_id,user_id) DO UPDATE SET status=EXCLUDED.status,updated_at=NOW()",(etkinlik_id,interaction.guild_id,interaction.user.id,durum))
        labels={"yes":"Katılıyorum","no":"Katılmıyorum","maybe":"Belki"}
        await interaction.response.send_message(f"{event[0]} için durumun: **{labels[durum]}**",ephemeral=True)
    @group.command(name="katilimcilar",description="Etkinliğin katılım listesini göster.")
    async def attendees(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT status,COUNT(*) FROM er_rsvps WHERE guild_id=%s AND event_id=%s GROUP BY status",(interaction.guild_id,etkinlik_id))
            counts=dict(cur.fetchall())
            cur.execute("SELECT user_id,status FROM er_rsvps WHERE guild_id=%s AND event_id=%s ORDER BY updated_at DESC LIMIT 40",(interaction.guild_id,etkinlik_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz katılım yanıtı yok.",ephemeral=True)
        lines=[f"• <@{uid}> — {status}" for uid,status in rows]
        embed=discord.Embed(title=f"Etkinlik #{etkinlik_id} katılımcıları",description="\n".join(lines),color=discord.Color.green())
        embed.add_field(name="Katılıyor",value=str(counts.get("yes",0)))
        embed.add_field(name="Belki",value=str(counts.get("maybe",0)))
        embed.add_field(name="Katılmıyor",value=str(counts.get("no",0)))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True
