"""Waitlists for popular community events."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS ew_waitlist(event_id BIGINT NOT NULL REFERENCES ce_events(id) ON DELETE CASCADE,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,position BIGSERIAL,joined_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(event_id,user_id));
"""
def register_event_waitlist(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik grubu bulunamadı")
    @group.command(name="bekleme_listesi",description="Bir etkinliğin bekleme listesine katıl.")
    async def join(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,starts_at FROM ce_events WHERE id=%s AND guild_id=%s",(etkinlik_id,interaction.guild_id))
            event=cur.fetchone()
            if not event: return await interaction.response.send_message("Etkinlik bulunamadı.",ephemeral=True)
            if event[1]<=discord.utils.utcnow(): return await interaction.response.send_message("Etkinlik başlamış.",ephemeral=True)
            cur.execute("INSERT INTO ew_waitlist(event_id,guild_id,user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING position",(etkinlik_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message(f"Bekleme listesine {'eklendi. Sıra numaran: '+str(row[0]) if row else 'zaten kayıtlısın.'}",ephemeral=True)
    @group.command(name="bekleme_sil",description="Etkinliğin bekleme listesinden ayrıl.")
    async def leave(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM ew_waitlist WHERE event_id=%s AND guild_id=%s AND user_id=%s RETURNING user_id",(etkinlik_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Bekleme listesinden ayrıldın." if row else "Bekleme kaydın yok.",ephemeral=True)
    @group.command(name="bekleme_goster",description="Etkinliğin bekleme listesini göster.")
    @app_commands.checks.has_permissions(manage_events=True)
    async def show(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,position FROM ew_waitlist WHERE event_id=%s AND guild_id=%s ORDER BY position LIMIT 30",(etkinlik_id,interaction.guild_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bekleme listesi boş.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"{i}. <@{uid}>" for uid,i in rows),ephemeral=True)
    return True
