"""Event attendance records and check-in utility."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ea_checkins(event_id BIGINT NOT NULL REFERENCES ce_events(id) ON DELETE CASCADE,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,checked_in_at TIMESTAMPTZ DEFAULT NOW(),checked_by BIGINT,PRIMARY KEY(event_id,user_id));
"""
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def check_in(db_cursor,guild_id,event_id,user_id,checked_by=None):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ea_checkins(event_id,guild_id,user_id,checked_by) SELECT id,%s,%s,%s FROM ce_events WHERE id=%s AND guild_id=%s AND starts_at<=NOW()+INTERVAL '30 minutes' ON CONFLICT DO NOTHING RETURNING user_id",(guild_id,user_id,checked_by,event_id,guild_id))
        return cur.fetchone() is not None
def list_checkins(db_cursor,guild_id,event_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,checked_in_at,checked_by FROM ea_checkins WHERE guild_id=%s AND event_id=%s ORDER BY checked_in_at",(guild_id,event_id))
        return cur.fetchall()
def checkin_count(db_cursor,guild_id,event_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*) FROM ea_checkins WHERE guild_id=%s AND event_id=%s",(guild_id,event_id))
        return cur.fetchone()[0]
def register_event_attendance(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik grubu bulunamadı")
    @group.command(name="yoklama",description="Başlamış veya yaklaşan etkinlik için katılım yoklaması.")
    async def checkin(interaction:discord.Interaction,etkinlik_id:int):
        ok=check_in(db_cursor,interaction.guild_id,etkinlik_id,interaction.user.id,interaction.user.id)
        if not ok: return await interaction.response.send_message("Etkinlik bulunamadı, henüz başlamadı veya yoklaman zaten alınmış.",ephemeral=True)
        await interaction.response.send_message("✅ Katılımın kaydedildi.",ephemeral=True)
    @group.command(name="yoklama_listesi",description="Etkinliğin yoklama listesini göster.")
    @discord.app_commands.checks.has_permissions(manage_events=True)
    async def checkin_list(interaction:discord.Interaction,etkinlik_id:int):
        rows=list_checkins(db_cursor,interaction.guild_id,etkinlik_id)
        if not rows: return await interaction.response.send_message("Yoklama kaydı yok.",ephemeral=True)
        lines=[f"• <@{uid}> — {when:%d.%m %H:%M}" for uid,when,actor in rows]
        await interaction.response.send_message(f"Katılım: {len(rows)}\n"+"\n".join(lines),ephemeral=True)
    return True
